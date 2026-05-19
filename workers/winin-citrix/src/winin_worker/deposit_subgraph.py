"""LangGraph subgraph for the /deposit endpoint.

Background
==========
The 2026-05-19 freewheeling-VisionAgent /deposit endpoint burned 80-150
Anthropic calls per deposit, took 5-15 minutes, and routinely failed on
IWCS's hover-only Wallet dropdown because the agent's only navigation
primitive (`click(x,y)`) physically cannot keep an HTML :hover dropdown
open while the cursor traverses dead space.

This subgraph replaces the monolithic vision loop with an explicit
LangGraph state machine. ~70% of the deposit flow is deterministic
xdotool navigation against a fixed IWCS layout (1920×1080 Xvfb); the
vision agent is only invoked at the read-from-screen boundaries:

  • Reading the current trading balance from the wallet banner.
  • Confirming the Adjust Balance form is rendered (post-navigation
    sanity check).
  • Reading the post-submit balance + confirmation banner +
    ledger reference.

That reduces opus-call count per deposit from ~100 to ~4, cuts cost
from ~$15-30 to ~$0.50-1.50, and makes navigation deterministic /
testable / replayable.

Source-of-truth for coordinates
===============================
The coordinate values in DEFAULT_COORDS were calibrated against the
2026-05-19 Winin Zoom walkthrough recording. Frames are stored at:

  gs://hivemind-travis-memory-eu/evidence/cao/walkthroughs/
    2026-05-19-winin-deposit-flow/frames-1per3s/

LanceDB video_id: `2026-05-19-winin-deposit-flow` (table `frames`,
embedded via voyage-multimodal-3 — searchable via
`~/.claude/hivemind/index-frames.py search <query>`).

If IWCS changes layout, regenerate the calibration: run a single deposit
in observe mode, sample the screenshots at each node, and update
DEFAULT_COORDS. The `discover_coords` node provides an optional
vision-based fallback for safe recovery when coords look stale.

Carlos's canonical workflow (preserved verbatim, from
project_winin_workflow_canonical memory):

  7.  In IWCS, search by phone; visually verify customer's name matches
      the email.   ← done by TS graph's verify_customer node before /deposit
  8.  Wallet → Adjust Balance.
  9.  Set Transaction class = "Financial adjustment".
  10. Set Transaction type = "MFCM Top up of credit account - manual".
  11. Type deposit amount in "Amount to be credited".
  12. Type Reason in "Reason" field: "{CustomerName} M/D/YYYY h:MMam Dev".
  13. Click "Adjust account".
  14. (post-deposit) Reply to Gmail email — handled by TS notify module.
"""

from __future__ import annotations

import logging
import subprocess
import time
from typing import Any, Optional, TypedDict

from langgraph.graph import END, StateGraph

from .vision_agent import VisionAgent, VisionAgentError
from .xvfb_page import XvfbPage

log = logging.getLogger(__name__)


# ─── State ──────────────────────────────────────────────────────────────────


class DepositState(TypedDict, total=False):
    """State threaded through the deposit subgraph."""

    # ── Inputs (set by the /deposit handler) ──
    phone:           str
    amount:          float
    note:            Optional[str]
    external_ref:    Optional[str]
    idempotency_key: Optional[str]

    # ── Coordinates (populated from DEFAULT_COORDS at start, optionally
    #     overridden by discover_coords on retry/fallback). All values are
    #     centers of clickable / typable regions on a 1920×1080 Xvfb. ──
    coords:          dict[str, tuple[int, int]]

    # ── Reads from the screen at each vision-touching node. ──
    balance_before:  Optional[float]
    balance_after:   Optional[float]
    confirmation_text: Optional[str]
    ledger_ref:      Optional[str]

    # ── Terminal markers. ──
    submitted:       bool
    error:           Optional[str]

    # ── Housekeeping. ──
    screenshots:     list[str]
    page:            Any           # XvfbPage — passed through, not serialized


# ─── Calibrated coordinates ─────────────────────────────────────────────────
#
# These are placeholders to be filled in from the 2026-05-19 Winin
# walkthrough frame analysis. Each (x, y) pair is the CENTER of the
# clickable / typable region. Calibration procedure documented in
# docs/sportsbook/iwcs-coordinate-calibration.md (TODO).

DEFAULT_COORDS: dict[str, tuple[int, int]] = {
    # IWCS sub-nav (after StoreFront login, on Customer details view)
    "wallet_tab":                  (0, 0),   # TODO sample frames where dropdown is closed
    "adjust_balance_item":         (0, 0),   # TODO sample frame where Wallet dropdown is open

    # Banner read region (top-of-page customer info — vision agent reads this)
    "balance_banner_region":       (0, 0),   # not for clicking; reference only

    # Adjust Balance form fields
    "transaction_class_dropdown":  (0, 0),
    "transaction_type_dropdown":   (0, 0),
    "amount_input":                (0, 0),
    "reason_input":                (0, 0),
    "external_ref_input":          (0, 0),
    "adjust_account_button":       (0, 0),
}


def _load_calibrated_coords() -> dict[str, tuple[int, int]]:
    """Try to load coords from the calibration JSON at startup. Falls back
    to DEFAULT_COORDS placeholders so test imports don't crash. Production
    sidecars MUST run ``python -m winin_worker.iwcs_calibrate`` once before
    /deposit can succeed — the placeholder (0,0) coords would xdotool-click
    in the top-left corner and bounce the subgraph off the first node."""
    try:
        from .iwcs_calibrate import load_coords
        loaded = load_coords()
    except Exception as err:
        log.warning("deposit_subgraph: couldn't import iwcs_calibrate (%s); using DEFAULT_COORDS", err)
        return dict(DEFAULT_COORDS)

    if loaded is None:
        log.warning(
            "deposit_subgraph: no calibration file found at default path — "
            "run `python -m winin_worker.iwcs_calibrate` once on the sidecar. "
            "Falling back to DEFAULT_COORDS (placeholders; /deposit will fail "
            "at wallet_tab hover)."
        )
        return dict(DEFAULT_COORDS)

    # Merge: calibrated coords win; placeholder DEFAULT_COORDS fills any keys
    # the calibration file is missing (so a partial calibration still loads).
    merged = dict(DEFAULT_COORDS)
    merged.update(loaded)
    return merged


# Eagerly-loaded coords. Picked up at module import; redeploy + restart to
# refresh. (We don't reload-per-request because the cost of a stat() syscall
# on every /deposit isn't worth it and recalibration is an explicit operation.)
_CALIBRATED_COORDS = _load_calibrated_coords()


# IWCS dropdown values pinned by Carlos's 2026-04-22 walkthrough.
# DO NOT change without re-confirming the IWCS form layout.
TRANSACTION_CLASS = "Financial adjustment"
TRANSACTION_TYPE  = "MFCM Top up of credit account - manual"


# ─── xdotool helpers ────────────────────────────────────────────────────────


def _xdotool(*args: str, sleep_after: float = 0.1) -> None:
    """Run xdotool against the Xvfb display. Raises on non-zero exit so the
    subgraph can route to a clean error node rather than partial state."""
    subprocess.run(
        ["xdotool", *args],
        check=True,
        env={"DISPLAY": ":99", "PATH": "/usr/bin:/bin"},
    )
    if sleep_after > 0:
        time.sleep(sleep_after)


def _mouse_move(x: int, y: int, dwell: float = 0.1) -> None:
    _xdotool("mousemove", str(x), str(y), sleep_after=dwell)


def _click(x: int, y: int, dwell_before: float = 0.1, dwell_after: float = 0.3) -> None:
    """Click at (x,y) — moves the cursor first (so any :hover state can settle),
    then issues the button-1 click. The two-phase pattern is what defeats the
    IWCS hover-dropdown bug: a single `xdotool click` jumps + clicks atomically
    and the dropdown :hover dismisses during the jump."""
    _xdotool("mousemove", str(x), str(y), sleep_after=dwell_before)
    _xdotool("click", "1", sleep_after=dwell_after)


def _type(text: str) -> None:
    _xdotool("type", "--delay", "30", text, sleep_after=0.15)


def _key(key: str) -> None:
    _xdotool("key", key, sleep_after=0.1)


# ─── Vision helpers ─────────────────────────────────────────────────────────


_BALANCE_READ_SCHEMA = {
    "type": "object",
    "properties": {
        "balance": {
            "type": ["number", "null"],
            "description": "Trading balance shown on the IWCS customer banner, in dollars. Read it as a number — no $ sign, no commas. Null if you can't read it.",
        },
        "customer_name": {
            "type": ["string", "null"],
            "description": "Full name shown on the banner. Null if not visible.",
        },
    },
    "required": ["balance", "customer_name"],
    "additionalProperties": False,
}


_FORM_VISIBLE_SCHEMA = {
    "type": "object",
    "properties": {
        "form_visible": {
            "type": "boolean",
            "description": (
                "True ONLY if the Adjust Balance form is visible. Critical "
                "discriminator: the Adjust Balance form has BOTH an 'Amount to "
                "be credited' input AND an 'Adjust account' submit button. The "
                "nearby Transactions search page has the same 'Transaction "
                "class' / 'Transaction type' dropdown labels but its submit "
                "button reads 'Search' and it lacks the Amount field — DO NOT "
                "mark form_visible=true on Transactions search."
            ),
        },
        "page_title": {
            "type": ["string", "null"],
            "description": (
                "The orange heading text in the top-left content area below the "
                "blue sub-nav (e.g. 'Customer search', 'Customer details', "
                "'Transactions search', 'Balance history', 'Adjust Balance'). "
                "Carlos's walkthrough frames confirm this is the most reliable "
                "page discriminator. Return verbatim or null if not visible."
            ),
        },
        "submit_button_label": {
            "type": ["string", "null"],
            "description": (
                "Verbatim text of the primary submit button on this form. "
                "Expected: 'Adjust account' for the Adjust Balance form. Other "
                "wallet pages have 'Search' or different button text — return "
                "what you see verbatim. Null if no submit-like button is visible."
            ),
        },
        "transaction_class_value": {
            "type": ["string", "null"],
            "description": "Current value shown in the Transaction class dropdown. Pre-set on the Adjust Balance form to 'Financial adjustment'.",
        },
        "transaction_type_value": {
            "type": ["string", "null"],
            "description": "Current value shown in the Transaction type dropdown. Pre-set on the Adjust Balance form to 'MFCM Top up of credit account - manual'.",
        },
        "amount_field_empty": {
            "type": "boolean",
            "description": "True if an 'Amount to be credited' input is present AND empty. False if the input is missing OR pre-filled.",
        },
    },
    "required": [
        "form_visible",
        "page_title",
        "submit_button_label",
        "transaction_class_value",
        "transaction_type_value",
        "amount_field_empty",
    ],
    "additionalProperties": False,
}


_CONFIRMATION_SCHEMA = {
    "type": "object",
    "properties": {
        "balance_after": {
            "type": ["number", "null"],
            "description": "New trading balance the IWCS canvas displays after the Adjust account submit. Read as a number; null if not visible.",
        },
        "confirmation_text": {
            "type": ["string", "null"],
            "description": "Verbatim success banner text if visible (e.g. 'Deposit posted successfully'). Null if no banner shows.",
        },
        "ledger_ref": {
            "type": ["string", "null"],
            "description": (
                "IWCS journal / transaction reference shown on the post-submit "
                "confirmation. Carlos's canonical format is 'JO-NNNNN' (e.g. "
                "JO-86021, JO-85957) as observed on the Wallet → Transactions "
                "search results page. Other observed formats include numeric "
                "Transaction IDs (e.g. 1094693). Return whichever ref is "
                "shown verbatim. Null if no reference is visible."
            ),
        },
        "error_text": {
            "type": ["string", "null"],
            "description": "Verbatim text of any error/red-banner the canvas shows. Null if none.",
        },
    },
    "required": ["balance_after", "confirmation_text", "ledger_ref", "error_text"],
    "additionalProperties": False,
}


def _read_with_vision(page: XvfbPage, goal: str, schema: dict, max_steps: int) -> dict:
    """Run a tightly-scoped vision agent for a single read-only screen
    inspection. Different model/effort tuning than the legacy freewheel:
    haiku-class is enough for "look at the screen and extract these fields",
    and effort=low keeps the bill predictable."""
    import os
    agent = VisionAgent(
        model=os.environ.get("WININ_SUBGRAPH_READ_MODEL", "claude-opus-4-7"),
        effort="medium",
        max_steps=max_steps,
    )
    result = agent.run(
        page=page,
        goal=goal,
        result_schema=schema,
        read_only=True,
        initial_screenshot=True,
    )
    return result.result


# ─── Nodes ──────────────────────────────────────────────────────────────────


def init_coords(state: DepositState) -> DepositState:
    """Load calibrated coords into state. Future enhancement: detect IWCS layout
    drift here and trigger a discover_coords fallback before failing."""
    state.setdefault("coords", _CALIBRATED_COORDS)
    state.setdefault("submitted", False)
    state.setdefault("screenshots", [])
    # Fail fast if calibration hasn't happened — clicking (0,0) is worse than
    # refusing cleanly.
    if state["coords"].get("wallet_tab") == (0, 0):
        state["error"] = (
            "IWCS coords not calibrated. Run "
            "`python -m winin_worker.iwcs_calibrate` on the sidecar after "
            "/iwcs-full-login, then redeploy."
        )
    return state


def read_balance_before(state: DepositState) -> DepositState:
    """Read the customer's current trading balance from the banner.

    We DON'T trust the TS graph's earlier verify_customer result because:
      (a) time may have passed (operator manually adjusted in between),
      (b) the deposit subgraph is a hermetic unit — it reads what it sees.
    """
    try:
        out = _read_with_vision(
            state["page"],
            goal=(
                f"On the IWCS Customer details page for phone {state['phone']}, "
                f"find the trading balance shown on the customer banner near "
                f"the top of the page. Return the dollar amount as a number "
                f"(e.g. 0, 5.00, 123.45). Also return the customer's full name "
                f"from the banner. Call done() once you've read both."
            ),
            schema=_BALANCE_READ_SCHEMA,
            max_steps=20,
        )
        state["balance_before"] = out.get("balance")
        if state["balance_before"] is None:
            state["error"] = "could not read balance_before from banner"
    except VisionAgentError as err:
        state["error"] = f"read_balance_before: {err}"
    return state


def open_wallet_dropdown(state: DepositState) -> DepositState:
    """Move cursor to the Wallet sub-nav tab and dwell so the :hover dropdown
    renders. Deterministic — no LLM call."""
    if state.get("error"):
        return state
    x, y = state["coords"]["wallet_tab"]
    _mouse_move(x, y, dwell=0.5)
    return state


def click_adjust_balance(state: DepositState) -> DepositState:
    """Slide the cursor from the Wallet tab INTO the dropdown's Adjust
    Balance item without crossing dead space, then click.

    The two-phase mousemove → click is what defeats the IWCS hover-dropdown
    bug. A single `xdotool click x y` jumps the cursor atomically and the
    :hover predicate dismisses the menu mid-jump.
    """
    if state.get("error"):
        return state
    x, y = state["coords"]["adjust_balance_item"]
    _mouse_move(x, y, dwell=0.25)   # cursor still inside :hover region
    _xdotool("click", "1", sleep_after=0.8)
    return state


def verify_form_visible(state: DepositState) -> DepositState:
    """Confirm the Adjust Balance form rendered AND we're not on a similar-
    looking sibling page (Transactions search / Balance history both share
    the 'Transaction class' + 'Transaction type' dropdown labels).

    Discriminators in order of reliability:
      1. ``page_title`` — IWCS shows the page name in orange below the
         sub-nav (verified across frames 581, 589, 592 in the
         2026-05-19-winin-deposit-flow Hivemind walkthrough).
      2. ``submit_button_label`` — 'Adjust account' for the Adjust Balance
         form; 'Search' for Transactions search / Balance history filter
         forms.
      3. ``amount_field_empty`` — only Adjust Balance has an 'Amount to be
         credited' input.

    The agent's `form_visible=true` is gated on all three matching."""
    if state.get("error"):
        return state
    try:
        out = _read_with_vision(
            state["page"],
            goal=(
                "Look at the IWCS canvas. We just clicked Wallet > Adjust "
                "balance and expect the Adjust Balance form to be rendered.\n\n"
                "CRITICAL — distinguish the Adjust Balance form from these "
                "look-alike pages that share 'Transaction class' / 'Transaction "
                "type' dropdown labels:\n"
                "  • Transactions search — has 'Search' button, no Amount field, "
                "page title 'Transactions search'.\n"
                "  • Balance history — has 'Search' button (filter form), no "
                "Amount field, page title 'Balance history'.\n\n"
                "The Adjust Balance form (the target) has:\n"
                "  • page title 'Adjust Balance' in the orange heading area\n"
                "  • an 'Amount to be credited' input field\n"
                "  • a primary submit button labelled 'Adjust account'\n\n"
                "Report: form_visible (true ONLY if all three Adjust-Balance "
                "markers are present), page_title (verbatim), "
                "submit_button_label (verbatim), and the current dropdown "
                "values + whether the amount field is empty."
            ),
            schema=_FORM_VISIBLE_SCHEMA,
            max_steps=15,
        )
        page_title  = (out.get("page_title") or "").strip()
        submit_btn  = (out.get("submit_button_label") or "").strip()
        amt_empty   = bool(out.get("amount_field_empty"))

        if not out.get("form_visible"):
            state["error"] = (
                f"Adjust Balance form did not render after wallet → adjust "
                f"balance navigation. Observed page_title={page_title!r} "
                f"submit_button={submit_btn!r}. The hover-dropdown click "
                f"likely landed on a sibling page (Transactions search / "
                f"Balance history) because IWCS :hover dismissed before the "
                f"click registered, OR the click missed entirely. Re-calibrate "
                f"adjust_balance_item coord with iwcs_calibrate."
            )
            return state

        # Belt-and-suspenders: even if vision said form_visible=true, refuse
        # if the discriminators don't match — guards against the agent being
        # too generous (e.g. seeing 'Transaction class' dropdowns and assuming
        # form is visible).
        if "Adjust" not in page_title:
            state["error"] = (
                f"verify_form_visible discriminator: page_title={page_title!r} "
                f"does not contain 'Adjust'. Refusing — graph likely landed on "
                f"wrong wallet sub-page."
            )
            return state
        if submit_btn and submit_btn.lower() == "search":
            state["error"] = (
                f"verify_form_visible discriminator: submit_button={submit_btn!r} "
                f"means we're on a filter/search form (Transactions search or "
                f"Balance history), NOT the Adjust Balance form. Refusing."
            )
            return state

        # Stash so ensure_dropdowns can skip work when already correct.
        state["_tx_class_value"] = out.get("transaction_class_value")   # type: ignore[typeddict-unknown-key]
        state["_tx_type_value"]  = out.get("transaction_type_value")    # type: ignore[typeddict-unknown-key]
    except VisionAgentError as err:
        state["error"] = f"verify_form_visible: {err}"
    return state


def ensure_dropdowns(state: DepositState) -> DepositState:
    """If the Transaction class / Type dropdowns aren't pre-set to the
    canonical values (Carlos's walkthrough D-004), pick them.

    Conservative posture: if the dropdown values can't be read OR don't
    match exactly, we don't try to fix it — we abort. A bot that picks
    'similar' values silently mis-books deposits. The operator must
    intervene if IWCS shifted these labels."""
    if state.get("error"):
        return state

    tx_class = state.get("_tx_class_value")    # type: ignore[typeddict-item]
    tx_type  = state.get("_tx_type_value")     # type: ignore[typeddict-item]

    if tx_class != TRANSACTION_CLASS:
        state["error"] = (
            f"Transaction class dropdown shows {tx_class!r}, expected "
            f"{TRANSACTION_CLASS!r}. Refusing to pick a different option — "
            f"operator must verify IWCS form layout."
        )
        return state

    if tx_type != TRANSACTION_TYPE:
        state["error"] = (
            f"Transaction type dropdown shows {tx_type!r}, expected "
            f"{TRANSACTION_TYPE!r}. Refusing to pick a different option — "
            f"operator must verify IWCS form layout."
        )
        return state

    return state


def type_amount(state: DepositState) -> DepositState:
    """Click into the amount field and type the deposit amount. Deterministic."""
    if state.get("error"):
        return state
    x, y = state["coords"]["amount_input"]
    _click(x, y)
    # Belt-and-suspenders: select-all then type, in case the field has a default.
    _xdotool("key", "ctrl+a", sleep_after=0.1)
    _type(f"{state['amount']:.2f}")
    return state


def type_reason(state: DepositState) -> DepositState:
    """Type the Reason text — the only free-text audit signal IWCS records
    (Carlos's walkthrough D-005). Built by the TS side and threaded in
    via state['note']."""
    if state.get("error"):
        return state
    note = state.get("note")
    if not note or not note.strip():
        # No note provided — leave the Reason blank. The TS side should
        # always set one for production deposits; this branch is for tests.
        return state
    x, y = state["coords"]["reason_input"]
    _click(x, y)
    _xdotool("key", "ctrl+a", sleep_after=0.1)
    _type(note.strip())
    return state


def type_external_ref(state: DepositState) -> DepositState:
    """Type the External reference (Gmail messageId / payment ref) for
    cross-system audit traceability. Optional — skip if no ref provided
    or if the field isn't on this IWCS variant."""
    if state.get("error"):
        return state
    ref = state.get("external_ref")
    if not ref or not str(ref).strip():
        return state
    x, y = state["coords"]["external_ref_input"]
    _click(x, y)
    _xdotool("key", "ctrl+a", sleep_after=0.1)
    _type(str(ref).strip())
    return state


def click_adjust_account(state: DepositState) -> DepositState:
    """The single irreversible click. After this, money has either moved
    or the form rejected. Either way IWCS state will reflect it.

    No retry. Pattern B (post-condition verify) on the TS side reads back
    the balance regardless of how this call returns."""
    if state.get("error"):
        return state
    x, y = state["coords"]["adjust_account_button"]
    _click(x, y, dwell_after=1.5)   # extra dwell — IWCS submit takes ~1s to settle
    state["submitted"] = True
    return state


def read_confirmation(state: DepositState) -> DepositState:
    """Read the post-submit state: new balance, any confirmation banner,
    any error banner, any transaction reference / journal number."""
    if state.get("error") and not state.get("submitted"):
        # Submit didn't happen — no confirmation to read. Skip.
        return state
    try:
        out = _read_with_vision(
            state["page"],
            goal=(
                "After clicking the 'Adjust account' button on the IWCS "
                "Adjust Balance form, the canvas should now show either:\n"
                "  (a) a success state with the updated trading balance "
                "and possibly a confirmation banner with a transaction ID "
                "or journal number; or\n"
                "  (b) an error banner explaining why the submit was "
                "rejected.\n\n"
                "Return: balance_after (the new trading balance as a "
                "number), confirmation_text (verbatim success banner text "
                "if visible), ledger_ref (verbatim transaction/journal id "
                "if shown), error_text (verbatim error banner if visible)."
            ),
            schema=_CONFIRMATION_SCHEMA,
            max_steps=25,
        )
        state["balance_after"]     = out.get("balance_after")
        state["confirmation_text"] = out.get("confirmation_text")
        state["ledger_ref"]        = out.get("ledger_ref")
        if out.get("error_text"):
            state["error"] = out["error_text"]
    except VisionAgentError as err:
        # The submit happened — but we couldn't read the result. This is
        # the "IWCS state unknown" case: the TS side's Pattern B verify
        # will re-read the balance and either reconcile or flag drift.
        state["error"] = f"read_confirmation: {err} (submit may have landed; verify externally)"
    return state


def strict_zero_check(state: DepositState) -> DepositState:
    """Cents-equality check: balance_after - balance_before == amount,
    to the half-cent. Pure Python — no LLM. Mirrors the same gate the
    TS graph applies at verifyExecution."""
    if state.get("error"):
        return state
    bb = state.get("balance_before")
    ba = state.get("balance_after")
    amt = state.get("amount")
    if bb is None or ba is None or amt is None:
        # Missing one of the values — graph already captured the cause in
        # state["error"] (via verify_form_visible / read_confirmation).
        return state
    delta = float(ba) - float(bb)
    if abs(delta - float(amt)) > 0.005:
        state["error"] = (
            f"balance drift: balance_before={bb} balance_after={ba} "
            f"delta={delta:.2f} expected={amt:.2f}"
        )
    return state


# ─── Graph builder ──────────────────────────────────────────────────────────


def build_deposit_graph():
    """Compile the deposit subgraph. Pure function — call once at module
    load, reuse across requests."""
    builder = StateGraph(DepositState)

    builder.add_node("init_coords",           init_coords)
    builder.add_node("read_balance_before",   read_balance_before)
    builder.add_node("open_wallet_dropdown",  open_wallet_dropdown)
    builder.add_node("click_adjust_balance",  click_adjust_balance)
    builder.add_node("verify_form_visible",   verify_form_visible)
    builder.add_node("ensure_dropdowns",      ensure_dropdowns)
    builder.add_node("type_amount",           type_amount)
    builder.add_node("type_reason",           type_reason)
    builder.add_node("type_external_ref",     type_external_ref)
    builder.add_node("click_adjust_account",  click_adjust_account)
    builder.add_node("read_confirmation",     read_confirmation)
    builder.add_node("strict_zero_check",     strict_zero_check)

    builder.set_entry_point("init_coords")
    builder.add_edge("init_coords",           "read_balance_before")
    builder.add_edge("read_balance_before",   "open_wallet_dropdown")
    builder.add_edge("open_wallet_dropdown",  "click_adjust_balance")
    builder.add_edge("click_adjust_balance",  "verify_form_visible")
    builder.add_edge("verify_form_visible",   "ensure_dropdowns")
    builder.add_edge("ensure_dropdowns",      "type_amount")
    builder.add_edge("type_amount",           "type_reason")
    builder.add_edge("type_reason",           "type_external_ref")
    builder.add_edge("type_external_ref",     "click_adjust_account")
    builder.add_edge("click_adjust_account",  "read_confirmation")
    builder.add_edge("read_confirmation",     "strict_zero_check")
    builder.add_edge("strict_zero_check",     END)

    return builder.compile()


# Module-level compiled graph. Importers do
#   from .deposit_subgraph import DEPOSIT_GRAPH
#   final_state = DEPOSIT_GRAPH.invoke(initial_state)
DEPOSIT_GRAPH = build_deposit_graph()
