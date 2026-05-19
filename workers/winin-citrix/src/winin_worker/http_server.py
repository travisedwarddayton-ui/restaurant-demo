"""HTTP sidecar for the TS LangGraph.

The TS deposit-graph (src/winin/deposit-graph.ts) is the single orchestrator
for Winin deposits. Citrix automation is vision-driven and inherently
coarse-grained — you cannot pause the vision agent mid-canvas to do
side work and resume — so this server exposes 4 coarse endpoints rather
than mirroring the TS graph's per-step contract.

Endpoints
─────────
POST /verify       — phone-only customer lookup + compliance reads.
POST /deposit      — irreversible IWCS write. Pattern B on the TS side
                     (no retry; ambiguity surfaces via the response).
POST /voucher      — Manage Vouchers → Add new. Post-deposit, separate.
POST /role-check   — startup health check: operator role visibility.
GET  /healthz      — sidecar + Citrix session liveness.

Session + threading model
─────────────────────────
A single ``CitrixClient`` is held across requests (the Python module
explicitly amortizes the StoreFront login across many ``verify_customer``
/ ``deposit`` calls). All Playwright operations run inside a SINGLE
dedicated worker thread (`_pw_thread`) — Playwright's sync API is bound
to the thread that started it, so calling it from arbitrary FastAPI
threadpool workers fails with "Playwright Sync API inside the asyncio
loop". The route handlers push closures onto `_pw_requests` and block on
a private response queue (regular threading.Queue, no asyncio).

This also serializes all Citrix operations naturally — one worker thread,
one queue, no concurrent canvas mutation. Throughput is intentionally
~1 deposit at a time, matching Carlos's manual workflow and the per-
customer lock in the TS graph upstream.

Discovered 2026-05-14 via end-to-end dry-run against revision
cao-agent-platform-00053-6gz, which exposed the Playwright thread-
affinity issue under FastAPI's default threadpool.

Auth
────
Bearer token in the ``Authorization`` header. The token must match
``WININ_SIDECAR_TOKEN`` env var (set on both sidecar and TS service).
This is a private VPC-only service — the token is defense-in-depth in
case the firewall is misconfigured. Reject every call with a missing
or mismatched token; never log the token value.
"""
from __future__ import annotations

import logging
import os
import queue
import subprocess
import sys
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Callable, Optional, TypeVar

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ConfigDict

from .citrix_client import (
    CitrixClient, CitrixError, CitrixLoginError, WriteOperationDisabled,
    wallet_compliance_block,
)
from .config import Config, ConfigError
from .vision_agent import VisionAgent, VisionAgentError, MaxStepsExceeded
from .xvfb_page import XvfbPage, XvfbInputError

log = logging.getLogger(__name__)


# ─── singleton state + dedicated Playwright worker thread ───────────────────
#
# Playwright's sync API is bound to the thread that called
# sync_playwright().start() — calling its methods from any other thread
# fails. FastAPI sync handlers run in a threadpool that spawns multiple
# worker threads across requests, so we cannot just touch the CitrixClient
# from a route handler directly.
#
# Mitigation (discovered 2026-05-14): a SINGLE dedicated worker thread
# owns all Playwright operations. FastAPI handlers push closures onto a
# queue and block on a response queue — both regular threading.Queue
# objects, no asyncio involvement. The handler thread doesn't touch
# Playwright at all; the worker thread doesn't touch HTTP at all.
#
# This also implicitly serializes all Citrix operations (one worker,
# one queue) — equivalent to the old threading.Lock approach but
# structurally enforced.

_T = TypeVar("_T")

_pw_requests: "queue.Queue[Optional[tuple[Callable, queue.Queue]]]" = queue.Queue()
_client: Optional[CitrixClient] = None
_client_started_at: float = 0.0
_config: Optional[Config] = None


def _get_config() -> Config:
    """Cheap to call from any thread — no Playwright involvement."""
    global _config
    if _config is None:
        _config = Config.from_env()
    return _config


def _build_client_in_pw_thread() -> CitrixClient:
    """Construct + open the CitrixClient. MUST run inside the worker
    thread because Playwright's sync API is thread-bound."""
    global _client, _client_started_at
    if _client is not None:
        return _client
    cfg = _get_config()
    screenshots_dir = (
        Path(os.environ["WININ_SCREENSHOTS_DIR"]).expanduser()
        if os.environ.get("WININ_SCREENSHOTS_DIR")
        else None
    )
    c = CitrixClient(
        cfg.storefront_url,
        cfg.storefront_user,
        cfg.storefront_pass,
        headless=cfg.citrix_headless,
        insecure=cfg.storefront_insecure,
        screenshots_dir=screenshots_dir,
        read_only=not cfg.execute_enabled,
        store_path=cfg.storefront_store_path,
    )
    c.open()
    _client = c
    _client_started_at = time.time()
    log.info("CitrixClient opened (read_only=%s, headless=%s, store=%s)",
             not cfg.execute_enabled, cfg.citrix_headless, cfg.storefront_store_path)
    return _client


def _pw_worker() -> None:
    """The Playwright thread. Reads jobs off the queue forever.

    Pulls (fn, response_queue) tuples; calls fn() in this thread; posts
    ('ok', result) or ('err', exception) on the response queue. A None
    job is the shutdown sentinel (from the FastAPI lifespan stop).
    """
    log.info("Playwright worker thread started")
    while True:
        item = _pw_requests.get()
        if item is None:
            log.info("Playwright worker received shutdown sentinel")
            return
        fn, resp_q = item
        try:
            resp_q.put(("ok", fn()))
        except BaseException as exc:    # noqa: BLE001 — surface every failure to the requester
            resp_q.put(("err", exc))


_pw_thread = threading.Thread(target=_pw_worker, name="playwright", daemon=True)
_pw_thread.start()


def _pw_call(fn: Callable[[], _T]) -> _T:
    """Run `fn` inside the dedicated Playwright thread and return its result.

    The FastAPI handler thread blocks on `_resp.get()`, which is a regular
    threading.Queue — NO asyncio involvement, so Playwright's "running
    loop" check sees nothing and the sync API is happy. Exceptions raised
    inside `fn` are re-raised here.
    """
    resp: "queue.Queue[tuple[str, object]]" = queue.Queue(maxsize=1)
    _pw_requests.put((fn, resp))
    status, payload = resp.get()
    if status == "err":
        raise payload   # type: ignore[misc]
    return payload      # type: ignore[return-value]


def _close_client_in_pw_thread() -> None:
    global _client
    if _client is not None:
        try:
            _client.close()
        except Exception as err:
            log.warning("error closing CitrixClient: %s", err)
        finally:
            _client = None


def _close_client() -> None:
    """Tell the worker thread to close the client + exit. Called from
    the FastAPI lifespan shutdown."""
    try:
        _pw_call(_close_client_in_pw_thread)
    except Exception as err:
        log.warning("close path failed: %s", err)
    _pw_requests.put(None)   # shutdown sentinel


# ─── request/response models ─────────────────────────────────────────────────

class VerifyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    phone: str = Field(..., min_length=1)


class WalletResponse(BaseModel):
    """Mirrors workers/winin-citrix/src/winin_worker/citrix_client.py::WalletRecord.

    Field names use snake_case in the wire protocol so the Python dataclass
    serializes straight through; the TS side normalizes to camelCase on receipt.
    A computed ``compliance_block`` field is included so the TS graph can
    refuse a deposit without re-implementing the compliance gate in TS.
    """
    phone:               str
    customer:            Optional[str]
    balance:             Optional[float]
    account_status:      Optional[str] = None
    can_log_on:          Optional[bool] = None
    excluded_areas:      Optional[str] = None
    suspension:          Optional[str] = None
    failed_clawbacks:    Optional[str] = None
    verification_state:  Optional[str] = None
    language:            Optional[str] = None
    compliance_block:    Optional[str] = None   # non-null = refuse this customer


class DepositRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    phone:           str   = Field(..., min_length=1)
    amount:          float = Field(..., gt=0)
    note:            Optional[str] = None
    external_ref:    Optional[str] = None
    max_amount:      Optional[float] = Field(None, gt=0)
    screenshot:      Optional[str]   = None   # filename hint, written under WININ_SCREENSHOTS_DIR
    # Cross-system idempotency key from the TS deposit-graph's audit row.
    # Travis 2026-05-19: the TS driver sends this for traceability; the
    # sidecar currently logs+embeds it in the IWCS Notes field via the
    # downstream `note` plumbing but doesn't act on it directly until
    # Phase B (/find-deposit needs to look up IWCS rows by this exact
    # key). Accepting the field here keeps the contract explicit and
    # prevents extra=forbid from 422-ing the /deposit call.
    idempotency_key: Optional[str] = None


class DepositResponse(BaseModel):
    phone:           str
    amount:          float
    balance_before:  Optional[float]
    balance_after:   Optional[float]
    ledger_ref:      Optional[str]
    evidence_path:   Optional[str]
    error:           Optional[str]


class VoucherRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    phone:         str   = Field(..., min_length=1)
    voucher_type:  str   = Field(..., min_length=1)
    amount:        float = Field(..., gt=0)
    description:   str   = ""
    note:          Optional[str] = None
    screenshot:    Optional[str] = None


class VoucherResponse(BaseModel):
    phone:              str
    voucher_type:       str
    amount:             float
    submitted:          bool
    confirmation_text:  Optional[str]
    evidence_path:      Optional[str]
    error:              Optional[str]


class RoleCheckRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    test_phone: str = Field(..., min_length=1)


class RoleCheckResponse(BaseModel):
    ok:                       bool
    adjust_balance_visible:   bool
    manage_vouchers_visible:  bool
    notes:                    str
    error:                    Optional[str]


class HealthResponse(BaseModel):
    ok:               bool
    session_state:    str        # 'cold' | 'warm'
    uptime_seconds:   float
    execute_enabled:  bool
    store_path:       str
    operator_nickname: str
    # AuthFailureLatch — {"tripped": bool, "reason": str|None, "at": iso8601|None}
    # When tripped, every credentialed endpoint refuses with 503 until the
    # service is restarted. See AuthFailureLatch class below.
    auth_failure_latch: dict = Field(default_factory=lambda: {"tripped": False, "reason": None, "at": None})


# ─── lifespan + app ──────────────────────────────────────────────────────────

@asynccontextmanager
async def _lifespan(app: FastAPI):
    """FastAPI lifespan — close the Citrix client on shutdown.

    We don't pre-open the client at startup: that would block ``uvicorn``
    until StoreFront login completes (10–20 s), making the systemd-managed
    service appear to fail its initial healthcheck. Lazy-open on the first
    real request is the cheap correct behavior — ``/healthz`` returns
    ``session_state='cold'`` until then.
    """
    try:
        # Validate config at startup; cheap and surfaces missing env vars
        # immediately rather than on the first deposit.
        _get_config()
        yield
    finally:
        _close_client()


app = FastAPI(
    title="Winin Citrix Sidecar",
    version="1.0.0",
    description="Coarse-grained HTTP API for IWCS automation. Owns the warm Citrix session.",
    lifespan=_lifespan,
)


# ─── auth ────────────────────────────────────────────────────────────────────

def _check_auth(authorization: Optional[str]) -> None:
    """Validate the bearer token. Always raise the same error shape so
    a probe can't distinguish 'wrong token' from 'no token configured'."""
    expected = os.environ.get("WININ_SIDECAR_TOKEN")
    if not expected:
        # Fail-closed: if the operator forgot to set the token, refuse all
        # requests rather than serve unauthenticated.
        raise HTTPException(status_code=503, detail="sidecar token not configured")
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="missing bearer token")
    token = authorization.removeprefix("Bearer ").strip()
    # Constant-time compare to defeat timing oracles.
    import hmac as _hmac
    if not _hmac.compare_digest(token, expected):
        raise HTTPException(status_code=401, detail="invalid bearer token")


# ─── AuthFailureLatch — one-strike-and-disable for Citrix login failures ────
#
# Travis's hard rule (2026-05-14): NEVER retry a failed Citrix login. Any
# auth-shaped failure must permanently disable the worker until a human
# verifies the credentials and restarts the service. Three retries against
# a real corporate AD account would lock cdevarona out — and Carlos and
# operations staff log in with the same identity, so a lockout halts the
# whole business.
#
# The latch is process-local module state. ``trip()`` is idempotent.
# ``check()`` is called at the start of every Citrix-touching endpoint
# (verify/deposit/voucher/role-check). /healthz reports the status so the
# TS graph and the readiness probe can see the latch without touching it.
# /inspect-login does NOT check the latch (it's pure DOM read, no auth).

class AuthFailureLatch:
    _tripped: bool = False
    _reason:  Optional[str] = None
    _at:      Optional[str] = None

    @classmethod
    def trip(cls, stage: str, detail: str) -> None:
        if cls._tripped:
            return
        cls._tripped = True
        cls._reason  = f"{stage}: {detail}"
        cls._at      = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        log.error(
            "AUTH FAILURE LATCH TRIPPED — %s. Worker disabled until "
            "winin-worker.service is restarted.", cls._reason,
        )

    @classmethod
    def check(cls) -> None:
        if cls._tripped:
            raise HTTPException(
                status_code=503,
                detail=(
                    f"auth_failure_latch_tripped at {cls._at}: {cls._reason}. "
                    "Verify Citrix credentials are correct, then restart "
                    "winin-worker.service. NEVER retry without restart — "
                    "doing so risks account lockout on the shared cdevarona AD account."
                ),
            )

    @classmethod
    def status(cls) -> dict:
        return {"tripped": cls._tripped, "reason": cls._reason, "at": cls._at}


# ─── endpoints ───────────────────────────────────────────────────────────────

@app.get("/healthz", response_model=HealthResponse)
def healthz() -> HealthResponse:
    """Unauthenticated liveness probe. Reveals only structural state —
    no customer data, no credentials. Safe for k8s/uptime monitors."""
    cfg = _get_config()
    return HealthResponse(
        ok=True,
        session_state="warm" if _client is not None else "cold",
        uptime_seconds=(time.time() - _client_started_at) if _client_started_at else 0.0,
        execute_enabled=cfg.execute_enabled,
        store_path=cfg.storefront_store_path,
        operator_nickname=cfg.operator_nickname,
        auth_failure_latch=AuthFailureLatch.status(),
    )


@app.post("/verify", response_model=WalletResponse)
def verify(
    req: VerifyRequest,
    authorization: Optional[str] = Header(default=None),
) -> WalletResponse:
    """Phone-only customer lookup. Returns the wallet banner fields AND
    the precomputed compliance refusal reason (or null if the customer
    is clear to deposit). The TS graph consumes ``compliance_block`` as
    a fast-fail: any non-null value short-circuits the deposit flow.

    2026-05-14 rewrite: delegates to the XvfbPage + VisionAgent path
    (same as /iwcs-customer-lookup) rather than CitrixClient. The
    CitrixClient model assumed IWCS launches as an in-browser web app,
    but THIS deployment of IWCS launches as a Citrix Workspace .ica
    file (downloaded → wfica → Xvfb). Clicking the IWCS tile in the
    CitrixClient browser triggers a download, never an in-browser
    navigation — so CitrixClient.launch_iwcs's expect_navigation
    timed out on every call.

    The Xvfb session managed by /iwcs-full-login is the source of
    truth for IWCS state. Reading customer wallet fields from there
    via the vision agent is the only path that actually works for
    this deployment.
    """
    _check_auth(authorization)
    AuthFailureLatch.check()

    import base64

    # Sanity-clean the phone (digits only) — mirror /iwcs-customer-lookup.
    phone = "".join(ch for ch in req.phone if ch.isdigit())
    if len(phone) < 7:
        raise HTTPException(status_code=400, detail=f"phone too short: {req.phone!r}")

    page = XvfbPage(display=":99", viewport=(1920, 1080))

    # Verify the IWCS session is warm. /iwcs-full-login is the only path
    # that can establish it; the TS self-healing wrapper triggers that
    # endpoint on the logged-out signature, so we surface a clean
    # error here and let the TS layer drive recovery.
    titles = page.list_windows()
    iwcs_visible = any("Integrated Wallet" in t for t in titles)
    if not iwcs_visible:
        log.warning("verify: IWCS not visible on Xvfb (windows=%s)", titles)
        raise HTTPException(
            status_code=503,
            detail="IWCS session not warm — call /iwcs-full-login first (windows=%s)" % titles,
        )

    # Run the vision agent on the SAME goal as /iwcs-customer-lookup.
    # Travis 2026-05-19: was hardcoded max_steps=25 since the 2026-05-14
    # rewrite — too tight once IWCS UI started requiring more clicks.
    # Now env-configurable with a generous default; tune via env if needed.
    try:
        agent = VisionAgent(
            model="claude-opus-4-7",
            effort="high",
            max_steps=int(os.environ.get("WININ_VERIFY_MAX_STEPS", "100")),
        )
        result = agent.run(
            page=page,
            goal=_customer_lookup_goal(phone),
            result_schema=_CUSTOMER_LOOKUP_RESULT_SCHEMA,
            read_only=True,
            initial_screenshot=True,
        )
    except VisionAgentError as err:
        log.exception("verify: vision agent failed for phone=%s", phone)
        raise HTTPException(status_code=502, detail=f"vision agent: {err}") from err
    except Exception as err:
        log.exception("verify: unexpected error for phone=%s", phone)
        raise HTTPException(status_code=500, detail=f"internal error: {err}") from err

    r = result.result
    customer_name      = r.get("customer_name")
    trading_balance    = r.get("trading_balance_usd")
    account_status     = r.get("account_status")
    can_log_on         = r.get("can_log_on")
    excluded_areas     = r.get("excluded_areas")
    suspension         = r.get("suspension")
    failed_clawbacks   = r.get("failed_clawbacks")     # Travis 2026-05-19: now actually read
    verification_state = r.get("verification_state")

    # Construct a minimal Wallet shape for the compliance computation.
    # The legacy CitrixClient.verify_customer returned a richer object;
    # we mirror the fields the compliance gate needs.
    class _Wallet:
        pass
    wallet = _Wallet()
    wallet.phone              = phone
    wallet.customer           = customer_name
    wallet.balance            = trading_balance
    wallet.account_status     = account_status
    wallet.can_log_on         = can_log_on
    wallet.excluded_areas     = excluded_areas
    wallet.suspension         = suspension
    wallet.failed_clawbacks   = failed_clawbacks
    wallet.verification_state = verification_state
    wallet.language           = None

    # Same server-side compliance computation as before — both /verify
    # and /deposit consult wallet_compliance_block so behavior is
    # consistent across the two surfaces.
    block = wallet_compliance_block(wallet) if customer_name is not None else None

    return WalletResponse(
        phone=phone,
        customer=customer_name,
        balance=trading_balance,
        account_status=account_status,
        can_log_on=can_log_on,
        excluded_areas=excluded_areas,
        suspension=suspension,
        failed_clawbacks=failed_clawbacks,
        verification_state=verification_state,
        language=None,
        compliance_block=block,
    )


# ─── /deposit result schema + goal text (Xvfb path, 2026-05-19) ─────────────

_DEPOSIT_XVFB_RESULT_SCHEMA: dict = {
    "type": "object",
    "properties": {
        "balance_before": {
            "type": ["number", "null"],
            "description": "Wallet balance the canvas displays BEFORE you click the Submit/Confirm button on the Adjust Balance form. Read it as a number (no $ sign). Null if you cannot read it.",
        },
        "balance_after": {
            "type": ["number", "null"],
            "description": "Wallet balance the canvas displays AFTER the submit lands. Read it as a number (no $ sign). Null if you cannot read it.",
        },
        "submitted": {
            "type": "boolean",
            "description": "True only if you actually clicked the final Submit/Confirm button on the Adjust Balance form. False if the form was opened but never confirmed.",
        },
        "confirmation_text": {
            "type": ["string", "null"],
            "description": "Verbatim text of any success banner the canvas shows after the submit. Null if no such text appears.",
        },
        "ledger_ref": {
            "type": ["string", "null"],
            "description": "IWCS journal entry / transaction reference number shown on the post-submit confirmation (Transaction ID, Reference, Journal #, etc.). Return verbatim or null.",
        },
        "error_text": {
            "type": ["string", "null"],
            "description": "Verbatim text of any error/red-banner the canvas shows. Null if none.",
        },
        "notes": {
            "type": "string",
            "description": "One-sentence description of what you observed.",
        },
    },
    "required": ["balance_before", "balance_after", "submitted", "confirmation_text", "ledger_ref", "error_text", "notes"],
    "additionalProperties": False,
}


# Pinned to Carlos's 2026-04-22 walkthrough demo. If IWCS changes these
# dropdown labels the deposit goal should refuse rather than guess.
_ADJUST_BALANCE_TRANSACTION_CLASS = "Financial adjustment"
_ADJUST_BALANCE_TRANSACTION_TYPE  = "MFCM Top up of credit account - manual"


def _deposit_xvfb_goal(
    *,
    phone:        str,
    amount:       float,
    note:         Optional[str],
    external_ref: Optional[str],
) -> str:
    """Vision-agent goal for the Xvfb-path /deposit. Mirrors the legacy
    CitrixClient._build_deposit_goal contract but adapted for the fact
    that the IWCS canvas is rendered via wfica on Xvfb (not Playwright's
    HTML5 receiver), so the agent starts wherever IWCS currently is —
    typically the customer detail page from a prior /verify or the
    Balance-history view from a prior /customer-balance-history. The
    agent navigates from current state to the Adjust Balance form."""
    amount_str = f"{amount:.2f}"
    tx_class   = _ADJUST_BALANCE_TRANSACTION_CLASS
    tx_type    = _ADJUST_BALANCE_TRANSACTION_TYPE

    # Reason field (only if note provided)
    reason_step = ""
    reason_invariant = ""
    if note and note.strip():
        n = note.strip()
        reason_step = (
            f"(5b) find the field labelled 'Reason' on the Adjust Balance form "
            f"and type this exact string into it: \"{n}\". Do NOT modify any "
            f"other text in that field. "
        )
        reason_invariant = f" The Reason field MUST contain \"{n}\" before step (6)."

    # External reference field (only if provided)
    ext_ref_step = ""
    if external_ref and str(external_ref).strip():
        e = str(external_ref).strip()
        ext_ref_step = (
            f"(5c) find the field labelled 'External reference' on the Adjust "
            f"Balance form and type this exact string into it: \"{e}\". "
        )

    return (
        f"Execute a wallet deposit of ${amount_str} for the IWCS customer "
        f"with phone {phone}. You are currently somewhere inside IWCS "
        f"(customer detail page, balance history, or the wallet overview).\n\n"
        f"IWCS layout reminder — the IWCS application has a sub-navigation "
        f"bar near the top with these tabs: Search | Profile | Wallet | "
        f"Products | Logs. The 'Adjust Balance' button does NOT live on the "
        f"Profile tab (Customer details). It lives on the 'Wallet' tab. "
        f"If you are currently on the Profile or Customer-details view, you "
        f"MUST click the 'Wallet' tab in the IWCS sub-navigation BEFORE you "
        f"can see the Adjust Balance button.\n\n"
        f"Steps:\n"
        f"(1) If the current view is NOT showing customer {phone}, click into "
        f"the customer-lookup field, type {phone}, and press Enter to load "
        f"the customer's profile. If the customer is already loaded, skip.\n"
        f"(1b) IMPORTANT — look at the IWCS sub-nav (Search | Profile | "
        f"Wallet | Products | Logs). If you are NOT already on the 'Wallet' "
        f"tab, click 'Wallet' in the sub-nav exactly once and wait for the "
        f"wallet view to render. The Adjust Balance button is only visible "
        f"on the Wallet tab.\n"
        f"(2) Read and remember the CURRENT trading balance shown on the "
        f"wallet banner — this is balance_before. Return it verbatim as a "
        f"number.\n"
        f"(3) Click the 'Adjust Balance' button on the Wallet tab exactly once.\n"
        f"(4) On the Adjust Balance form, verify the 'Transaction class' "
        f"dropdown shows \"{tx_class}\" and the 'Transaction type' dropdown "
        f"shows \"{tx_type}\". If a dropdown shows something else, click it "
        f"and select the matching label. If neither dropdown contains the "
        f"expected option, call done() with submitted=false and error_text="
        f"\"dropdown missing '{tx_class}' or '{tx_type}'\".\n"
        f"(5) Find the amount/value field and type exactly: {amount_str}\n"
        f"{reason_step}"
        f"{ext_ref_step}"
        f"(6) Click the final Submit/Confirm button on the Adjust Balance "
        f"form exactly once.\n"
        f"(7) Wait for the canvas to update, then read the NEW trading "
        f"balance — this is balance_after. Also capture any confirmation "
        f"banner text and any transaction reference / journal number shown.\n"
        f"(8) Call done() with balance_before, balance_after, submitted=true, "
        f"confirmation_text, ledger_ref (verbatim or null), error_text (null "
        f"unless an error banner appeared).\n\n"
        f"CRITICAL constraints:\n"
        f"- Click 'Adjust Balance' and 'Submit/Confirm' AT MOST ONCE each. "
        f"Wait for the UI to settle after each click — do not re-click if "
        f"nothing seems to happen.\n"
        f"- Do NOT click Cancel, Close, Logout, or any unrelated button.\n"
        f"- The 'Transaction class' MUST equal \"{tx_class}\" and the "
        f"'Transaction type' MUST equal \"{tx_type}\" before step (6).{reason_invariant}\n"
        f"- If at any point the page is on Balance-history or some other "
        f"non-deposit view, find the way back to the customer wallet "
        f"overview (usually a 'Wallet' or 'Customer' tab/link) before "
        f"attempting step (3)."
    )


@app.post("/deposit", response_model=DepositResponse)
def deposit(
    req: DepositRequest,
    authorization: Optional[str] = Header(default=None),
) -> DepositResponse:
    """Execute one IWCS Adjust Balance deposit. The only irreversible
    operation in this service — TS-side wraps in Pattern B (no retry,
    post-condition verify by re-reading balance). HTTP 200 means the
    response body is meaningful; semantic failure rides on ``error``.

    Travis 2026-05-19: rewritten to the XvfbPage + VisionAgent path,
    same pattern as /verify and /customer-balance-history. The legacy
    CitrixClient.deposit code path was dead in this deployment (IWCS
    launches via .ica → wfica → Xvfb, not via Playwright's HTML5
    receiver — so CitrixClient.launch_iwcs's expect_navigation
    always timed out). The session must already be warm via
    /iwcs-full-login; TS layer drives recovery."""
    _check_auth(authorization)
    AuthFailureLatch.check()
    cfg = _get_config()
    if not cfg.execute_enabled:
        return DepositResponse(
            phone=req.phone, amount=req.amount,
            balance_before=None, balance_after=None,
            ledger_ref=None, evidence_path=None,
            error="execute disabled — WININ_EXECUTE_ENABLED is false on the sidecar",
        )

    max_amount = req.max_amount if req.max_amount is not None else cfg.max_deposit_amount

    # Phone sanity
    phone_digits = "".join(ch for ch in req.phone if ch.isdigit())
    if len(phone_digits) < 7:
        raise HTTPException(status_code=400, detail=f"phone too short: {req.phone!r}")

    # Amount sanity
    if not isinstance(req.amount, (int, float)) or req.amount <= 0:
        raise HTTPException(status_code=400, detail=f"amount must be positive, got {req.amount!r}")
    if req.amount > max_amount:
        raise HTTPException(
            status_code=400,
            detail=f"amount {req.amount} exceeds max_amount {max_amount} — refusing",
        )
    # Cents precision — IWCS deals in cents, no sub-cent.
    if round(req.amount, 2) != req.amount:
        raise HTTPException(
            status_code=400,
            detail=f"amount {req.amount} has sub-cent precision — round to cents first",
        )

    page = XvfbPage(display=":99", viewport=(1920, 1080))

    titles = page.list_windows()
    iwcs_visible = any("Integrated Wallet" in t for t in titles)
    if not iwcs_visible:
        log.warning("deposit: IWCS not visible on Xvfb (windows=%s)", titles)
        raise HTTPException(
            status_code=503,
            detail="IWCS session not warm — call /iwcs-full-login first (windows=%s)" % titles,
        )

    log.info(
        "deposit: phone=%s amount=%.2f (max=%.2f) idem=%s",
        phone_digits, req.amount, max_amount, req.idempotency_key or "-",
    )

    # Travis 2026-05-19: replaced the freewheeling VisionAgent.run() loop
    # with an explicit LangGraph subgraph (deposit_subgraph.py). The
    # subgraph decomposes the deposit flow into 12 nodes — most are
    # deterministic xdotool actions; vision is invoked only at the three
    # read-from-screen boundaries (balance_before, form_visible,
    # confirmation). Drops opus-call count from ~100 to ~4 per deposit
    # and eliminates the IWCS hover-dropdown failure mode that bit the
    # freewheel agent (single `click` couldn't keep :hover state alive).
    from .deposit_subgraph import DEPOSIT_GRAPH, DepositState

    initial: DepositState = {
        "phone":           phone_digits,
        "amount":          float(req.amount),
        "note":            req.note,
        "external_ref":    req.external_ref,
        "idempotency_key": req.idempotency_key,
        "page":            page,
        "submitted":       False,
        "error":           None,
    }

    try:
        final_state: DepositState = DEPOSIT_GRAPH.invoke(initial)   # type: ignore[assignment]
    except Exception as err:
        log.exception("deposit: subgraph crashed for phone=%s", phone_digits)
        # Subgraph crashed mid-flight — IWCS state is unknown. Surface the
        # ambiguity; the TS Pattern-B verify will re-read the balance and
        # either reconcile or flag drift.
        return DepositResponse(
            phone=phone_digits, amount=req.amount,
            balance_before=None, balance_after=None,
            ledger_ref=None, evidence_path=None,
            error=f"subgraph crashed mid-flight: {err} — verify IWCS state before retry",
        )

    # Map subgraph terminal state → response.
    bal_before = final_state.get("balance_before")
    bal_after  = final_state.get("balance_after")
    ledger_ref = final_state.get("ledger_ref")
    submitted  = bool(final_state.get("submitted"))
    error      = final_state.get("error")

    # If the click_adjust_account node never fired (error before it),
    # the deposit didn't happen — return cleanly.
    if not submitted:
        return DepositResponse(
            phone=phone_digits, amount=req.amount,
            balance_before=bal_before, balance_after=None,
            ledger_ref=None, evidence_path=None,
            error=error or "subgraph completed without submitting — no write performed",
        )

    # Strict-zero already enforced by the strict_zero_check subgraph node;
    # if it found drift, error is populated.
    return DepositResponse(
        phone=phone_digits,
        amount=req.amount,
        balance_before=bal_before,
        balance_after=bal_after,
        ledger_ref=ledger_ref,
        evidence_path=None,
        error=error,    # null on clean success
    )


@app.post("/voucher", response_model=VoucherResponse)
def voucher(
    req: VoucherRequest,
    authorization: Optional[str] = Header(default=None),
) -> VoucherResponse:
    """Issue a voucher (Manage Vouchers → Add new). Post-deposit;
    semantic failures stay in the response body. The customer must
    already be in IWCS context from a prior /verify or /deposit on
    this same warm session (CitrixClient.issue_voucher's invariant)."""
    _check_auth(authorization)
    AuthFailureLatch.check()
    cfg = _get_config()
    if not cfg.execute_enabled:
        return VoucherResponse(
            phone=req.phone, voucher_type=req.voucher_type, amount=req.amount,
            submitted=False, confirmation_text=None, evidence_path=None,
            error="execute disabled — WININ_EXECUTE_ENABLED is false on the sidecar",
        )

    def _do() -> object:
        client = _build_client_in_pw_thread()
        return client.issue_voucher(
            req.phone, req.voucher_type, req.amount,
            description=req.description,
            note=req.note,
            screenshot=req.screenshot,
        )

    try:
        outcome = _pw_call(_do)   # type: ignore[assignment]
    except WriteOperationDisabled as err:
        return VoucherResponse(
            phone=req.phone, voucher_type=req.voucher_type, amount=req.amount,
            submitted=False, confirmation_text=None, evidence_path=None,
            error=f"write disabled: {err}",
        )
    except ValueError as err:
        raise HTTPException(status_code=400, detail=str(err)) from err
    except CitrixLoginError as err:
        AuthFailureLatch.trip("voucher", str(err))
        raise HTTPException(status_code=503, detail=f"auth failure on /voucher; worker disabled until restart: {err}") from err
    except CitrixError as err:
        log.warning("voucher: CitrixError for phone=%s type=%s: %s",
                    req.phone, req.voucher_type, err)
        raise HTTPException(status_code=502, detail=f"citrix error: {err}") from err
    except Exception as err:
        log.exception("voucher: unexpected error for phone=%s type=%s: %s",
                      req.phone, req.voucher_type, err)
        raise HTTPException(status_code=500, detail=f"internal error: {err}") from err

    return VoucherResponse(
        phone=outcome.phone,
        voucher_type=outcome.voucher_type,
        amount=outcome.amount,
        submitted=outcome.submitted,
        confirmation_text=outcome.confirmation_text,
        evidence_path=str(outcome.evidence_path) if outcome.evidence_path else None,
        error=outcome.error,
    )


@app.post("/role-check", response_model=RoleCheckResponse)
def role_check(
    req: RoleCheckRequest,
    authorization: Optional[str] = Header(default=None),
) -> RoleCheckResponse:
    """G-4 operator-role probe. Read-only — runs even when execute is
    disabled, because the answer to 'can this bot actually deposit?'
    is independent of whether the kill switch is flipped."""
    _check_auth(authorization)
    AuthFailureLatch.check()

    def _do() -> object:
        client = _build_client_in_pw_thread()
        return client.verify_operator_role(req.test_phone)

    try:
        outcome = _pw_call(_do)   # type: ignore[assignment]
    except CitrixLoginError as err:
        AuthFailureLatch.trip("role-check", str(err))
        raise HTTPException(status_code=503, detail=f"auth failure on /role-check; worker disabled until restart: {err}") from err
    except Exception as err:
        log.exception("role-check: unexpected error: %s", err)
        raise HTTPException(status_code=500, detail=f"internal error: {err}") from err

    return RoleCheckResponse(
        ok=outcome.ok,
        adjust_balance_visible=outcome.adjust_balance_visible,
        manage_vouchers_visible=outcome.manage_vouchers_visible,
        notes=outcome.notes,
        error=outcome.error,
    )


# ─── /inspect-login — DOM discovery without submitting creds ─────────────────
#
# When a fresh deployment hits real Citrix StoreFront, the CitrixSelectors
# hardcoded for the bundled mock may not match. This endpoint loads the
# login page, reads back the form structure, and returns it WITHOUT
# touching any input fields or submit buttons. Operator-only tool used
# to discover the correct selectors so CitrixClient.CitrixSelectors can
# be updated. No password is required by this endpoint — only the
# STOREFRONT_URL + STOREFRONT_STORE_PATH config.

class InspectLoginResponse(BaseModel):
    url:           str
    page_title:    str
    screenshot:    Optional[str]   # base64-encoded PNG; truncated to keep response small
    inputs:        list[dict]      # [{id, name, type, placeholder, ...}, ...]
    buttons:       list[dict]      # [{id, text, type, ...}, ...]
    error:         Optional[str]


@app.post("/inspect-login", response_model=InspectLoginResponse)
def inspect_login(
    authorization: Optional[str] = Header(default=None),
) -> InspectLoginResponse:
    """Load the StoreFront login page and report its form structure.

    Never fills any field. Never clicks any button. Pure read of the
    DOM. Returns input field ids/names/types and button ids/texts so an
    operator can update CitrixSelectors with the real-world values.

    Uses a SEPARATE Playwright session (not the cached CitrixClient) so
    it doesn't taint the warm session state, and so it works even when
    STOREFRONT_USERNAME / STOREFRONT_PASSWORD are placeholder values.
    """
    _check_auth(authorization)
    cfg = _get_config()
    # Citrix Workspace SPA shows a "Detect Workspace app" splash that blocks
    # the login form when it can't find a locally-installed native Workspace
    # client. ?clientDetection=false skips the detection step and lands
    # directly on the login form path. This matches what an HTML5-only
    # client would see.
    target_url = f"{cfg.storefront_url}{cfg.storefront_store_path}/?clientDetection=false"

    def _do() -> dict:
        # Lazy imports keep the FastAPI startup fast.
        from playwright.sync_api import sync_playwright
        import base64
        pw = sync_playwright().start()
        try:
            browser = pw.chromium.launch(headless=cfg.citrix_headless)
            try:
                # Carlos accesses StoreFront from Safari; the Citrix Workspace
                # SPA may serve a different login UI based on User-Agent.
                # Spoof Safari to match his branch.
                context = browser.new_context(
                    ignore_https_errors=cfg.storefront_insecure,
                    user_agent=(
                        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                        "AppleWebKit/605.1.15 (KHTML, like Gecko) "
                        "Version/17.0 Safari/605.1.15"
                    ),
                )
                # Pre-set the Citrix client-detection cookies so the SPA
                # treats the client as "detection completed, use HTML5
                # fallback". Mirrors what the Workspace SPA persists after
                # the user clicks "Already installed" on the detect page.
                context.add_cookies([
                    {"name": "CtxsClientDetectionDone", "value": "true",
                     "url": cfg.storefront_url},
                    {"name": "CtxsHasUpgradeBeenShown", "value": "true",
                     "url": cfg.storefront_url},
                ])
                page = context.new_page()
                page.goto(target_url, wait_until="domcontentloaded", timeout=20_000)
                # Wait for the SPA to render the login form. Either of:
                #   (a) an input[type=password] appears (classic StoreFront form)
                #   (b) network goes idle and 5s have passed (Workspace app variant)
                try:
                    page.wait_for_selector(
                        "input[type=password], input[name*=ass i], input[id*=ass i]",
                        state="visible", timeout=12_000,
                    )
                except Exception:
                    # Fall back to networkidle if no password input materialized
                    try:
                        page.wait_for_load_state("networkidle", timeout=10_000)
                    except Exception:
                        pass
                    page.wait_for_timeout(3_000)  # extra paint cushion
                # Read DOM — no fills, no clicks.
                title = page.title()
                inputs_raw = page.evaluate("""() => Array.from(document.querySelectorAll('input')).map(e => ({
                    id: e.id || null,
                    name: e.getAttribute('name') || null,
                    type: e.getAttribute('type') || null,
                    placeholder: e.getAttribute('placeholder') || null,
                    autocomplete: e.getAttribute('autocomplete') || null,
                    classList: Array.from(e.classList).join(' '),
                    aria_label: e.getAttribute('aria-label') || null,
                }))""")
                buttons_raw = page.evaluate("""() => {
                    // Citrix Workspace SPA uses <div> + role=button + onclick rather
                    // than <button>. Catch every clickable element type so /inspect-login
                    // can show real-world StoreFront receiver pages.
                    const sel = 'button, input[type=submit], input[type=button], '
                              + 'a[href], [role=button], [onclick], '
                              + '.button, .btn, .ctxsbutton, .ctxsLink';
                    const els = Array.from(document.querySelectorAll(sel));
                    return els.slice(0, 60).map(e => ({
                        id: e.id || null,
                        text: (e.innerText || e.value || e.textContent || '').trim().slice(0, 100),
                        type: e.getAttribute('type') || e.tagName.toLowerCase(),
                        role: e.getAttribute('role') || null,
                        href: e.getAttribute('href') || null,
                        classList: Array.from(e.classList).join(' '),
                    })).filter(o => o.text || o.id || o.href);
                }""")
                # Screenshot, base64'd. Truncate to keep payload reasonable.
                shot_bytes = page.screenshot(full_page=False)
                shot_b64 = base64.b64encode(shot_bytes).decode('ascii')
                return {
                    "url": page.url, "page_title": title,
                    "inputs": inputs_raw, "buttons": buttons_raw,
                    "screenshot": shot_b64,
                }
            finally:
                browser.close()
        finally:
            pw.stop()

    try:
        out = _pw_call(_do)
        return InspectLoginResponse(
            url=out["url"], page_title=out["page_title"],
            inputs=out["inputs"], buttons=out["buttons"],
            screenshot=out["screenshot"], error=None,
        )
    except Exception as err:
        log.exception("inspect-login failed: %s", err)
        return InspectLoginResponse(
            url=target_url, page_title="", inputs=[], buttons=[],
            screenshot=None, error=f"{type(err).__name__}: {err}",
        )


# ─── /dispatcher-login — ONE-SHOT StoreFront login + Dispatcher tile reach ──
#
# Travis's hard rule: NEVER retry a failed Citrix login. This endpoint
# performs exactly ONE login attempt against the real StoreFront. Any
# failure trips AuthFailureLatch and disables the worker until the
# service is restarted — so we can never get within 3 wrong-password
# attempts of locking out the shared cdevarona AD account.
#
# This endpoint is independent of citrix_client.py's login() so it can
# (a) keep the SPA-bypass workarounds isolated and (b) leave the existing
# mock-driven tests untouched. It uses a dedicated Playwright session.
#
# Returns a screenshot regardless of outcome — operator can eyeball
# what the page looked like at the moment of success or failure.

class DispatcherLoginResponse(BaseModel):
    attempted:        bool          # always true when reached (a noop if latch already tripped)
    logged_in:        bool          # true if we landed on a non-login page after submit
    welcome_visible:  bool          # true if the StoreFront welcome / favorites grid appeared
    dispatcher_tile_visible: bool   # true if a tile titled "PR-ST-Dispatcher" was found
    final_url:        str
    page_title:       str
    error:            Optional[str] # set + latch tripped on failure
    screenshot:       Optional[str] # base64 PNG of the final state (success or failure)


@app.post("/dispatcher-login", response_model=DispatcherLoginResponse)
def dispatcher_login(
    authorization: Optional[str] = Header(default=None),
) -> DispatcherLoginResponse:
    """ONE-SHOT login to StoreFront. Trips AuthFailureLatch on any failure.
    Returns the final URL + screenshot for diagnostic review."""
    _check_auth(authorization)
    AuthFailureLatch.check()
    cfg = _get_config()
    target_url = f"{cfg.storefront_url}{cfg.storefront_store_path}/?clientDetection=false"

    def _do() -> dict:
        from playwright.sync_api import sync_playwright
        import base64
        pw = sync_playwright().start()
        try:
            browser = pw.chromium.launch(headless=cfg.citrix_headless)
            try:
                context = browser.new_context(
                    ignore_https_errors=cfg.storefront_insecure,
                    user_agent=(
                        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                        "AppleWebKit/605.1.15 (KHTML, like Gecko) "
                        "Version/17.0 Safari/605.1.15"
                    ),
                )
                # Same SPA-bypass cookies that /inspect-login proved out
                context.add_cookies([
                    {"name": "CtxsClientDetectionDone", "value": "true", "url": cfg.storefront_url},
                    {"name": "CtxsHasUpgradeBeenShown", "value": "true", "url": cfg.storefront_url},
                ])
                page = context.new_page()
                page.goto(target_url, wait_until="domcontentloaded", timeout=20_000)

                # Wait for the login form to render. Hard fail (not auth fail) if it doesn't.
                page.wait_for_selector(
                    "input#username", state="visible", timeout=15_000,
                )
                page.wait_for_selector(
                    "input#password", state="visible", timeout=5_000,
                )

                # Fill creds — single attempt, no retry. The screenshot we
                # take just before the click is the source-of-truth that we
                # tried the right credentials with the right selectors.
                page.fill("input#username", cfg.storefront_user)
                page.fill("input#password", cfg.storefront_pass)

                # Click Log On. The button is rendered as a styled <a> with
                # text "Log On" in this SPA build. Use a text-anchored
                # locator that's robust to future ID changes.
                page.locator("text=Log On").first.click()

                # Wait for either (a) the welcome/apps page, signaled by the
                # disappearance of the password field and appearance of the
                # PR-ST-Dispatcher tile, or (b) a login-failure banner.
                # Either resolves in <=15s.
                try:
                    page.wait_for_function(
                        """() => {
                            const pw = document.querySelector('input#password');
                            const formGone = !pw || !pw.offsetParent;
                            const fail = document.body.innerText.match(
                                /Incorrect|Invalid|failed|Cannot|denied|Locked/i
                            );
                            return formGone || !!fail;
                        }""",
                        timeout=15_000,
                    )
                except Exception:
                    pass  # fall through; we'll diagnose by URL + DOM below

                # Handle the "Do you want to change your password?" prompt
                # that appears N days before expiry. We auto-click "Not Now"
                # to land on the Welcome page. Credential rotation is a
                # Carlos-owned operational task, not the bot's responsibility.
                try:
                    not_now = page.locator("text=Not Now").first
                    if not_now.is_visible(timeout=3_000):
                        log.info("dispatcher-login: dismissing password-change prompt")
                        not_now.click()
                        page.wait_for_timeout(2_000)
                except Exception:
                    pass  # prompt not present, that's fine

                # Wait for the apps grid to render (PR-ST-* tiles).
                try:
                    page.wait_for_selector(
                        "text=PR-ST-Dispatcher", state="visible", timeout=15_000,
                    )
                except Exception:
                    pass  # diagnose below

                final_url = page.url
                title = page.title()
                body_text = page.evaluate("() => document.body.innerText || ''")
                fail_match = None
                for marker in ("Incorrect", "Invalid", "failed", "Cannot", "denied", "Locked", "expired", "Try again"):
                    if marker.lower() in body_text.lower():
                        fail_match = marker
                        break

                # "Welcome" page heuristic: title contains StoreFront/Workspace
                # AND the Detect splash is gone (no "Welcome to Citrix Workspace app" text)
                welcome_visible = bool(
                    page.locator("text=Welcome Carlos").count() > 0
                    or page.locator(".myapps-container, .appsContainer, .citrix-grid").count() > 0
                    or "Welcome" in body_text and "Workspace app" not in body_text
                )
                dispatcher_tile_visible = page.locator("text=PR-ST-Dispatcher").count() > 0
                login_form_present = page.locator("input#password").count() > 0 and \
                    page.locator("input#password").first.is_visible()

                shot_bytes = page.screenshot(full_page=False)
                shot_b64 = base64.b64encode(shot_bytes).decode("ascii")

                if fail_match or login_form_present:
                    return {
                        "logged_in": False,
                        "welcome_visible": False,
                        "dispatcher_tile_visible": False,
                        "final_url": final_url,
                        "page_title": title,
                        "error": (
                            f"auth failure marker on page: {fail_match!r}" if fail_match
                            else "login form still visible after submit — credentials likely wrong or selector mismatch"
                        ),
                        "screenshot": shot_b64,
                    }

                return {
                    "logged_in": True,
                    "welcome_visible": welcome_visible,
                    "dispatcher_tile_visible": dispatcher_tile_visible,
                    "final_url": final_url,
                    "page_title": title,
                    "error": None,
                    "screenshot": shot_b64,
                }
            finally:
                browser.close()
        finally:
            pw.stop()

    try:
        out = _pw_call(_do)
    except Exception as err:
        # Network/Playwright failure during login → trip the latch defensively.
        # We can't tell from a low-level error whether the password was sent
        # to the server (and counts toward lockout) — fail closed.
        AuthFailureLatch.trip("dispatcher-login", f"unhandled {type(err).__name__}: {err}")
        log.exception("dispatcher-login: unhandled exception")
        raise HTTPException(
            status_code=503,
            detail=f"unhandled error during login — latch tripped: {err}",
        ) from err

    if out["error"]:
        AuthFailureLatch.trip("dispatcher-login", out["error"])

    return DispatcherLoginResponse(
        attempted=True,
        logged_in=out["logged_in"],
        welcome_visible=out["welcome_visible"],
        dispatcher_tile_visible=out["dispatcher_tile_visible"],
        final_url=out["final_url"],
        page_title=out["page_title"],
        error=out["error"],
        screenshot=out["screenshot"],
    )


# ─── /iwcs-tile-probe — discover tile-launch behavior ──────────────────────
#
# After /dispatcher-login lands on the Welcome page, click PR-ST-IWCS and
# record what the SPA does. Three plausible outcomes:
#
#   (A) HTML5 in-browser launch — a new Citrix HTML5 Receiver page renders
#       in the same browser context, eventually showing the published
#       Chrome's display. Playwright can drive this entirely.
#       Signal: new page (popup or tab) opens; URL contains
#       `/clients/HTML5Client/` or `vpnoverhtml5` or `Receiver/Resources`.
#
#   (B) .ica download — StoreFront issues a Content-Type:
#       application/x-ica file for native Citrix Workspace to consume.
#       Headless Chromium has no Workspace client; the download would
#       sit there unused.
#       Signal: download event fires; file extension `.ica`.
#
#   (C) Modal / pop-up asking the user to install Workspace, or showing
#       "client detected" UI before launching.
#       Signal: no navigation, no download — but DOM mutates.
#
# This endpoint performs ONE StoreFront auth attempt (cdevarona/Tori.5995,
# already proven), then clicks the tile and reports the outcome. It does
# NOT type any IWCS credentials, so c.devarona has zero lockout risk.

class IwcsTileProbeResponse(BaseModel):
    storefront_login_ok:  bool
    tile_click_attempted: bool
    pages_after_click:    list[dict]    # one entry per open page: {url, title, viewport}
    downloads:            list[dict]    # one entry per download: {suggested_filename, content_type, url}
    dom_mutated:          bool          # body innerText changed length by >100 chars after click
    final_url_primary:    str
    final_title_primary:  str
    screenshot:           Optional[str] # base64 PNG of the primary page after click
    screenshot_secondary: Optional[str] # base64 PNG of any new tab/window
    error:                Optional[str]
    # New in v3: every HTTP request fired during the post-click window.
    # If HTML5 receiver is enabled, we expect to see fetches to
    # /Citrix/PR-STWeb/Resources/SDK/clients/, /HTML5Client/, or
    # *.ica with content-type text/html. If only native, we expect
    # an application/x-ica download (which we'd also capture in
    # `downloads`).
    network_log:          list[dict]    # [{method, url, status, content_type, ms_after_click}, ...]
    open_link_html:       Optional[str] # outerHTML of the Open element we clicked (for diagnosis)


@app.post("/iwcs-tile-probe", response_model=IwcsTileProbeResponse)
def iwcs_tile_probe(
    authorization: Optional[str] = Header(default=None),
) -> IwcsTileProbeResponse:
    """Login to StoreFront, click PR-ST-IWCS, report what happened.
    Read-only with respect to IWCS — never types c.devarona credentials.
    Spends one StoreFront auth attempt (already proven safe)."""
    _check_auth(authorization)
    AuthFailureLatch.check()
    cfg = _get_config()
    target_url = f"{cfg.storefront_url}{cfg.storefront_store_path}/?clientDetection=false"

    def _do() -> dict:
        from playwright.sync_api import sync_playwright
        import base64
        pw = sync_playwright().start()
        try:
            browser = pw.chromium.launch(headless=cfg.citrix_headless)
            try:
                context = browser.new_context(
                    ignore_https_errors=cfg.storefront_insecure,
                    user_agent=(
                        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                        "AppleWebKit/605.1.15 (KHTML, like Gecko) "
                        "Version/17.0 Safari/605.1.15"
                    ),
                    accept_downloads=True,
                )
                context.add_cookies([
                    {"name": "CtxsClientDetectionDone", "value": "true", "url": cfg.storefront_url},
                    {"name": "CtxsHasUpgradeBeenShown", "value": "true", "url": cfg.storefront_url},
                ])
                downloads: list[dict] = []
                def _on_download(d):
                    try:
                        downloads.append({
                            "suggested_filename": d.suggested_filename,
                            "url": d.url,
                            "content_type": "",  # not exposed by Playwright; inferred from filename
                        })
                    except Exception:
                        pass
                context.on("download", _on_download)

                page = context.new_page()
                page.goto(target_url, wait_until="domcontentloaded", timeout=20_000)

                # ── StoreFront login (same one-shot as /dispatcher-login) ──
                page.wait_for_selector("input#username", state="visible", timeout=15_000)
                page.wait_for_selector("input#password", state="visible", timeout=5_000)
                page.fill("input#username", cfg.storefront_user)
                page.fill("input#password", cfg.storefront_pass)
                page.locator("text=Log On").first.click()

                # Dismiss password-expiry prompt if present
                try:
                    page.wait_for_function(
                        "() => !document.querySelector('input#password') || !document.querySelector('input#password').offsetParent",
                        timeout=15_000,
                    )
                except Exception:
                    pass
                try:
                    not_now = page.locator("text=Not Now").first
                    if not_now.is_visible(timeout=3_000):
                        not_now.click()
                        page.wait_for_timeout(2_000)
                except Exception:
                    pass

                # Wait for the Dispatcher / IWCS tile to render
                try:
                    page.wait_for_selector("text=PR-ST-IWCS", state="visible", timeout=15_000)
                except Exception:
                    return {
                        "storefront_login_ok": False,
                        "tile_click_attempted": False,
                        "pages_after_click": [],
                        "downloads": downloads,
                        "dom_mutated": False,
                        "final_url_primary": page.url,
                        "final_title_primary": page.title(),
                        "screenshot": base64.b64encode(page.screenshot(full_page=False)).decode("ascii"),
                        "screenshot_secondary": None,
                        "error": "PR-ST-IWCS tile did not appear after StoreFront login",
                        "network_log": [],
                        "open_link_html": None,
                    }

                # Snapshot DOM length before click for the (C)-no-nav-no-download case
                body_before = page.evaluate("() => (document.body.innerText || '').length")

                # ── First click: the tile label TOGGLES a details panel exposing
                #    the Open / Remove-from-favorites actions. Then click Open
                #    to actually launch. (Discovered via /iwcs-tile-probe v1.)
                page.locator("text=PR-ST-IWCS").first.click()
                try:
                    page.wait_for_selector("text=Open", state="visible", timeout=5_000)
                except Exception:
                    pass

                # Capture the Open link's outerHTML for diagnosis BEFORE clicking.
                # If it's an <a href="receiver://...">, headless Chromium silently
                # drops the request; if it's an <a href="/Citrix/.../launch.ica">,
                # we'd see a download event.
                try:
                    open_link_html = page.locator("text=Open").first.evaluate(
                        "el => el.outerHTML.slice(0, 1500)"
                    )
                except Exception:
                    open_link_html = None

                # ── Wire request/response listeners on BOTH the main context and any
                # new pages, so we capture the launch URL regardless of where it
                # opens. Time-stamp relative to the click for easy reading.
                import time as _time
                network_log: list[dict] = []
                t0 = _time.time()
                def _on_request(req):
                    try:
                        network_log.append({
                            "method":   req.method,
                            "url":      req.url[:300],
                            "status":   None,
                            "content_type": None,
                            "ms_after_click": int((_time.time() - t0) * 1000),
                        })
                    except Exception:
                        pass
                def _on_response(resp):
                    try:
                        # Patch the most-recent matching request with the response info
                        for entry in reversed(network_log):
                            if entry["url"] == resp.url[:300] and entry["status"] is None:
                                entry["status"] = resp.status
                                entry["content_type"] = (resp.headers or {}).get("content-type", "")[:120]
                                break
                    except Exception:
                        pass
                context.on("request", _on_request)
                context.on("response", _on_response)
                # also catch the case where Open opens a new page
                def _on_page(p):
                    p.on("request", _on_request)
                    p.on("response", _on_response)
                context.on("page", _on_page)

                pages_before = set(id(p) for p in context.pages)
                t0 = _time.time()  # reset so ms_after_click is relative to actual click
                try:
                    with context.expect_page(timeout=12_000) as page_info:
                        page.locator("text=Open").first.click()
                    new_page = page_info.value
                except Exception:
                    new_page = None

                # Let the platform settle. HTML5 launches need extra time —
                # the Receiver client downloads, then negotiates the ICA channel.
                page.wait_for_timeout(8_000)

                # Collect info on every page in the context
                pages_info = []
                for p in context.pages:
                    try:
                        pages_info.append({
                            "url": p.url,
                            "title": p.title(),
                            "is_new": id(p) not in pages_before,
                        })
                    except Exception:
                        pass

                body_after = page.evaluate("() => (document.body.innerText || '').length")
                dom_mutated = abs(body_after - body_before) > 100

                shot_primary = base64.b64encode(page.screenshot(full_page=False)).decode("ascii")
                shot_secondary = None
                if new_page is not None and new_page is not page:
                    try:
                        new_page.wait_for_load_state("domcontentloaded", timeout=5_000)
                    except Exception:
                        pass
                    try:
                        shot_secondary = base64.b64encode(new_page.screenshot(full_page=False)).decode("ascii")
                    except Exception:
                        pass

                # Filter network_log to interesting entries only — drop static
                # asset noise (.png, .css, .woff, .svg, font, image) to keep
                # the response readable.
                def _is_interesting(e):
                    u = e["url"].lower()
                    if any(u.endswith(ext) for ext in (".png", ".jpg", ".jpeg", ".gif", ".svg", ".woff", ".woff2", ".ttf", ".css")):
                        return False
                    return True
                filtered_log = [e for e in network_log if _is_interesting(e)][:80]

                return {
                    "storefront_login_ok": True,
                    "tile_click_attempted": True,
                    "pages_after_click": pages_info,
                    "downloads": downloads,
                    "dom_mutated": dom_mutated,
                    "final_url_primary": page.url,
                    "final_title_primary": page.title(),
                    "screenshot": shot_primary,
                    "screenshot_secondary": shot_secondary,
                    "error": None,
                    "network_log": filtered_log,
                    "open_link_html": open_link_html,
                }
            finally:
                browser.close()
        finally:
            pw.stop()

    try:
        out = _pw_call(_do)
    except Exception as err:
        # NB: we do NOT trip the latch here. This endpoint only types StoreFront
        # creds, not IWCS creds; the latch is intended to defend the shared AD
        # account against retry-based lockout. A probe-time exception could be
        # network/Playwright related rather than auth-related.
        log.exception("iwcs-tile-probe: unhandled exception")
        raise HTTPException(status_code=500, detail=f"probe error: {err}") from err

    return IwcsTileProbeResponse(**out)


# ─── /ica-launch-test — full Citrix Workspace handoff under Xvfb ────────────
#
# StoreFront serves an application/x-ica file when the Open action fires.
# Headless Chromium can't consume that natively. The Linux Citrix Workspace
# App (installed at /opt/Citrix/ICAClient/) IS the consumer — it speaks the
# ICA protocol to the Citrix server's port 1494/2598 and renders the
# published Chrome into an X display. We run Xvfb on :99 for that display
# so the whole thing is headless on the VM.
#
# Flow:
#   1. StoreFront login (proven by /dispatcher-login)
#   2. Intercept the /Resources/LaunchIca/*.ica response body, save it
#      to /tmp/winin-worker/launch.ica
#   3. Spawn `DISPLAY=:99 wfica /tmp/.../launch.ica` as a subprocess
#   4. Poll Xvfb screenshots until a Chrome window appears (or timeout)
#   5. Return the final Xvfb screenshot + wfica stderr/stdout snippets
#
# IWCS credentials (c.devarona/Natasha5995!) are NOT typed here — that's
# the next endpoint's job. This endpoint just proves the .ica handoff.

class IcaLaunchTestResponse(BaseModel):
    ica_captured:       bool
    ica_size_bytes:     int
    wfica_spawned:      bool
    wfica_pid:          Optional[int]
    xvfb_window_count:  int            # how many X windows wfica + children produced
    xvfb_screenshot:    Optional[str]  # base64 PNG of :99 after wait
    wfica_stderr_tail:  Optional[str]  # last few lines of wfica stderr (diagnostic)
    error:              Optional[str]


@app.post("/ica-launch-test", response_model=IcaLaunchTestResponse)
def ica_launch_test(
    authorization: Optional[str] = Header(default=None),
) -> IcaLaunchTestResponse:
    """End-to-end test: StoreFront login → capture .ica → spawn wfica
    on Xvfb :99 → screenshot the rendered Citrix session.

    Does NOT type IWCS credentials. That's a separate endpoint. This is
    purely the architecture proof: does the Linux Workspace App actually
    consume Winin's .ica and render the published Chrome on our display?"""
    _check_auth(authorization)
    AuthFailureLatch.check()
    cfg = _get_config()
    target_url = f"{cfg.storefront_url}{cfg.storefront_store_path}/?clientDetection=false"

    # Stage area for the .ica + wfica logs
    import os as _os
    import subprocess
    import base64
    stage_dir = "/var/lib/winin-worker/ica"
    _os.makedirs(stage_dir, exist_ok=True)
    ica_path     = f"{stage_dir}/launch.ica"
    wfica_stderr = f"{stage_dir}/wfica.stderr"
    wfica_stdout = f"{stage_dir}/wfica.stdout"

    # Kill any previous wfica so we start clean. Each /ica-launch-test
    # call should produce a fresh window for inspection.
    subprocess.run(["pkill", "-f", "wfica"], check=False, capture_output=True)
    # Also wipe AuthManagerDaemon / ServiceRecord state that wfica may
    # have stale-cached from a prior test.
    subprocess.run(["pkill", "-f", "AuthManagerDaemon"], check=False, capture_output=True)

    def _do() -> dict:
        from playwright.sync_api import sync_playwright
        pw = sync_playwright().start()
        try:
            browser = pw.chromium.launch(headless=cfg.citrix_headless)
            try:
                context = browser.new_context(
                    ignore_https_errors=cfg.storefront_insecure,
                    user_agent=(
                        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                        "AppleWebKit/605.1.15 (KHTML, like Gecko) "
                        "Version/17.0 Safari/605.1.15"
                    ),
                    accept_downloads=True,
                )
                context.add_cookies([
                    {"name": "CtxsClientDetectionDone", "value": "true", "url": cfg.storefront_url},
                    {"name": "CtxsHasUpgradeBeenShown", "value": "true", "url": cfg.storefront_url},
                ])

                page = context.new_page()
                page.goto(target_url, wait_until="domcontentloaded", timeout=20_000)

                # ── StoreFront login (one-shot) ──
                page.wait_for_selector("input#username", state="visible", timeout=15_000)
                page.fill("input#username", cfg.storefront_user)
                page.fill("input#password", cfg.storefront_pass)
                page.locator("text=Log On").first.click()

                try:
                    page.wait_for_function(
                        "() => !document.querySelector('input#password') || !document.querySelector('input#password').offsetParent",
                        timeout=15_000,
                    )
                except Exception:
                    pass
                try:
                    not_now = page.locator("text=Not Now").first
                    if not_now.is_visible(timeout=3_000):
                        not_now.click()
                        page.wait_for_timeout(2_000)
                except Exception:
                    pass

                # ── Click PR-ST-IWCS → expand the panel ──
                page.wait_for_selector("text=PR-ST-IWCS", state="visible", timeout=15_000)
                page.locator("text=PR-ST-IWCS").first.click()
                page.wait_for_selector("text=Open", state="visible", timeout=5_000)

                # ── The .ica response has Content-Type application/x-ica, which
                # Chromium treats as a *download* — the body is streamed to the
                # download manager rather than being retained on the network
                # response, so resp.body() fails with "No resource with given
                # identifier found". Use the download event instead.
                ica_path_tmp = "/var/lib/winin-worker/ica/launch.ica"
                _os.makedirs(_os.path.dirname(ica_path_tmp), exist_ok=True)
                ica_url: Optional[str] = None
                ica_size: int = 0
                try:
                    with page.expect_download(timeout=20_000) as dl_info:
                        page.locator("text=Open").first.click()
                    dl = dl_info.value
                    ica_url = dl.url
                    # save_as moves the temp file to the requested path. This
                    # blocks until the download is complete.
                    dl.save_as(ica_path_tmp)
                    ica_size = _os.path.getsize(ica_path_tmp)
                    log.info("ica-launch-test: download saved %s (%d bytes) from %s",
                             ica_path_tmp, ica_size, ica_url[:120])
                except Exception as err:
                    log.warning("ica-launch-test: expect_download failed: %s", err)

                return {
                    "ica_path": ica_path_tmp if ica_size > 0 else None,
                    "ica_url":  ica_url,
                    "ica_size": ica_size,
                }
            finally:
                browser.close()
        finally:
            pw.stop()

    try:
        out = _pw_call(_do)
    except Exception as err:
        log.exception("ica-launch-test: capture phase failed")
        raise HTTPException(status_code=500, detail=f"capture failure: {err}") from err

    ica_path_dl = out.get("ica_path")
    ica_size    = int(out.get("ica_size") or 0)
    if not ica_path_dl or ica_size == 0:
        return IcaLaunchTestResponse(
            ica_captured=False, ica_size_bytes=0,
            wfica_spawned=False, wfica_pid=None,
            xvfb_window_count=0, xvfb_screenshot=None,
            wfica_stderr_tail=None,
            error="StoreFront fired the .ica response but Playwright captured no download (check expect_download timeout / accept_downloads)",
        )
    # If the download landed at a different path than ica_path, copy it over.
    if ica_path_dl != ica_path:
        try:
            import shutil
            shutil.copyfile(ica_path_dl, ica_path)
        except Exception as err:
            log.warning("ica-launch-test: copy %s -> %s failed: %s", ica_path_dl, ica_path, err)

    # ── Spawn wfica under DISPLAY=:99 (detached so it survives the request) ──
    # systemd's ProtectHome=true hides /home/winin from us, so we redirect
    # wfica's HOME to /var/lib/winin-worker (which is in ReadWritePaths).
    # Otherwise wfica fails trying to create ~/.ICAClient and ~/.cache.
    env = _os.environ.copy()
    env["DISPLAY"] = ":99"
    env["ICAROOT"] = "/opt/Citrix/ICAClient"
    env["HOME"]    = "/var/lib/winin-worker"
    _os.makedirs("/var/lib/winin-worker/.ICAClient", exist_ok=True)
    _os.makedirs("/var/lib/winin-worker/.cache", exist_ok=True)
    try:
        proc = subprocess.Popen(
            ["/opt/Citrix/ICAClient/wfica", ica_path],
            env=env,
            stdout=open(wfica_stdout, "wb"),
            stderr=open(wfica_stderr, "wb"),
            start_new_session=True,
        )
        wfica_pid = proc.pid
    except Exception as err:
        return IcaLaunchTestResponse(
            ica_captured=True, ica_size_bytes=ica_size,
            wfica_spawned=False, wfica_pid=None,
            xvfb_window_count=0, xvfb_screenshot=None,
            wfica_stderr_tail=None,
            error=f"wfica spawn failed: {err}",
        )

    # ── Poll for Chrome window appearance, up to 45s ──
    import time as _time
    deadline = _time.time() + 45
    window_count = 0
    while _time.time() < deadline:
        try:
            # xwininfo -tree -root | grep "0x" lists every window. After
            # wfica connects and the published Chrome opens, we expect
            # several non-Xvfb-root windows to appear.
            r = subprocess.run(
                ["xwininfo", "-display", ":99", "-tree", "-root"],
                capture_output=True, text=True, timeout=5,
            )
            window_count = r.stdout.count(": (\"")  # each named window has `: ("name" "class")`
            if window_count >= 1:
                break
        except Exception:
            pass
        _time.sleep(2)

    # Take the Xvfb screenshot
    shot_path = f"{stage_dir}/xvfb.png"
    try:
        subprocess.run(
            ["import", "-display", ":99", "-window", "root", shot_path],
            check=True, timeout=10,
        )
        with open(shot_path, "rb") as f:
            shot_b64 = base64.b64encode(f.read()).decode("ascii")
    except Exception as err:
        shot_b64 = None
        log.warning("ica-launch-test: screenshot failed: %s", err)

    # Tail of wfica stderr (most likely place to see ICA protocol errors)
    stderr_tail = None
    try:
        with open(wfica_stderr, "rb") as f:
            data = f.read()[-2000:]
            stderr_tail = data.decode("utf-8", errors="replace")
    except Exception:
        pass

    return IcaLaunchTestResponse(
        ica_captured=True,
        ica_size_bytes=ica_size,
        wfica_spawned=True,
        wfica_pid=wfica_pid,
        xvfb_window_count=window_count,
        xvfb_screenshot=shot_b64,
        wfica_stderr_tail=stderr_tail,
        error=None,
    )


# ─── /iwcs-full-login — end-to-end Citrix + IWCS login via vision agent ────
#
# Chains everything proven by the earlier endpoints into one operation:
#   1. StoreFront login          (cdevarona / Tori.5995)        — 1 SF auth
#   2. PR-ST-IWCS tile → Open    (.ica download)
#   3. Spawn wfica on Xvfb :99
#   4. Auto-dismiss EULA dialog  (Return key on Citrix Workspace window)
#   5. Wait for IWCS login page  ("Integrated Wallet :: Login - Google Chrome")
#   6. Vision agent drives IWCS  (c.devarona / Natasha5995!)    — 1 IWCS auth
#   7. Verify Customer search page appears
#
# AuthFailureLatch protects BOTH the SF and IWCS auth attempts. Any
# failure trips it and disables the worker until winin-worker.service is
# restarted. NEVER retry — c.devarona is a shared AD account; three
# wrong attempts lock Carlos + ops out.
#
# The IWCS password is passed to the Anthropic API in the agent's goal
# text. This is the inherent cost of vision-driven typing: the model
# needs to know what to type. Mitigations:
#   - The API conversation is TLS-encrypted to api.anthropic.com.
#   - Anthropic does not train on API traffic by default.
#   - AuthFailureLatch ensures the password is sent at most once per
#     service restart.

class IwcsFullLoginResponse(BaseModel):
    storefront_login_ok: bool
    ica_captured:        bool
    wfica_spawned:       bool
    iwcs_login_visible:  bool       # was the IWCS login form ever seen on Xvfb?
    iwcs_logged_in:      bool       # did the vision agent reach Customer search?
    iwcs_error:          Optional[str]
    vision_steps:        int
    vision_input_tokens:  int
    vision_output_tokens: int
    final_screenshot:    Optional[str]    # base64 PNG of Xvfb after the agent finished
    xvfb_window_titles:  list[str]
    wfica_stderr_tail:   Optional[str]
    error:               Optional[str]


_IWCS_LOGIN_RESULT_SCHEMA: dict = {
    "type": "object",
    "required": ["logged_in"],
    "properties": {
        "logged_in":   {"type": "boolean"},
        "page":        {"type": "string"},
        "error":       {"type": ["string", "null"]},
        "observations":{"type": ["string", "null"]},
    },
    "additionalProperties": False,
}


def _iwcs_login_goal(username: str, password: str) -> str:
    """Build the vision agent goal text. The IWCS form has Username,
    Password, and Login button laid out vertically; the agent reads the
    screenshot to find each one."""
    return (
        "GOAL: Log into the IGT Integrated Wallet shown on screen.\n"
        "\n"
        "The screen shows a Google Chrome window titled "
        '"Integrated Wallet :: Login". Inside that window is a login form '
        "with three controls laid out vertically:\n"
        "  1. A 'Username:' text input field\n"
        "  2. A 'Password:' text input field\n"
        "  3. A 'Login' button below the password field\n"
        "\n"
        "Steps:\n"
        f"  1. Click on the Username field. Type exactly: {username}\n"
        f"  2. Click on the Password field. Type exactly: {password}\n"
        "  3. Click the Login button.\n"
        "  4. Wait ~3 seconds for the page to load.\n"
        "  5. The Login page should be replaced by a 'Customer search' "
        "page with top-nav items like Search | Profile | Wallet | Products "
        "| Logs and a 'Logged in: c.devarona' indicator in the top-right.\n"
        "\n"
        "Stop conditions — call done() exactly once with:\n"
        '  - SUCCESS: {"logged_in": true, "page": "customer_search", "error": null}\n'
        '  - FAILURE: {"logged_in": false, "error": "<what the page shows>"}\n'
        "\n"
        "IMPORTANT — never retry the password. If the Login button click\n"
        "produces ANY error banner (Invalid username, Account locked, etc),\n"
        "call done() immediately with logged_in=false and the error text.\n"
        "Do NOT clear the field and try again — the account will lock out.\n"
        "\n"
        "Click coordinates: use viewport pixels matching the screenshot.\n"
        "If you cannot locate a field, wait_ms(1500) and screenshot again — "
        "Citrix sessions sometimes render in stages."
    )


@app.post("/iwcs-full-login", response_model=IwcsFullLoginResponse)
def iwcs_full_login(
    authorization: Optional[str] = Header(default=None),
) -> IwcsFullLoginResponse:
    """ONE-SHOT end-to-end: StoreFront → wfica on Xvfb → IWCS login via vision."""
    _check_auth(authorization)
    AuthFailureLatch.check()
    cfg = _get_config()

    # IWCS credentials live in env (parallel to STOREFRONT_* but distinct).
    iwcs_user = os.environ.get("IWCS_USERNAME") or ""
    iwcs_pass = os.environ.get("IWCS_PASSWORD") or ""
    if not iwcs_user or not iwcs_pass:
        raise HTTPException(
            status_code=503,
            detail="IWCS_USERNAME / IWCS_PASSWORD env not set; cannot drive IWCS login",
        )

    target_url = f"{cfg.storefront_url}{cfg.storefront_store_path}/?clientDetection=false"

    import os as _os
    import subprocess
    import base64
    stage_dir = "/var/lib/winin-worker/ica"
    _os.makedirs(stage_dir, exist_ok=True)
    ica_path     = f"{stage_dir}/launch.ica"
    wfica_stderr = f"{stage_dir}/wfica.stderr"
    wfica_stdout = f"{stage_dir}/wfica.stdout"

    # Fresh start: kill any old wfica + ancillaries
    subprocess.run(["pkill", "-f", "wfica"], check=False, capture_output=True)
    subprocess.run(["pkill", "-f", "AuthManagerDaemon"], check=False, capture_output=True)

    # ── Phase 1: Playwright StoreFront login + .ica capture ──
    #
    # 2026-05-14: this phase used to run inline in `_do` and be dispatched
    # through `_pw_call` to the shared `_pw_thread`. That tripped the
    # AuthFailureLatch on every call with "Playwright Sync API inside the
    # asyncio loop" because the FIRST sync_playwright in `_pw_thread`
    # (CitrixClient.open during /verify warm-up) leaves residual asyncio
    # loop + greenlet state that the SECOND sync_playwright (here) sees
    # as a "running loop." See workers/winin-citrix/src/winin_worker/
    # storefront_login.py for the full explanation.
    #
    # Fix: subprocess isolation. The StoreFront login runs in a fresh
    # Python process via storefront_login.py — guaranteed-clean asyncio
    # state every time. ~500ms-1s startup penalty per call, paid once
    # per IWCS session re-establishment (every 20+ min in steady state).
    import json as _json
    _venv_python = sys.executable   # the winin-worker venv's interpreter
    _runner_script = _os.path.join(_os.path.dirname(__file__), "storefront_login.py")
    _sf_env = _os.environ.copy()
    _sf_env["STOREFRONT_TARGET_URL"] = target_url
    _sf_env["STOREFRONT_USER"]       = cfg.storefront_user
    _sf_env["STOREFRONT_PASS"]       = cfg.storefront_pass
    _sf_env["STOREFRONT_URL"]        = cfg.storefront_url
    _sf_env["STOREFRONT_INSECURE"]   = "true" if cfg.storefront_insecure else "false"
    _sf_env["CITRIX_HEADLESS"]       = "true" if cfg.citrix_headless else "false"
    _sf_env["ICA_OUTPUT_PATH"]       = ica_path
    try:
        proc = subprocess.run(
            [_venv_python, _runner_script],
            env=_sf_env,
            capture_output=True,
            timeout=90,
            text=True,
        )
        if proc.stderr:
            # Forward subprocess stderr lines to our log so they show up in
            # the journal alongside our own log lines.
            for line in proc.stderr.splitlines():
                log.info("storefront_login: %s", line)
        try:
            sf_out = _json.loads(proc.stdout)
        except Exception as parse_err:
            raise RuntimeError(
                f"storefront_login subprocess returned non-JSON stdout "
                f"(rc={proc.returncode}): {proc.stdout[:400]!r}; stderr: {proc.stderr[:200]!r}"
            ) from parse_err
        if not sf_out.get("ok"):
            raise RuntimeError(sf_out.get("error") or f"storefront_login failed (rc={proc.returncode})")
        log.info("iwcs-full-login: .ica saved %d bytes", int(sf_out.get("ica_size") or 0))
    except subprocess.TimeoutExpired as err:
        log.exception("iwcs-full-login: StoreFront subprocess timed out")
        AuthFailureLatch.trip("iwcs-full-login", f"StoreFront phase: subprocess timeout after 90s")
        raise HTTPException(status_code=503, detail="StoreFront login subprocess timeout") from err
    except Exception as err:
        log.exception("iwcs-full-login: StoreFront phase failed")
        AuthFailureLatch.trip("iwcs-full-login", f"StoreFront phase: {type(err).__name__}: {err}")
        raise HTTPException(status_code=503, detail=f"StoreFront login failed: {err}") from err

    ica_size = int(sf_out.get("ica_size") or 0)
    if ica_size == 0:
        return IwcsFullLoginResponse(
            storefront_login_ok=True, ica_captured=False, wfica_spawned=False,
            iwcs_login_visible=False, iwcs_logged_in=False, iwcs_error=None,
            vision_steps=0, vision_input_tokens=0, vision_output_tokens=0,
            final_screenshot=None, xvfb_window_titles=[],
            wfica_stderr_tail=None,
            error="StoreFront login succeeded but .ica download did not fire",
        )

    # ── Phase 2: spawn wfica under Xvfb :99 ──
    env = _os.environ.copy()
    env["DISPLAY"] = ":99"
    env["ICAROOT"] = "/opt/Citrix/ICAClient"
    env["HOME"]    = "/var/lib/winin-worker"
    _os.makedirs("/var/lib/winin-worker/.ICAClient", exist_ok=True)
    _os.makedirs("/var/lib/winin-worker/.cache", exist_ok=True)
    try:
        subprocess.Popen(
            ["/opt/Citrix/ICAClient/wfica", ica_path],
            env=env,
            stdout=open(wfica_stdout, "wb"),
            stderr=open(wfica_stderr, "wb"),
            start_new_session=True,
        )
    except Exception as err:
        log.exception("iwcs-full-login: wfica spawn failed")
        raise HTTPException(status_code=500, detail=f"wfica spawn failed: {err}") from err

    # ── Phase 3: dismiss EULA if present, wait for IWCS Chrome window ──
    # Two valid terminal states:
    #   (a) "Integrated Wallet :: Login - Google Chrome"
    #        → fresh login required; hand off to VisionAgent
    #   (b) "Integrated Wallet :: Customer search - Google Chrome" (or any
    #        non-login IWCS page)
    #        → previous session cookies still valid on the server side;
    #          IWCS auto-logged us in; SKIP vision-driven login
    page = XvfbPage(display=":99", viewport=(1920, 1080))

    iwcs_login_visible = False     # found the Login form specifically
    iwcs_already_in    = False     # landed on a non-Login IWCS page directly
    deadline = time.time() + 60
    while time.time() < deadline:
        titles = page.list_windows()
        # Dismiss EULA / any standalone Citrix Workspace dialog (Return on
        # the default-focused Accept button)
        eula_present = any("EULA" in t for t in titles) or any(
            t == "Citrix Workspace" for t in titles
        )
        if eula_present and not any("Integrated Wallet" in t for t in titles):
            try:
                page.keyboard.press("Return")
            except Exception:
                pass

        iwcs_titles = [t for t in titles if "Integrated Wallet" in t]
        if any("Login" in t for t in iwcs_titles):
            iwcs_login_visible = True
            break
        if iwcs_titles:  # any IWCS page that isn't Login → already in
            iwcs_already_in = True
            break
        time.sleep(2)

    final_titles = page.list_windows()
    final_shot = base64.b64encode(page.screenshot()).decode("ascii")

    # Read wfica stderr tail for diagnostics
    stderr_tail = None
    try:
        with open(wfica_stderr, "rb") as f:
            stderr_tail = f.read()[-2000:].decode("utf-8", errors="replace")
    except Exception:
        pass

    if not iwcs_login_visible and not iwcs_already_in:
        # Real timeout — neither the login form nor a logged-in IWCS page
        # ever appeared. This is the only path that trips the latch.
        AuthFailureLatch.trip(
            "iwcs-full-login",
            f"No IWCS page appeared on Xvfb within 60s. Windows: {final_titles}",
        )
        return IwcsFullLoginResponse(
            storefront_login_ok=True, ica_captured=True, wfica_spawned=True,
            iwcs_login_visible=False, iwcs_logged_in=False, iwcs_error=None,
            vision_steps=0, vision_input_tokens=0, vision_output_tokens=0,
            final_screenshot=final_shot, xvfb_window_titles=final_titles,
            wfica_stderr_tail=stderr_tail,
            error="No IWCS page appeared in 60s; latch tripped",
        )

    if iwcs_already_in:
        # Server side accepted our session cookies without a fresh login —
        # we landed directly on a logged-in IWCS page (Customer search,
        # Wallet, etc.). Skip the vision-driven login phase entirely; no
        # IWCS auth attempt was spent, so the c.devarona lockout counter
        # is undisturbed.
        log.info("iwcs-full-login: server reused session, no login form shown")
        return IwcsFullLoginResponse(
            storefront_login_ok=True, ica_captured=True, wfica_spawned=True,
            iwcs_login_visible=False, iwcs_logged_in=True, iwcs_error=None,
            vision_steps=0, vision_input_tokens=0, vision_output_tokens=0,
            final_screenshot=final_shot, xvfb_window_titles=final_titles,
            wfica_stderr_tail=stderr_tail,
            error=None,
        )

    # Settle a moment so the form is fully painted before the agent sees it.
    page.wait_for_timeout(2_000)

    # ── Phase 4: vision agent drives the IWCS login ──
    # Travis 2026-05-19: env-configurable; default raised from 20 to 60.
    try:
        agent = VisionAgent(
            model="claude-opus-4-7",
            effort="high",
            max_steps=int(os.environ.get("WININ_LOGIN_MAX_STEPS", "60")),
        )
        result = agent.run(
            page=page,
            goal=_iwcs_login_goal(iwcs_user, iwcs_pass),
            result_schema=_IWCS_LOGIN_RESULT_SCHEMA,
            initial_screenshot=True,
        )
    except VisionAgentError as err:
        AuthFailureLatch.trip("iwcs-full-login", f"VisionAgent: {err}")
        log.exception("iwcs-full-login: vision agent failed")
        post_shot = base64.b64encode(page.screenshot()).decode("ascii")
        return IwcsFullLoginResponse(
            storefront_login_ok=True, ica_captured=True, wfica_spawned=True,
            iwcs_login_visible=True, iwcs_logged_in=False, iwcs_error=str(err),
            vision_steps=0, vision_input_tokens=0, vision_output_tokens=0,
            final_screenshot=post_shot, xvfb_window_titles=page.list_windows(),
            wfica_stderr_tail=stderr_tail,
            error=f"vision agent: {err}",
        )

    logged_in = bool(result.result.get("logged_in"))
    error_msg = result.result.get("error")
    post_shot = base64.b64encode(page.screenshot()).decode("ascii")

    if not logged_in:
        AuthFailureLatch.trip(
            "iwcs-full-login",
            f"IWCS login failed per vision agent: {error_msg or 'no error text'}",
        )

    return IwcsFullLoginResponse(
        storefront_login_ok=True,
        ica_captured=True,
        wfica_spawned=True,
        iwcs_login_visible=True,
        iwcs_logged_in=logged_in,
        iwcs_error=error_msg,
        vision_steps=result.steps,
        vision_input_tokens=result.input_tokens,
        vision_output_tokens=result.output_tokens,
        final_screenshot=post_shot,
        xvfb_window_titles=page.list_windows(),
        wfica_stderr_tail=stderr_tail,
        error=None,
    )


# ─── /iwcs-customer-lookup — READ-ONLY navigation test ─────────────────────
#
# Assumes /iwcs-full-login has already warmed the session. The wfica
# subprocess is still alive on Xvfb :99, and the published Chrome shows
# the IWCS Customer Search page ("Logged in: c.devarona" in the top
# right). This endpoint hands a fresh VisionAgent the same XvfbPage and
# tells it to: type a phone, click Search, click Wallet, read the
# customer banner.
#
# Strict read-only: the goal text forbids clicking "Adjust Balance" or
# any modify-state action. If the vision agent ever clicks something
# that mutates the account, that's a goal-prompt regression and we'd
# catch it via the result schema (only `found` / `read` outcomes
# allowed, no `adjusted`).
#
# Failure modes (none trip the latch — read-only):
#   - session_not_warm: published Chrome not visible on Xvfb. Caller
#     should re-run /iwcs-full-login.
#   - customer_not_found: phone matched no record.
#   - vision_max_steps: agent couldn't converge — return last screenshot.

class CustomerLookupRequest(BaseModel):
    phone: str = Field(
        default="7873476976",
        description="Phone number to search (digits only). Default = "
                    "Yamil Moreira from Carlos's 2026-04-22 recording — "
                    "a known-good customer for navigation testing.",
    )


class CustomerLookupResponse(BaseModel):
    session_warm:        bool
    found:               bool
    customer_name:       Optional[str]
    account_status:      Optional[str]      # Open | Closed | Suspended | ...
    trading_balance_usd: Optional[float]
    promo_balance_usd:   Optional[float]
    credit_limit_usd:    Optional[float]
    can_log_on:          Optional[bool]
    excluded_areas:      Optional[str]
    suspension:          Optional[str]
    verification_state:  Optional[str]
    page:                Optional[str]      # which IWCS page the agent ended on
    vision_steps:        int
    vision_input_tokens:  int
    vision_output_tokens: int
    final_screenshot:    Optional[str]
    xvfb_window_titles:  list[str]
    error:               Optional[str]


_CUSTOMER_LOOKUP_RESULT_SCHEMA: dict = {
    "type": "object",
    "required": ["found"],
    "properties": {
        "found":                {"type": "boolean"},
        "customer_name":        {"type": ["string", "null"]},
        "account_status":       {"type": ["string", "null"]},
        "trading_balance_usd":  {"type": ["number", "null"]},
        "promo_balance_usd":    {"type": ["number", "null"]},
        "credit_limit_usd":     {"type": ["number", "null"]},
        "can_log_on":           {"type": ["boolean", "null"]},
        "excluded_areas":       {"type": ["string", "null"]},
        "suspension":           {"type": ["string", "null"]},
        # Travis 2026-05-19: failed_clawbacks was missing from the schema
        # and hardcoded to None in /verify — every deposit refused at the
        # compliance gate. Adding it as a required-read field in the
        # 'RS/PM' format (e.g. '0/0', '6/0'). The compliance gate refuses
        # on null OR non-zero counts; both behaviors are correct, but the
        # null path was permanently mis-firing.
        "failed_clawbacks":     {"type": ["string", "null"]},
        "verification_state":   {"type": ["string", "null"]},
        "page":                 {"type": ["string", "null"]},
        "error":                {"type": ["string", "null"]},
    },
    "additionalProperties": False,
}


def _customer_lookup_goal(phone: str) -> str:
    return (
        f"GOAL: Look up the customer with phone number {phone} on the IWCS "
        "Customer Search page, then navigate to the Wallet tab and read the "
        "wallet fields. This is READ-ONLY — never click 'Adjust Balance', "
        "'Save', 'Submit', or anything that modifies state.\n"
        "\n"
        "Page context: the screen shows the 'Customer search' page with a "
        "top-nav (Search | Profile | Wallet | Products | Logs) and a search "
        "form with fields: Username, First name, Last name, Email, Date of "
        "birth, Home phone, Mobile phone, DUPI, Hash. There is also an "
        "'Account number or username' field on the left, and a 'Search' "
        "and 'Clear' button row.\n"
        "\n"
        "Steps:\n"
        f"  1. Click the 'Mobile phone:' input field. Type exactly: {phone}\n"
        "  2. Click the 'Search' button (just below the form, NOT 'Clear').\n"
        "  3. Wait ~2 seconds for results.\n"
        "  4. If results show, the page typically loads the customer's "
        "profile directly (Yamil Moreira-like). If a result list appears, "
        "click the customer's name link.\n"
        "  5. Locate the top-nav 'Wallet' tab and click it.\n"
        "  6. The Wallet page shows a banner with: Account number, Username, "
        "Full name, Date of birth, Email, Verification state, Partner, "
        "Account status, Can log on, Excluded areas, Suspension, Trading "
        "balance (in USD), Promo balance (in USD), Credit limit (in USD), "
        "and a line that reads 'Failed clawbacks (RS/PM): X/Y' where X "
        "and Y are integers (commonly '0/0' for clean customers).\n"
        "  7. Read those fields and call done() with a structured result.\n"
        "\n"
        "CRITICAL — failed_clawbacks is a compliance-gating field. The line "
        "'Failed clawbacks (RS/PM): X/Y' appears in the right-side column of "
        "the customer-info panel (alongside Account status, Can log on, "
        "Excluded areas, Suspension). Read the X/Y value VERBATIM into the "
        "failed_clawbacks string field (e.g. '0/0', '6/0', '1/2'). DO NOT "
        "set this to null unless the field is genuinely not visible on the "
        "page after scrolling and a fresh screenshot — a null value causes "
        "the upstream compliance gate to refuse the deposit, so guess only "
        "if you are sure the line is missing.\n"
        "\n"
        "If the search produces 'No results' or an empty page, call done with "
        '{"found": false, "error": "no customer for phone <phone>"}.\n'
        "\n"
        "Result schema:\n"
        "  found:               true if customer page loaded; false otherwise\n"
        "  customer_name:       full name as shown on the wallet banner\n"
        "  account_status:      Open / Closed / Suspended / etc\n"
        "  trading_balance_usd: number, in USD, no currency symbol\n"
        "  promo_balance_usd:   number, in USD\n"
        "  credit_limit_usd:    number, in USD\n"
        "  can_log_on:          true if 'Can log on: yes'\n"
        "  excluded_areas:      string, may be empty\n"
        "  suspension:          string, may be empty\n"
        "  failed_clawbacks:    'X/Y' verbatim from 'Failed clawbacks (RS/PM)' line — required\n"
        "  verification_state:  e.g. 'Done manually', 'Pending', etc\n"
        "  page:                'wallet' on success, 'search' on not-found\n"
        "  error:               null on success, error text otherwise\n"
        "\n"
        "DO NOT click 'Adjust Balance', 'Manage vouchers', 'Add new', or "
        "any button that mutates the account. This run is observational only.\n"
        "Take wait_ms(1500) and a fresh screenshot if a page seems to still be "
        "loading. Read carefully — small monetary fields are accounting-grade."
    )


@app.post("/iwcs-customer-lookup", response_model=CustomerLookupResponse)
def iwcs_customer_lookup(
    req: CustomerLookupRequest,
    authorization: Optional[str] = Header(default=None),
) -> CustomerLookupResponse:
    """Read-only navigation: search + read wallet. Session must already
    be warm via /iwcs-full-login."""
    _check_auth(authorization)
    AuthFailureLatch.check()

    # Sanity-clean the phone — digits only. The vision agent's typing
    # tool will type whatever we put in the goal, so don't let punctuation
    # through.
    phone = "".join(ch for ch in req.phone if ch.isdigit())
    if len(phone) < 7:
        raise HTTPException(status_code=400, detail=f"phone too short: {req.phone!r}")

    page = XvfbPage(display=":99", viewport=(1920, 1080))

    # Verify the session is warm (Integrated Wallet Chrome visible on Xvfb)
    titles = page.list_windows()
    iwcs_visible = any("Integrated Wallet" in t for t in titles)
    if not iwcs_visible:
        import base64
        return CustomerLookupResponse(
            session_warm=False, found=False,
            customer_name=None, account_status=None,
            trading_balance_usd=None, promo_balance_usd=None,
            credit_limit_usd=None, can_log_on=None,
            excluded_areas=None, suspension=None,
            verification_state=None, page=None,
            vision_steps=0, vision_input_tokens=0, vision_output_tokens=0,
            final_screenshot=base64.b64encode(page.screenshot()).decode("ascii"),
            xvfb_window_titles=titles,
            error="session not warm — run /iwcs-full-login first",
        )

    # Run the vision agent
    # Travis 2026-05-19: env-configurable; default raised from 25 to 100.
    try:
        agent = VisionAgent(
            model="claude-opus-4-7",
            effort="high",
            max_steps=int(os.environ.get("WININ_LOOKUP_MAX_STEPS", "100")),
        )
        result = agent.run(
            page=page,
            goal=_customer_lookup_goal(phone),
            result_schema=_CUSTOMER_LOOKUP_RESULT_SCHEMA,
            read_only=True,            # forbid any write-implying tools (defense-in-depth)
            initial_screenshot=True,
        )
    except VisionAgentError as err:
        import base64
        log.exception("iwcs-customer-lookup: vision agent failed")
        return CustomerLookupResponse(
            session_warm=True, found=False,
            customer_name=None, account_status=None,
            trading_balance_usd=None, promo_balance_usd=None,
            credit_limit_usd=None, can_log_on=None,
            excluded_areas=None, suspension=None,
            verification_state=None, page=None,
            vision_steps=0, vision_input_tokens=0, vision_output_tokens=0,
            final_screenshot=base64.b64encode(page.screenshot()).decode("ascii"),
            xvfb_window_titles=page.list_windows(),
            error=f"vision agent: {err}",
        )

    r = result.result
    import base64
    return CustomerLookupResponse(
        session_warm=True,
        found=bool(r.get("found")),
        customer_name=       r.get("customer_name"),
        account_status=      r.get("account_status"),
        trading_balance_usd= r.get("trading_balance_usd"),
        promo_balance_usd=   r.get("promo_balance_usd"),
        credit_limit_usd=    r.get("credit_limit_usd"),
        can_log_on=          r.get("can_log_on"),
        excluded_areas=      r.get("excluded_areas"),
        suspension=          r.get("suspension"),
        verification_state=  r.get("verification_state"),
        page=                r.get("page"),
        vision_steps=        result.steps,
        vision_input_tokens= result.input_tokens,
        vision_output_tokens=result.output_tokens,
        final_screenshot=base64.b64encode(page.screenshot()).decode("ascii"),
        xvfb_window_titles=page.list_windows(),
        error=r.get("error"),
    )


# ─── /list-recent-deposits — IWCS-truth backlog reconciliation ──────────────
#
# Travis 2026-05-14: "Backlog implies that it is not processed. The workflow
# should be pulling what is there already and comparing that to what is in
# the ledger, the gap is the backlog."
#
# This endpoint scrapes the IWCS deposit history view via the vision agent
# and returns structured records the TS reconcile cron uses to flip locally-
# pending proposals to executed once they're confirmed posted in IWCS.
#
# Read-only by design — no IWCS state mutates. The vision agent is run in
# read_only mode (forbids click on Save/Submit/Adjust Balance/etc.).
#
# Match keys downstream:
#   • idempotencyKey (hard match) — substring of operator_memo on rows the
#     platform posted. The TS pattern is WININ-yyyymmdd-<12 hex>. The
#     sidecar pre-extracts when found.
#   • (phone, amount, postedAt) — soft match for manual posts Carlos made.


class ListRecentDepositsRequest(BaseModel):
    since_days: int = Field(
        default=30,
        ge=1, le=120,
        description="Look-back window in days. The vision agent will read at "
                    "most ~200 rows from the IWCS deposit log; older rows are "
                    "trimmed.",
    )


class IwcsDepositRow(BaseModel):
    posted_at:        str                       # ISO timestamp
    phone:            str
    amount:           float
    ledger_ref:       Optional[str] = None
    operator_memo:    Optional[str] = None
    idempotency_key:  Optional[str] = None      # pre-extracted from operator_memo when present


class ListRecentDepositsResponse(BaseModel):
    endpoint_implemented: bool                  # always True from this endpoint; allows degraded callers
    since_days:           int
    as_of:                str                   # ISO timestamp
    deposits:             list[IwcsDepositRow]
    vision_steps:         int
    error:                Optional[str] = None


_LIST_RECENT_DEPOSITS_RESULT_SCHEMA: dict = {
    "type": "object",
    "required": ["deposits"],
    "properties": {
        "deposits": {
            "type": "array",
            "items": {
                "type": "object",
                "required": ["posted_at", "phone", "amount"],
                "properties": {
                    "posted_at":     {"type": "string"},          # ISO 8601 or "YYYY-MM-DD HH:MM"
                    "phone":         {"type": "string"},
                    "amount":        {"type": "number"},
                    "ledger_ref":    {"type": ["string", "null"]},
                    "operator_memo": {"type": ["string", "null"]},
                },
                "additionalProperties": False,
            },
        },
        "error": {"type": ["string", "null"]},
    },
    "additionalProperties": False,
}


def _list_recent_deposits_goal(since_days: int) -> str:
    return (
        f"GOAL: Read the IWCS *operator-level* deposit log for the last "
        f"{since_days} days and return a structured list of posted deposits. "
        "READ-ONLY — never click 'Adjust Balance', 'Save', 'Submit', 'New', "
        "'Edit', or any button that would mutate state.\n"
        "\n"
        "── CRITICAL NAVIGATION (Travis 2026-05-18) ──\n"
        "The IWCS UI has TWO 'Logs' surfaces — they are NOT interchangeable:\n"
        "  (A) The 'Logs' link in the TOP BLUE NAV BAR. This is the row\n"
        "      with the tabs: Search | Profile | Wallet | Products | Logs.\n"
        "      You MUST click this one. This is the operator-level deposit\n"
        "      audit log — every Adjust-Funds posting any operator made.\n"
        "  (B) Anything inside Wallet → Balance history. WRONG SURFACE.\n"
        "      This is per-customer and only shows the currently-selected\n"
        "      customer's transactions. If you see a customer profile panel\n"
        "      at the top (Account number, Username, Trading balance, etc.),\n"
        "      you're on the WRONG page — go back to the top nav and click\n"
        "      the 'Logs' tab.\n"
        "\n"
        "Diagnostic tells: the URL of the right page contains '/logs/' or\n"
        "similar; the URL of the wrong page contains '/wallet/accounthistory'\n"
        "or '/wallet/balance'. Window title of the right page does NOT\n"
        "include 'Balance history'.\n"
        "\n"
        "Steps:\n"
        "  1. Take a screenshot. Identify the top blue navigation bar with\n"
        "     the tabs Search | Profile | Wallet | Products | Logs. CLICK\n"
        "     the 'Logs' tab in that top bar — not any sub-link, not any\n"
        "     'Logs' link that's part of a customer-specific Wallet view.\n"
        "  2. Wait for the page to load (use wait_ms(2000) then a fresh\n"
        "     screenshot). The result should be a non-customer-specific\n"
        "     table of recent deposit / adjustment events.\n"
        "  3. If the result still shows a customer profile panel at the top,\n"
        "     you are still in the wrong place. Try clicking the 'Logs'\n"
        "     tab again or use the 'Customer Services' top-right link to\n"
        "     return to the operator home, then click Logs.\n"
        f"  4. Filter the view to the last {since_days} days if a date\n"
        "     filter is available. Otherwise read all visible rows and rely\n"
        "     on the date column.\n"
        "  5. Read each row from the table. Up to ~200 rows is enough — if\n"
        "     there are more, take the most recent ~200.\n"
        "  6. For each row extract:\n"
        "       posted_at:    timestamp the deposit was posted (ISO 8601\n"
        "                     preferred, or 'YYYY-MM-DD HH:MM')\n"
        "       phone:        customer mobile phone, digits only\n"
        "       amount:       USD value as a number (no $ sign)\n"
        "       ledger_ref:   IWCS internal journal/transaction ID if shown\n"
        "                     (often a 6-12 char alphanumeric)\n"
        "       operator_memo: the Notes / Memo / Description field text\n"
        "                     verbatim. CRITICAL — the caller substring-\n"
        "                     matches it for our idempotency key\n"
        "                     (WININ-yyyymmdd-<12hex>).\n"
        "  7. Call done() with the structured array.\n"
        "\n"
        "If the Logs view is genuinely empty (table renders with 'No records'\n"
        "or similar), call done() with {\"deposits\": [], \"error\": null}.\n"
        "If you cannot find the Logs tab after 3 navigation attempts, call\n"
        "done() with {\"deposits\": [], \"error\": \"logs tab not reachable —\n"
        "describe what you see\"}.\n"
        "\n"
        "Result schema:\n"
        "  deposits: array of {posted_at, phone, amount, ledger_ref?, operator_memo?}\n"
        "  error:    null on success, error text on failure\n"
        "\n"
        "DO NOT click any row's action buttons, edit links, or 'View detail'\n"
        "if doing so would navigate away to a write surface. Read amount\n"
        "fields carefully — this is accounting data."
    )


import re as _re
_IDEMPOTENCY_KEY_RE = _re.compile(r"WININ-\d{8}-[0-9a-f]{12}")


@app.post("/list-recent-deposits", response_model=ListRecentDepositsResponse)
def list_recent_deposits(
    req: ListRecentDepositsRequest,
    authorization: Optional[str] = Header(default=None),
) -> ListRecentDepositsResponse:
    """Read the IWCS deposit history for the last N days. Used by the TS
    reconcile cron to compute the true backlog (= emails received − deposits
    actually posted in IWCS). Session must already be warm via
    /iwcs-full-login; auto-relogin is the TS layer's responsibility (the
    self-healing wrapper triggers /iwcs-full-login on logged-out signature)."""
    _check_auth(authorization)
    AuthFailureLatch.check()

    from datetime import datetime, timezone
    as_of = datetime.now(timezone.utc).isoformat()

    page = XvfbPage(display=":99", viewport=(1920, 1080))
    titles = page.list_windows()
    iwcs_visible = any("Integrated Wallet" in t for t in titles)
    if not iwcs_visible:
        return ListRecentDepositsResponse(
            endpoint_implemented=True,
            since_days=req.since_days,
            as_of=as_of,
            deposits=[],
            vision_steps=0,
            error="session not warm — run /iwcs-full-login first",
        )

    # Travis 2026-05-19: env-configurable; default raised from 40 to 100.
    try:
        agent = VisionAgent(
            model="claude-opus-4-7",
            effort="high",
            max_steps=int(os.environ.get("WININ_LIST_DEPOSITS_MAX_STEPS", "100")),
        )
        result = agent.run(
            page=page,
            goal=_list_recent_deposits_goal(req.since_days),
            result_schema=_LIST_RECENT_DEPOSITS_RESULT_SCHEMA,
            read_only=True,
            initial_screenshot=True,
        )
    except VisionAgentError as err:
        log.exception("list-recent-deposits: vision agent failed")
        return ListRecentDepositsResponse(
            endpoint_implemented=True,
            since_days=req.since_days,
            as_of=as_of,
            deposits=[],
            vision_steps=0,
            error=f"vision agent: {err}",
        )

    raw = result.result.get("deposits") or []
    out: list[IwcsDepositRow] = []
    for row in raw:
        # Defensive normalization — phone digits-only, idempotency key
        # extracted from operator_memo when present.
        phone_raw = str(row.get("phone") or "")
        phone = "".join(ch for ch in phone_raw if ch.isdigit())
        memo = row.get("operator_memo")
        idem = None
        if isinstance(memo, str):
            m = _IDEMPOTENCY_KEY_RE.search(memo)
            if m:
                idem = m.group(0)
        try:
            amount = float(row.get("amount") or 0.0)
        except (TypeError, ValueError):
            amount = 0.0
        out.append(IwcsDepositRow(
            posted_at=     str(row.get("posted_at") or ""),
            phone=         phone,
            amount=        amount,
            ledger_ref=    row.get("ledger_ref"),
            operator_memo= memo,
            idempotency_key=idem,
        ))

    return ListRecentDepositsResponse(
        endpoint_implemented=True,
        since_days=req.since_days,
        as_of=as_of,
        deposits=out,
        vision_steps=result.steps,
        error=result.result.get("error"),
    )


# ─── /customer-balance-history — per-customer pre-write duplicate check ──
#
# Travis 2026-05-18 directive. The TS deposit-graph's `check_already_done`
# node calls this BEFORE the irreversible IWCS write to detect deposits
# Carlos has already processed manually. Without this check, the bot
# would stack a second credit on top of a manual one — a double-credit
# the strict-zero balance-drift check cannot catch (two correct writes
# both pass independently).
#
# Architectural note: the global /list-recent-deposits surface is hover-
# blocked (Logs top-nav dropdown requires mouse hover the vision agent
# doesn't have). The per-customer Balance history is reachable via a
# plain INLINE button on the customer detail page (no hover) — see
# 2026-04-22 walkthrough frame 564. This endpoint navigates to the
# customer via phone search, then clicks that inline button, applies
# the default Receipt + last-30d filter, and reads the result table.

class CustomerBalanceHistoryRequest(BaseModel):
    phone: str = Field(
        ...,
        min_length=7, max_length=20,
        description="Customer phone — digits and/or dashes. The vision agent "
                    "normalizes to digits before searching IWCS.",
    )
    since_days: int = Field(
        default=7,
        ge=1, le=90,
        description="Look-back window for the date filter. The commit-graph "
                    "duplicate check uses 7 by default — proposals older than "
                    "a week shouldn't be approved without operator review anyway.",
    )


class CustomerBalanceHistoryRow(BaseModel):
    posted_at:         Optional[str] = None      # ISO 8601 or "YYYY-MM-DD HH:MM"
    amount:            Optional[float] = None    # USD, signed (positive = credit)
    transaction_class: Optional[str] = None      # "Receipt", "Adjust", "Withdraw", etc.
    transaction_type:  Optional[str] = None      # "MFCM Top up of credit account - manual" etc.
    ledger_ref:        Optional[str] = None      # IWCS journal id if shown
    operator_memo:     Optional[str] = None      # the Notes column (carries our idempotencyKey)


class CustomerBalanceHistoryResponse(BaseModel):
    endpoint_implemented: bool                   # always True from this endpoint
    phone:                str
    since_days:           int
    as_of:                str                    # ISO timestamp
    history:              list[CustomerBalanceHistoryRow]
    vision_steps:         int
    error:                Optional[str] = None


_CUSTOMER_BALANCE_HISTORY_RESULT_SCHEMA: dict = {
    "type": "object",
    "required": ["history"],
    "properties": {
        "history": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "posted_at":         {"type": ["string", "null"]},
                    "amount":            {"type": ["number", "null"]},
                    "transaction_class": {"type": ["string", "null"]},
                    "transaction_type":  {"type": ["string", "null"]},
                    "ledger_ref":        {"type": ["string", "null"]},
                    "operator_memo":     {"type": ["string", "null"]},
                },
                "additionalProperties": False,
            },
        },
        "error": {"type": ["string", "null"]},
    },
    "additionalProperties": False,
}


def _customer_balance_history_goal(phone: str, since_days: int) -> str:
    return (
        f"Look up customer {phone} and read their Balance history. READ-ONLY.\n"
        "\n"
        "Steps:\n"
        f"1. If not already on customer {phone}'s detail page: click Search tab, "
        f"type {phone}, hit Find. Pick the first matching row.\n"
        "2. On the customer page, click the inline 'Balance history' button (not "
        "the Wallet dropdown).\n"
        "3. Form defaults are fine (Receipt, last 30d) — just click Search.\n"
        "4. Read every visible row from the result table. If 'Found no records', "
        "the table is empty — that's a valid result.\n"
        "5. Call done() with {history: [...]} where each row has: posted_at, "
        "amount (signed USD), transaction_class, transaction_type, ledger_ref, "
        "operator_memo. Any field can be null if missing from the row.\n"
        "\n"
        "If customer not found: done() with {history: [], error: 'customer not found'}.\n"
        "If you cannot get to Balance history: done() with {history: [], "
        "error: 'balance history not reachable: <what you see>'}.\n"
        "\n"
        "Do NOT click Adjust Balance, Save, Submit, Edit, New, or any row's "
        "View-detail link. Read amounts carefully — accounting data."
    )


@app.post("/customer-balance-history", response_model=CustomerBalanceHistoryResponse)
def customer_balance_history(
    req: CustomerBalanceHistoryRequest,
    authorization: Optional[str] = Header(default=None),
) -> CustomerBalanceHistoryResponse:
    """Read the per-customer IWCS Balance history. Used by the TS commit
    graph's checkAlreadyDoneManually node BEFORE the irreversible IWCS
    write to detect deposits Carlos has already processed manually.

    Session must already be warm via /iwcs-full-login; auto-relogin is
    the TS layer's responsibility."""
    _check_auth(authorization)
    AuthFailureLatch.check()

    from datetime import datetime, timezone
    as_of = datetime.now(timezone.utc).isoformat()
    phone_digits = "".join(ch for ch in req.phone if ch.isdigit())

    page = XvfbPage(display=":99", viewport=(1920, 1080))
    titles = page.list_windows()
    iwcs_visible = any("Integrated Wallet" in t for t in titles)
    if not iwcs_visible:
        return CustomerBalanceHistoryResponse(
            endpoint_implemented=True,
            phone=phone_digits,
            since_days=req.since_days,
            as_of=as_of,
            history=[],
            vision_steps=0,
            error="session not warm — run /iwcs-full-login first",
        )

    try:
        # Travis 2026-05-19: bumped max_steps 40→60 after first smoke-test
        # exhausted the budget on table-row extraction. effort='medium' is
        # enough for click+click+read — 'high' was over-thinking and
        # burning steps on redundant screenshot reads.
        #
        # Model: claude-sonnet-4-6 — the task is mechanical (click two
        # buttons, read a table). Sonnet handles this fine and its capacity
        # pool is separate from opus-4-7, which has been Overloaded today.
        # The duplicate-check decision is exact arithmetic (cents-equal +
        # date-within-window) made TS-side after extraction, so we don't
        # need opus-tier judgement here. Override via WININ_CBH_MODEL env
        # if needed.
        cbh_model = os.environ.get("WININ_CBH_MODEL", "claude-sonnet-4-6")
        # Travis 2026-05-19: env-configurable; default raised from 60 to 120.
        agent = VisionAgent(
            model=cbh_model,
            effort="medium",
            max_steps=int(os.environ.get("WININ_CBH_MAX_STEPS", "120")),
        )
        result = agent.run(
            page=page,
            goal=_customer_balance_history_goal(phone_digits, req.since_days),
            result_schema=_CUSTOMER_BALANCE_HISTORY_RESULT_SCHEMA,
            read_only=True,
            initial_screenshot=True,
        )
    except VisionAgentError as err:
        log.exception("customer-balance-history: vision agent failed")
        return CustomerBalanceHistoryResponse(
            endpoint_implemented=True,
            phone=phone_digits,
            since_days=req.since_days,
            as_of=as_of,
            history=[],
            vision_steps=0,
            error=f"vision agent: {err}",
        )

    raw = result.result.get("history") or []
    out: list[CustomerBalanceHistoryRow] = []
    for row in raw:
        # Defensive normalization — amount as float, all strings nullable.
        try:
            amount = float(row.get("amount")) if row.get("amount") is not None else None
        except (TypeError, ValueError):
            amount = None
        out.append(CustomerBalanceHistoryRow(
            posted_at=         row.get("posted_at"),
            amount=            amount,
            transaction_class= row.get("transaction_class"),
            transaction_type=  row.get("transaction_type"),
            ledger_ref=        row.get("ledger_ref"),
            operator_memo=     row.get("operator_memo"),
        ))

    return CustomerBalanceHistoryResponse(
        endpoint_implemented=True,
        phone=phone_digits,
        since_days=req.since_days,
        as_of=as_of,
        history=out,
        vision_steps=result.steps,
        error=result.result.get("error"),
    )


# ─── ConfigError surfacing ───────────────────────────────────────────────────

@app.exception_handler(ConfigError)
async def _config_error_handler(_req: Request, exc: ConfigError) -> JSONResponse:
    """Render Config validation errors as 503 with the operator-actionable
    message intact. Distinct from 500 so monitors can alert specifically
    on misconfiguration."""
    log.error("config error: %s", exc)
    return JSONResponse(status_code=503, content={"detail": str(exc)})
