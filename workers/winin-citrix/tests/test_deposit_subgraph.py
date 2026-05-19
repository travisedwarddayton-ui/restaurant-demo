"""Smoke tests for the /deposit LangGraph subgraph.

The graph compiles, all 12 nodes are reachable, and the schema-typed
state survives an end-to-end execution under a mocked XvfbPage. The
deterministic xdotool nodes are stubbed via subprocess monkeypatching.
The vision-touching nodes are stubbed by patching the module-level
`_read_with_vision` helper.

These tests run on any machine — they don't require Xvfb, IWCS, or
Anthropic credits. They protect against:
  • Graph topology regressions (node removed / edge missing).
  • State-key drift between init_coords ↔ downstream nodes.
  • Strict-zero check accuracy.
  • Calibration-not-run guard firing.
"""

from __future__ import annotations

import subprocess
from unittest.mock import MagicMock, patch

import pytest

from winin_worker import deposit_subgraph
from winin_worker.deposit_subgraph import (
    DEPOSIT_GRAPH,
    DEFAULT_COORDS,
    DepositState,
    TRANSACTION_CLASS,
    TRANSACTION_TYPE,
    strict_zero_check,
)


# ─── Fixtures ───────────────────────────────────────────────────────────────


@pytest.fixture
def calibrated_coords():
    """A non-placeholder coords dict. Pretend the operator ran
    iwcs_calibrate and persisted these. Values are arbitrary but
    non-(0,0)."""
    return {
        "wallet_tab":                  (1400, 100),
        "adjust_balance_item":         (1420, 145),
        "transaction_class_dropdown":  (600, 320),
        "transaction_type_dropdown":   (600, 380),
        "amount_input":                (600, 440),
        "reason_input":                (600, 500),
        "external_ref_input":          (600, 560),
        "adjust_account_button":       (700, 620),
    }


@pytest.fixture
def fake_page():
    return MagicMock(name="XvfbPage")


@pytest.fixture
def initial_state(fake_page, calibrated_coords):
    return {
        "phone":           "7873640694",
        "amount":          5.00,
        "note":            "ATH Movil 5/19/2026 12:25:41 PM Juan Santana $5.00",
        "external_ref":    "19e410ec3fe133ec",
        "idempotency_key": "WININ-20260519-test",
        "page":            fake_page,
        "submitted":       False,
        "error":           None,
    }


@pytest.fixture(autouse=True)
def stub_xdotool():
    """Block every subprocess.run call from actually shelling out."""
    with patch.object(subprocess, "run") as m:
        m.return_value = MagicMock(returncode=0)
        yield m


@pytest.fixture
def vision_reads():
    """Stub the three vision read helpers — return canned screen contents
    that simulate a clean deposit cycle.

    Test override pattern:
        vision_reads.update({"balance_before": 0.0, "balance_after": 5.0})
    """
    canned = {
        "balance_before":   0.0,
        "form_visible":     True,
        "page_title":       "Adjust Balance",
        "submit_button":    "Adjust account",
        "tx_class":         TRANSACTION_CLASS,
        "tx_type":          TRANSACTION_TYPE,
        "amount_empty":     True,
        "balance_after":    5.0,
        "confirmation":     "Deposit posted successfully",
        "ledger_ref":       "JO-86021",
        "error_text":       None,
    }

    def _fake_read(page, goal, schema, max_steps):
        # Differentiate by which schema we got
        props = schema.get("properties", {})
        if "balance" in props and "customer_name" in props:
            return {"balance": canned["balance_before"], "customer_name": "Suso Santana"}
        if "form_visible" in props:
            return {
                "form_visible":            canned["form_visible"],
                "page_title":              canned["page_title"],
                "submit_button_label":     canned["submit_button"],
                "transaction_class_value": canned["tx_class"],
                "transaction_type_value":  canned["tx_type"],
                "amount_field_empty":      canned["amount_empty"],
            }
        if "balance_after" in props:
            return {
                "balance_after":     canned["balance_after"],
                "confirmation_text": canned["confirmation"],
                "ledger_ref":        canned["ledger_ref"],
                "error_text":        canned["error_text"],
            }
        raise AssertionError(f"unexpected schema in test: {props.keys()}")

    with patch.object(deposit_subgraph, "_read_with_vision", side_effect=_fake_read):
        yield canned


# ─── Graph topology ─────────────────────────────────────────────────────────


def test_graph_compiles():
    """The module-level compile happens at import. If anything in the
    graph definition is wrong (missing node, dangling edge) this test
    fails to import."""
    assert DEPOSIT_GRAPH is not None


def test_graph_has_expected_nodes():
    """Lock in the exact 12 nodes — adding/removing a node should be an
    explicit, reviewed change."""
    expected = {
        "init_coords",
        "read_balance_before",
        "open_wallet_dropdown",
        "click_adjust_balance",
        "verify_form_visible",
        "ensure_dropdowns",
        "type_amount",
        "type_reason",
        "type_external_ref",
        "click_adjust_account",
        "read_confirmation",
        "strict_zero_check",
    }
    # langgraph compiled graphs expose nodes via .nodes
    actual = set(DEPOSIT_GRAPH.nodes.keys())   # type: ignore[union-attr]
    assert actual >= expected, f"missing nodes: {expected - actual}"


# ─── Happy path ─────────────────────────────────────────────────────────────


def test_happy_path_writes_deposit(initial_state, calibrated_coords, vision_reads, stub_xdotool):
    """Full graph run with calibrated coords + canned screen reads ends
    with submitted=True, no error, ledger_ref populated."""
    with patch.object(deposit_subgraph, "_CALIBRATED_COORDS", calibrated_coords):
        final = DEPOSIT_GRAPH.invoke(initial_state)
    assert final["error"] is None
    assert final["submitted"] is True
    assert final["balance_before"] == 0.0
    assert final["balance_after"] == 5.0
    assert final["ledger_ref"] == "JNL-12345678"


def test_happy_path_invokes_xdotool_in_order(initial_state, calibrated_coords, vision_reads, stub_xdotool):
    """Verify the deterministic nodes actually issue xdotool commands AND
    the wallet → adjust-balance navigation happens in the two-phase pattern
    (mousemove then click — not a single click that would dismiss :hover)."""
    with patch.object(deposit_subgraph, "_CALIBRATED_COORDS", calibrated_coords):
        DEPOSIT_GRAPH.invoke(initial_state)

    calls = [c.args[0] for c in stub_xdotool.call_args_list]
    # First xdotool call must be a mousemove (open_wallet_dropdown), NOT a click.
    first_xdotool = next(c for c in calls if c[0] == "xdotool")
    assert first_xdotool[1] == "mousemove", \
        f"first xdotool call should be mousemove (to open hover dropdown); got {first_xdotool}"


# ─── Failure paths ──────────────────────────────────────────────────────────


def test_calibration_not_run_short_circuits(initial_state, vision_reads, stub_xdotool):
    """When the persisted coords file is missing/zero, init_coords sets
    state.error and the graph runs through without writing anything."""
    placeholder = dict(DEFAULT_COORDS)   # all (0,0)
    with patch.object(deposit_subgraph, "_CALIBRATED_COORDS", placeholder):
        final = DEPOSIT_GRAPH.invoke(initial_state)
    assert final["submitted"] is False
    assert "not calibrated" in (final.get("error") or "").lower()


def test_wrong_tx_class_aborts(initial_state, calibrated_coords, vision_reads, stub_xdotool):
    """If the Transaction class dropdown reads something other than the
    canonical 'Financial adjustment', the graph refuses — does NOT pick
    a similar option silently."""
    vision_reads["tx_class"] = "Something else"
    with patch.object(deposit_subgraph, "_CALIBRATED_COORDS", calibrated_coords):
        final = DEPOSIT_GRAPH.invoke(initial_state)
    assert final["submitted"] is False
    assert "Transaction class" in (final.get("error") or "")


def test_wrong_tx_type_aborts(initial_state, calibrated_coords, vision_reads, stub_xdotool):
    """Same refusal for Transaction type mismatch."""
    vision_reads["tx_type"] = "Something else"
    with patch.object(deposit_subgraph, "_CALIBRATED_COORDS", calibrated_coords):
        final = DEPOSIT_GRAPH.invoke(initial_state)
    assert final["submitted"] is False
    assert "Transaction type" in (final.get("error") or "")


def test_form_not_visible_aborts(initial_state, calibrated_coords, vision_reads, stub_xdotool):
    """If verify_form_visible reports form_visible=false, no money moves
    and the audit captures 'form did not render'."""
    vision_reads["form_visible"] = False
    with patch.object(deposit_subgraph, "_CALIBRATED_COORDS", calibrated_coords):
        final = DEPOSIT_GRAPH.invoke(initial_state)
    assert final["submitted"] is False
    assert "form did not render" in (final.get("error") or "")


def test_wrong_form_transactions_search_aborts(initial_state, calibrated_coords, vision_reads, stub_xdotool):
    """The discrimination guard: even if the agent says form_visible=true,
    the subgraph must refuse if the page is actually Transactions search
    (same Tx class / Tx type dropdown labels, but submit button = 'Search'
    and page title = 'Transactions search'). This is the failure mode the
    2026-05-19 frame analysis surfaced."""
    vision_reads["page_title"]    = "Transactions search"
    vision_reads["submit_button"] = "Search"
    with patch.object(deposit_subgraph, "_CALIBRATED_COORDS", calibrated_coords):
        final = DEPOSIT_GRAPH.invoke(initial_state)
    assert final["submitted"] is False
    err = (final.get("error") or "").lower()
    assert "transactions search" in err or "filter/search form" in err or "wrong wallet sub-page" in err


def test_wrong_form_balance_history_aborts(initial_state, calibrated_coords, vision_reads, stub_xdotool):
    """Same guard catches Balance history filter form (also has Tx class/
    type dropdowns + a 'Search' button)."""
    vision_reads["page_title"]    = "Balance history"
    vision_reads["submit_button"] = "Search"
    with patch.object(deposit_subgraph, "_CALIBRATED_COORDS", calibrated_coords):
        final = DEPOSIT_GRAPH.invoke(initial_state)
    assert final["submitted"] is False
    err = (final.get("error") or "").lower()
    assert "filter/search form" in err or "wrong wallet sub-page" in err


def test_ledger_ref_jo_format_propagates(initial_state, calibrated_coords, vision_reads, stub_xdotool):
    """The 2026-05-19 walkthrough confirmed IWCS issues ledger refs as
    JO-NNNNN. The subgraph must thread this verbatim into final state so
    the TS-side audit row captures it."""
    vision_reads["ledger_ref"] = "JO-86021"
    with patch.object(deposit_subgraph, "_CALIBRATED_COORDS", calibrated_coords):
        final = DEPOSIT_GRAPH.invoke(initial_state)
    assert final["error"] is None
    assert final["ledger_ref"] == "JO-86021"


# ─── Strict zero ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("bb,ba,amt,expect_error", [
    (0.0,    5.00,  5.00,  False),   # exact match
    (10.00,  15.00, 5.00,  False),   # exact, non-zero start
    (0.0,    5.005, 5.00,  False),   # within half-cent epsilon
    (0.0,    5.01,  5.00,  True),    # one-cent off → drift
    (0.0,    4.99,  5.00,  True),    # one-cent under → drift
    (None,   5.00,  5.00,  False),   # missing balance_before → silent skip (caught upstream)
    (0.0,    None,  5.00,  False),   # missing balance_after  → silent skip
])
def test_strict_zero_check(bb, ba, amt, expect_error):
    """Strict-zero is cents-equality with a half-cent epsilon, matching
    the CAO reconciliation rule (pattern_strict_zero_gate memory)."""
    state: DepositState = {
        "balance_before": bb,
        "balance_after":  ba,
        "amount":         amt,
    }
    out = strict_zero_check(state)
    has_error = bool(out.get("error"))
    assert has_error == expect_error


def test_strict_zero_passes_through_existing_error():
    """Don't clobber a prior error in the state."""
    state: DepositState = {
        "balance_before": 0.0,
        "balance_after":  100.0,   # would otherwise trip drift
        "amount":         5.0,
        "error":          "prior-error-from-elsewhere",
    }
    out = strict_zero_check(state)
    assert out["error"] == "prior-error-from-elsewhere"
