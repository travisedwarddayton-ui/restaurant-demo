"""IWCS coordinate calibration utility.

The deposit subgraph (deposit_subgraph.py) is deterministic xdotool against
known UI coordinates. This script discovers those coordinates ONCE — using
a single vision-agent call against a screenshot of IWCS in a known state —
and persists them to ``/etc/winin-worker/iwcs-coords.json`` (path
overridable via ``WININ_IWCS_COORDS_PATH``).

When to re-run:
  • Initial deployment on a new sidecar VM (cold IWCS, no coords yet).
  • After IGT publishes a new IWCS release that may have moved UI elements.
  • If the subgraph starts failing at verify_form_visible (UI drift signal).

Usage:
  # On the sidecar VM, with IWCS warm via /iwcs-full-login first.
  python -m winin_worker.iwcs_calibrate

The script:
  1. Reads a screenshot of the current Xvfb display (IWCS must be on
     Customer details with a customer loaded).
  2. Asks Claude to identify the center pixel of every UI element the
     subgraph needs to interact with.
  3. Writes the dict to disk as JSON.
  4. Prints a summary so the operator can sanity-check.

The single vision call here is the AMORTIZED cost — every deposit forever
after uses these coords for free.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from pathlib import Path

from .vision_agent import VisionAgent
from .xvfb_page import XvfbPage

log = logging.getLogger(__name__)


# Default location for the persisted coords JSON.
COORDS_PATH = Path(os.environ.get(
    "WININ_IWCS_COORDS_PATH",
    "/etc/winin-worker/iwcs-coords.json",
))


# The set of UI elements the deposit subgraph clicks / types into.
# Keep in sync with deposit_subgraph.DEFAULT_COORDS.
REQUIRED_KEYS = [
    "wallet_tab",
    "adjust_balance_item",
    "transaction_class_dropdown",
    "transaction_type_dropdown",
    "amount_input",
    "reason_input",
    "external_ref_input",
    "adjust_account_button",
]


_CALIBRATION_SCHEMA = {
    "type": "object",
    "properties": {
        "wallet_tab": {
            "type": "object",
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}},
            "required": ["x", "y"],
            "description": "Center of the 'Wallet' tab in the IWCS sub-navigation bar (Search | Profile | Wallet | Products | Logs).",
        },
        "adjust_balance_item": {
            "type": "object",
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}},
            "required": ["x", "y"],
            "description": "Center of the 'Adjust Balance' menu item inside the Wallet dropdown when the dropdown is open.",
        },
        "transaction_class_dropdown": {
            "type": "object",
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}},
            "required": ["x", "y"],
            "description": "Center of the 'Transaction class' dropdown on the Adjust Balance form.",
        },
        "transaction_type_dropdown": {
            "type": "object",
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}},
            "required": ["x", "y"],
            "description": "Center of the 'Transaction type' dropdown on the Adjust Balance form.",
        },
        "amount_input": {
            "type": "object",
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}},
            "required": ["x", "y"],
            "description": "Center of the 'Amount to be credited' input on the Adjust Balance form.",
        },
        "reason_input": {
            "type": "object",
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}},
            "required": ["x", "y"],
            "description": "Center of the 'Reason' input on the Adjust Balance form.",
        },
        "external_ref_input": {
            "type": "object",
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}},
            "required": ["x", "y"],
            "description": "Center of the 'External reference' input on the Adjust Balance form. If this field is not visible on this IWCS variant, return x=-1, y=-1.",
        },
        "adjust_account_button": {
            "type": "object",
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}},
            "required": ["x", "y"],
            "description": "Center of the 'Adjust account' submit button on the Adjust Balance form.",
        },
    },
    "required": REQUIRED_KEYS,
    "additionalProperties": False,
}


def _calibration_goal() -> str:
    return (
        "You are calibrating UI element coordinates for an IWCS automation "
        "subgraph. Look at the current screenshot of the IWCS canvas "
        "(rendered via Citrix wfica on Xvfb at 1920×1080). The customer is "
        "loaded on the Customer details view (Profile tab).\n\n"
        "For EACH of the following UI elements, identify the (x, y) pixel "
        "coordinates of the CENTER of the clickable region. Use the click "
        "tool to inspect / hover if you need to confirm a region — but "
        "do NOT change form state (no typing, no actual clicks on buttons "
        "that would navigate). Use the screenshot you have to read off "
        "coordinates directly.\n\n"
        "If the Wallet dropdown is currently closed, hover over the Wallet "
        "tab once to open it, screenshot, then locate the Adjust Balance "
        "menu item. Move cursor back to a neutral position after.\n\n"
        "If the Adjust Balance FORM is not currently open, you'll need to "
        "open it briefly to identify the form-field coordinates: "
        "Transaction class / type dropdowns, Amount input, Reason input, "
        "External reference input (if present), and the Adjust account "
        "button. Cancel out of the form after.\n\n"
        "Return the dict in done() with one (x, y) pair per element. If "
        "an element is not visible on this IWCS variant (e.g. External "
        "reference field is absent), return (x=-1, y=-1) for that key."
    )


def calibrate(output_path: Path = COORDS_PATH) -> dict[str, tuple[int, int]]:
    """Run the calibration once. Returns the discovered coords dict."""
    page = XvfbPage(display=":99", viewport=(1920, 1080))
    titles = page.list_windows()
    iwcs_visible = any("Integrated Wallet" in t for t in titles)
    if not iwcs_visible:
        raise RuntimeError(
            f"IWCS not visible on Xvfb (windows={titles}). "
            f"Run /iwcs-full-login first to warm the session."
        )

    agent = VisionAgent(
        model=os.environ.get("WININ_CALIBRATE_MODEL", "claude-opus-4-7"),
        effort="high",
        max_steps=int(os.environ.get("WININ_CALIBRATE_MAX_STEPS", "60")),
    )
    result = agent.run(
        page=page,
        goal=_calibration_goal(),
        result_schema=_CALIBRATION_SCHEMA,
        read_only=False,        # may need to open dropdown briefly
        initial_screenshot=True,
    )

    # Normalise + persist.
    coords: dict[str, tuple[int, int]] = {}
    for key in REQUIRED_KEYS:
        entry = result.result.get(key) or {}
        coords[key] = (int(entry.get("x", -1)), int(entry.get("y", -1)))

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(
        {k: list(v) for k, v in coords.items()},
        indent=2,
    ))
    print(f"[calibrate] wrote {output_path}")
    for k, (x, y) in coords.items():
        marker = "  " if (x > 0 and y > 0) else " ⚠ "
        print(f"{marker}{k:30s} = ({x:4d}, {y:4d})")
    return coords


def load_coords(path: Path = COORDS_PATH) -> dict[str, tuple[int, int]] | None:
    """Load persisted coords. Returns None when the file doesn't exist —
    the subgraph falls back to its DEFAULT_COORDS (placeholder) and the
    operator must run calibrate() first."""
    if not path.exists():
        return None
    raw = json.loads(path.read_text())
    return {k: (int(v[0]), int(v[1])) for k, v in raw.items()}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        calibrate()
    except Exception as e:
        print(f"calibration failed: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
