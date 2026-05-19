"""
Vision-driven agent that drives a live Citrix HTML5 session via
simulated inputs. Claude receives screenshots and decides the next
mouse/keyboard action, looped through a narrow set of tools:

    click(x, y) — click at viewport coordinates
    type_text(text) — type text into the focused field
    press_key(key) — press a key like "Enter", "Tab"
    wait_ms(ms) — pause for UI update (max 2000ms)
    done(result) — finish with a structured result dict

The agent does not know about IWCS's DOM, selectors, canvas coordinates,
or protocol. It reads pixels and decides. This is the "crawl through
Citrix via simulated inputs" architecture — same pattern works against
the test mock and against a real HTML5 StoreFront session.
"""
from __future__ import annotations

import base64
import json
import logging
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

import anthropic
from playwright.sync_api import Page

log = logging.getLogger(__name__)


# ─── Exceptions ──────────────────────────────────────────────────────────────

class VisionAgentError(RuntimeError):
    """Raised when the vision agent cannot complete its goal."""


class MaxStepsExceeded(VisionAgentError):
    """Raised when the agent ran the tool loop past max_steps without calling done()."""


class DisallowedAction(VisionAgentError):
    """Raised when the agent tried to invoke a tool not permitted for the current goal."""


# ─── Public data types ───────────────────────────────────────────────────────

@dataclass(frozen=True)
class VisionAgentResult:
    """What the agent produced, plus diagnostic metadata."""
    result:         dict                 # the object the agent passed to done()
    steps:          int                  # number of tool calls executed
    input_tokens:   int                  # sum across all turns
    output_tokens:  int
    cache_hits:     int                  # sum of cache_read_input_tokens across turns


# ─── System prompt ───────────────────────────────────────────────────────────

_SYSTEM_PROMPT = """\
You are a vision-driven control agent for a live Citrix HTML5 session showing \
the IWCS Integrated Wallet application. You receive screenshots of the current \
session state and choose the next mouse/keyboard action.

Core rules:
- Work ONE action at a time. Observe the resulting screenshot before deciding next.
- Prefer typing and Enter over clicking when it achieves the same result.
- Coordinates are viewport pixels (0,0 top-left). Only target visible, interactive \
elements — never click outside the IWCS canvas.
- When you have gathered the information the goal asks for, call the `done` tool \
with a structured result matching the expected schema. Do NOT continue clicking \
after the goal is satisfied.
- If the information cannot be obtained (e.g. customer not found, error banner, \
unexpected state), call `done` with the appropriate error-indicating values \
described in the goal. Do NOT invent values; do NOT guess.
- If the agent harness told you this goal is read-only, do NOT click any button \
whose label suggests a write operation (Submit, Confirm, Save, Adjust, \
Top-up, Deposit, Withdraw, Approve, Delete). Reading means searching, viewing, \
and reading back what the screen shows — nothing else.

You will be told the goal before the first screenshot. Think step-by-step, \
decide the single most useful next action, and call the corresponding tool.\
"""


# ─── Tool definitions ────────────────────────────────────────────────────────

def _tools_for(result_schema: dict) -> list[dict]:
    """Build the Anthropic tool schema list. ``result_schema`` is the JSON-Schema
    describing the object shape the agent must pass to ``done``."""
    return [
        {
            "name": "click",
            "description": "Click the mouse at viewport coordinates (x, y). Use for buttons, tiles, input field focus.",
            "input_schema": {
                "type": "object",
                "properties": {
                    "x": {"type": "integer", "description": "X pixel coordinate in the viewport"},
                    "y": {"type": "integer", "description": "Y pixel coordinate in the viewport"},
                    "reason": {"type": "string", "description": "One-sentence rationale for telemetry"},
                },
                "required": ["x", "y"],
            },
        },
        {
            "name": "type_text",
            "description": "Type text into the currently focused input field. Use after clicking a text input, or when the canvas is already accepting keyboard input.",
            "input_schema": {
                "type": "object",
                "properties": {
                    "text": {"type": "string", "description": "Literal text to type, character-by-character"},
                    "reason": {"type": "string"},
                },
                "required": ["text"],
            },
        },
        {
            "name": "press_key",
            "description": "Press a single named key, e.g. \"Enter\", \"Tab\", \"Escape\", \"Backspace\".",
            "input_schema": {
                "type": "object",
                "properties": {
                    "key": {"type": "string"},
                    "reason": {"type": "string"},
                },
                "required": ["key"],
            },
        },
        {
            "name": "wait_ms",
            "description": "Pause for the given milliseconds to let the UI settle. Max 2000ms. Use sparingly — most actions don't need it.",
            "input_schema": {
                "type": "object",
                "properties": {
                    "ms": {"type": "integer", "description": "Milliseconds to wait (1-2000)"},
                },
                "required": ["ms"],
            },
        },
        {
            "name": "done",
            "description": "Finish the task and return a structured result. Call this as soon as the screen shows the information the goal asked for.",
            "input_schema": result_schema,
        },
    ]


# ─── Agent ───────────────────────────────────────────────────────────────────

# Read-only goals forbid these tool names outright in addition to the prompt rule.
_READ_ONLY_FORBIDDEN_TOOLS: set[str] = set()   # reserved for future use; tools above are all safe


class VisionAgent:
    """Runs a screenshot → tool-use → action loop against a Playwright page.

    One instance can be reused across many ``run()`` calls; each call is an
    independent conversation and shares no state with prior calls.
    """

    def __init__(
        self,
        client:     Optional[anthropic.Anthropic] = None,
        *,
        model:      str = "claude-opus-4-7",
        max_steps:  int = 30,
        # "medium" is the Opus 4.7 sweet spot for narrow, well-scoped goals —
        # it scopes work to what was asked rather than exploring; on the
        # wallet-lookup task it converges in 4-6 steps, vs ~15-20 at "high".
        effort:     str = "medium",      # low | medium | high | xhigh | max
        display_thinking: bool = False,
    ) -> None:
        if max_steps < 1:
            raise ValueError("max_steps must be >= 1")
        self.client = client or anthropic.Anthropic()
        self.model  = model
        self.max_steps = max_steps
        self.effort = effort
        self.display_thinking = display_thinking

    # ── internal: pixel screenshot of a Playwright page as a content block ──

    @staticmethod
    def _screenshot_block(page: Page) -> dict:
        png_bytes = page.screenshot(full_page=False)
        encoded = base64.standard_b64encode(png_bytes).decode("ascii")
        return {
            "type":   "image",
            "source": {"type": "base64", "media_type": "image/png", "data": encoded},
        }

    # ── internal: execute one tool call on the page ──────────────────────────

    @staticmethod
    def _execute_click(page: Page, x: int, y: int) -> str:
        vw = page.viewport_size or {"width": 1280, "height": 800}
        if not (0 <= x < vw["width"] and 0 <= y < vw["height"]):
            return f"refused: ({x},{y}) is outside viewport {vw['width']}x{vw['height']}"
        page.mouse.click(x, y)
        return f"clicked at ({x}, {y})"

    @staticmethod
    def _coerce_click_xy(inp: dict) -> tuple[int, int]:
        """Defensively parse click coords. Handles four observed shapes:
          • Canonical:        {"x": 334, "y": 421}                 → (334, 421)
          • Stringy-int:      {"x": "334", "y": "421"}             → (334, 421)
          • Concat-into-x:    {"x": "334, 421"}                    → (334, 421)
          • Concat-in-both:   {"x": "334, 421", "y": "334, 421"}   → (334, 421)
        The concat shapes are emitted by Claude when it confuses itself
        about the tool schema — Travis 2026-05-19 observed this repeatedly
        during the /customer-balance-history smoke test. Raises ValueError
        if neither field has parseable digits."""
        def _parse(v: object) -> tuple[int, int | None]:
            import re
            if isinstance(v, bool):  # bool is int subclass — exclude
                raise ValueError(f"click coord must be number, got bool {v!r}")
            if isinstance(v, int):
                return (v, None)
            if isinstance(v, float):
                return (int(v), None)
            if isinstance(v, str):
                s = v.strip()
                if not s:
                    raise ValueError("click coord empty string")
                try:
                    return (int(s), None)
                except ValueError:
                    pass
                parts = [p.strip() for p in s.split(",")]
                if len(parts) == 2:
                    try:
                        return (int(parts[0]), int(parts[1]))
                    except ValueError:
                        pass
                # Last-resort defensive parse — Travis 2026-05-19: opus-4-7
                # has been observed emitting partial-JSON strings like
                # '"y":228' or '334, "y":228' inside the x field. Extract
                # the first 1-2 integers we can find. If exactly one, we
                # return it as x and let the caller demand y from the y
                # field. If two, treat as concat-into-x and return both.
                nums = re.findall(r"-?\d+", s)
                if len(nums) >= 2:
                    return (int(nums[0]), int(nums[1]))
                if len(nums) == 1:
                    return (int(nums[0]), None)
            raise ValueError(f"click coord unparseable: {v!r}")

        x_raw = inp.get("x")
        y_raw = inp.get("y")
        x_val, embedded_y = _parse(x_raw)
        if y_raw is None or (isinstance(y_raw, str) and "," in y_raw):
            # y was omitted entirely OR was the same concat string as x.
            if embedded_y is None:
                raise ValueError(f"click missing y (inp={inp!r})")
            return (x_val, embedded_y)
        y_val, _ = _parse(y_raw)
        return (x_val, y_val)

    @staticmethod
    def _execute_type(page: Page, text: str) -> str:
        page.keyboard.type(text, delay=20)
        return f"typed {len(text)} characters"

    @staticmethod
    def _execute_press_key(page: Page, key: str) -> str:
        page.keyboard.press(key)
        return f"pressed {key}"

    @staticmethod
    def _execute_wait(page: Page, ms: int) -> str:
        ms = max(1, min(ms, 2000))
        page.wait_for_timeout(ms)
        return f"waited {ms}ms"

    # ── the main loop ─────────────────────────────────────────────────────────

    def run(
        self,
        page:           Page,
        goal:           str,
        result_schema:  dict,
        *,
        read_only:          bool = False,
        initial_screenshot: bool = True,
    ) -> VisionAgentResult:
        """Drive the Citrix page toward ``goal``.

        Args:
            page: Playwright page with the IWCS session already open.
            goal: Natural-language goal. Include expected result shape.
            result_schema: JSON Schema for the object ``done(result=...)`` must match.
            read_only: If True, agent is forbidden from writing — enforced both by
                prompt and (for any future write-only tools) tool allowlist.
            initial_screenshot: If True (default), send the current page state as
                the first user message. Set False only if the conversation is
                supposed to start blind (uncommon).

        Raises:
            MaxStepsExceeded: agent didn't call done() within max_steps.
            DisallowedAction: agent tried a forbidden tool.
            anthropic.APIError subclasses: network / auth / rate limit / 5xx.
        """
        if not isinstance(result_schema, dict) or result_schema.get("type") != "object":
            raise ValueError("result_schema must be a JSON Schema object")

        tools = _tools_for(result_schema)
        if read_only:
            allowed = {t["name"] for t in tools} - _READ_ONLY_FORBIDDEN_TOOLS
        else:
            allowed = {t["name"] for t in tools}

        # ── Build initial user message: goal + optional screenshot ──
        goal_lines = [
            f"GOAL: {goal}",
            f"MODE: {'read-only' if read_only else 'read-write'}",
            "On completion, call the `done` tool with a result matching this JSON schema:",
            "```json",
            json.dumps(result_schema, indent=2),
            "```",
        ]
        initial_content: list[dict] = [{"type": "text", "text": "\n".join(goal_lines)}]
        if initial_screenshot:
            initial_content.append({"type": "text", "text": "Current screen:"})
            initial_content.append(self._screenshot_block(page))

        messages: list[dict] = [{"role": "user", "content": initial_content}]

        # Cache-control on system prompt + tools. Placing cache_control on the
        # system block covers the rendered prefix (tools → system), per
        # shared/prompt-caching.md: changing the model/tools/system invalidates
        # the cache. System prompt and tool set are both frozen per run.
        system_blocks = [
            {
                "type": "text",
                "text": _SYSTEM_PROMPT,
                "cache_control": {"type": "ephemeral"},
            }
        ]

        thinking_cfg: dict = {"type": "adaptive"}
        if self.display_thinking:
            thinking_cfg["display"] = "summarized"

        total_in  = 0
        total_out = 0
        cache_hits = 0
        steps = 0

        for step_idx in range(self.max_steps):
            # Travis 2026-05-19: retry-with-backoff on 529 Overloaded.
            # Observed repeatedly during the /customer-balance-history
            # smoke test today — Anthropic capacity for opus-4-7 can be
            # sustained-overloaded for tens of minutes. Without retry,
            # the agent run dies on the first transient blip. We retry
            # up to 4 times with exp backoff (2s, 4s, 8s, 16s = 30s total
            # worst-case before giving up on this step). RateLimitError
            # gets the same treatment since the recovery pattern is
            # identical. Other APIErrors re-raise immediately.
            response = None
            retry_delays = [2, 4, 8, 16]
            # Status codes that warrant retry — 429 RateLimit, 529 Overloaded,
            # 502/503/504 transient gateway / capacity issues. The Anthropic
            # SDK's typed exceptions for these (OverloadedError, RateLimitError)
            # live in `anthropic._exceptions` in some versions and aren't
            # always exposed at the top level — status_code check is the
            # version-agnostic path.
            RETRY_STATUS = {429, 502, 503, 504, 529}
            for attempt in range(len(retry_delays) + 1):
                try:
                    response = self.client.messages.create(
                        model       = self.model,
                        max_tokens  = 4096,
                        system      = system_blocks,
                        tools       = tools,
                        messages    = messages,
                        thinking    = thinking_cfg,
                        output_config = {"effort": self.effort},
                    )
                    break
                except anthropic.APIError as err:
                    status = getattr(err, "status_code", None)
                    if status in RETRY_STATUS and attempt < len(retry_delays):
                        delay = retry_delays[attempt]
                        log.warning(
                            "vision_agent step %d: %s status=%s (attempt %d/%d) — sleeping %ds",
                            step_idx, type(err).__name__, status, attempt + 1,
                            len(retry_delays) + 1, delay,
                        )
                        time.sleep(delay)
                        continue
                    # Non-transient or out of retries — re-raise. Orchestrator
                    # catches typed APIErrors (Authentication, BadRequest, etc).
                    raise

            total_in  += response.usage.input_tokens
            total_out += response.usage.output_tokens
            cache_hits += getattr(response.usage, "cache_read_input_tokens", 0) or 0

            # Append the assistant turn exactly as received so tool_use blocks
            # are preserved when we post the next user (tool_result) turn. The
            # SDK returns pydantic ContentBlock objects on the response side;
            # we need request-side TypedDicts going back in, so dump first.
            #
            # Travis 2026-05-19: Opus 4.7 adaptive thinking with display="omitted"
            # (default) can return responses whose last content block is a
            # thinking block. Anthropic refuses such messages on the next turn
            # with `400: messages.N: The final block in an assistant message
            # cannot be 'thinking'`. Strip trailing thinking blocks before
            # appending so history stays valid for the next request. If the
            # response is thinking-only (degenerate), nudge the loop to retry
            # instead of appending nothing — the API requires non-empty content.
            assistant_content = [
                b.model_dump(mode="json", exclude_unset=True)
                for b in response.content
            ]
            while assistant_content and assistant_content[-1].get("type") == "thinking":
                assistant_content.pop()
            if not assistant_content:
                # Degenerate response — every block was thinking. Skip the
                # append and let the next loop iteration nudge the model.
                continue
            messages.append({"role": "assistant", "content": assistant_content})

            tool_uses = [b for b in response.content if b.type == "tool_use"]
            if not tool_uses:
                # Model ran out of turn without calling a tool. Nudge and retry.
                if response.stop_reason == "end_turn":
                    # No tool call and end_turn — agent gave up. Treat as failure.
                    raise VisionAgentError(
                        f"agent ended turn without calling a tool after {steps} steps "
                        f"(stop_reason={response.stop_reason})"
                    )
                # Otherwise fall through and let the loop continue; another turn
                # might produce a tool call.
                continue

            # Process tool calls sequentially — do NOT parallelize. Each action
            # mutates the page state; the next decision depends on the result.
            tool_results: list[dict] = []
            done_result: Optional[dict] = None

            for tu in tool_uses:
                name  = tu.name
                inp   = tu.input or {}

                if name not in allowed:
                    # Travis 2026-05-19: Opus 4.7 occasionally hallucinates
                    # tool names when frustrated (observed: 'triple_click_workaround').
                    # Hard-raising here aborts the run; soft-fail instead so the
                    # agent gets clear feedback and can retry with a real tool.
                    log.warning("agent called unknown tool %r — soft-failing with allowlist hint", name)
                    steps += 1
                    tool_results.append({
                        "type":         "tool_result",
                        "tool_use_id":  tu.id,
                        "content": (
                            f"error: tool {name!r} does not exist. "
                            f"Use only these tools: {sorted(allowed)}. "
                            f"For example, if you wanted a 'triple_click' or "
                            f"similar workaround, just call click() three times "
                            f"in sequence on the same coordinates."
                        ),
                        "is_error":     True,
                    })
                    continue

                steps += 1
                try:
                    if name == "click":
                        # Travis 2026-05-19: Claude sometimes formats click
                        # tool calls as {"x": "334, 421"} — concatenating
                        # both coords into the x field as a string — instead
                        # of the documented {"x": 334, "y": 421}. Without
                        # defensive parsing, `int("334, 421")` raises and
                        # the agent wastes a step. _coerce_click_xy handles
                        # both the canonical shape and the malformed
                        # concatenation, plus stringy-int inputs.
                        cx, cy = self._coerce_click_xy(inp)
                        output = self._execute_click(page, cx, cy)
                    elif name == "type_text":
                        output = self._execute_type(page, str(inp["text"]))
                    elif name == "press_key":
                        output = self._execute_press_key(page, str(inp["key"]))
                    elif name == "wait_ms":
                        output = self._execute_wait(page, int(inp.get("ms", 200)))
                    elif name == "done":
                        # Claude has returned its structured result.
                        done_result = dict(inp)
                        output = "done received"
                    else:
                        output = f"unknown tool {name!r}"
                except Exception as err:
                    log.warning("tool %s raised: %s", name, err)
                    output = f"error: {err!s}"

                log.debug("step %d: %s(%s) → %s", steps, name, inp, output)
                tool_results.append({
                    "type":         "tool_result",
                    "tool_use_id":  tu.id,
                    "content":      output,
                })

            if done_result is not None:
                return VisionAgentResult(
                    result=done_result, steps=steps,
                    input_tokens=total_in, output_tokens=total_out,
                    cache_hits=cache_hits,
                )

            # For non-done tools, take a fresh screenshot and feed it back as
            # the next user turn (alongside the tool_result blocks).
            next_user_content: list[dict] = list(tool_results)
            next_user_content.append({"type": "text", "text": "Updated screen:"})
            next_user_content.append(self._screenshot_block(page))
            messages.append({"role": "user", "content": next_user_content})

            if steps >= self.max_steps:
                break

        raise MaxStepsExceeded(
            f"agent did not call done() within {self.max_steps} steps "
            f"(tokens in={total_in} out={total_out} cache_hits={cache_hits})"
        )
