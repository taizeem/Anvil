"""Tokens spent on judge calls, kept whether or not grading succeeds.

A grader that raises or times out returns no result, but the provider still
bills the calls it answered. Each call is recorded as soon as its reply arrives.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, NamedTuple

from .registry import resolve_price


class JudgeCall(NamedTuple):
    model: str | None
    # None when the reply carried no usage metadata.
    tokens_in: int | None
    tokens_out: int | None


_calls: ContextVar[list[JudgeCall] | None] = ContextVar("judge_calls", default=None)


@contextmanager
def collect_judge_usage() -> Iterator[list[JudgeCall]]:
    """Collect the calls made inside the block, including by tasks it starts."""
    calls: list[JudgeCall] = []
    token = _calls.set(calls)
    try:
        yield calls
    finally:
        _calls.reset(token)


def record_judge_call(model: str | None, reply: Any) -> None:
    """Record one answered call, with its usage if an `include_raw` reply has any."""
    calls = _calls.get()
    if calls is None:
        return
    raw = reply.get("raw") if isinstance(reply, dict) else None
    usage = getattr(raw, "usage_metadata", None) or {}
    calls.append(JudgeCall(model, usage.get("input_tokens"), usage.get("output_tokens")))


def has_unknown_usage(calls: list[JudgeCall]) -> bool:
    return any(c.tokens_in is None or c.tokens_out is None for c in calls)


def judge_cost(calls: list[JudgeCall], result: Any = None) -> float | None:
    """USD for one grader, or None when it is unknown.

    Falls back to the tokens on `result` for plugin judges, which call their
    model themselves and record nothing.
    """
    tokens_in = getattr(result, "tokens_in", None)
    tokens_out = getattr(result, "tokens_out", None)
    if not calls and tokens_in is not None and tokens_out is not None:
        calls = [JudgeCall(result.model, tokens_in, tokens_out)]

    # Calls without usage add nothing here. Use `has_unknown_usage` to spot them.
    calls = [c for c in calls if c.tokens_in is not None and c.tokens_out is not None]
    total = 0.0
    for call in calls:
        price = resolve_price(call.model)
        if price is None:
            return None
        total += (call.tokens_in * price[0] + call.tokens_out * price[1]) / 1_000_000
    return total if calls else None
