"""Monitor scores keep judge reasoning and cost."""

import asyncio
import uuid
from types import SimpleNamespace

import pytest
from anvil_worker.sampler import score_trace


class Judge:
    def __init__(self, parsed):
        self.parsed = parsed

    async def ainvoke(self, _prompt):
        usage = {"input_tokens": 1000, "output_tokens": 100}
        return {"raw": SimpleNamespace(usage_metadata=usage), "parsed": self.parsed}


def score(parsed, model="claude-sonnet-5"):
    monitor = {
        "id": uuid.uuid4(),
        "grader_config": {"graders": [{"name": "tone", "config": {"model": model}}]},
    }
    trace = {"id": uuid.uuid4(), "input": "q", "output": "a"}
    return asyncio.run(score_trace(monitor, trace, lambda _name: Judge(parsed)))


def test_reasoning_and_cost_are_kept():
    row = score({"score": 0.2, "reasoning": "rude"})
    assert row["judge_reasoning"] == {"tone": "rude"}
    assert row["cost_usd"] > 0


def test_a_failed_judge_call_still_costs():
    row = score(None)
    assert "error" in row["scores"]["tone"]
    assert row["cost_usd"] > 0


@pytest.mark.parametrize("parsed", [{"score": 1.0, "reasoning": "ok"}, None])
def test_unpriced_model_is_unknown_not_zero(parsed):
    assert score(parsed, model="no-such-model")["cost_usd"] is None


class NoUsage:
    def __init__(self, parsed):
        self.parsed = parsed

    async def ainvoke(self, _prompt):
        return {"raw": SimpleNamespace(usage_metadata=None), "parsed": self.parsed}


@pytest.mark.parametrize("parsed", [{"score": 1.0, "reasoning": "ok"}, None])
def test_a_reply_without_usage_makes_the_sample_cost_unknown(parsed):
    # The first grader is priced, so a partial sum would be the tempting mistake.
    priced = Judge({"score": 1.0, "reasoning": "ok"})
    models = {"claude-sonnet-5": priced, "claude-haiku-4-5": NoUsage(parsed)}
    monitor = {
        "id": uuid.uuid4(),
        "grader_config": {
            "graders": [
                {"name": "tone", "config": {"model": "claude-sonnet-5"}},
                {"name": "custom", "config": {"model": "claude-haiku-4-5", "rubric": "polite"}},
            ]
        },
    }
    trace = {"id": uuid.uuid4(), "input": "q", "output": "a"}

    row = asyncio.run(score_trace(monitor, trace, models.__getitem__))

    assert row["cost_usd"] is None
