"""Runs with `trials_per_item` above 1: scores, cost, cache, errors and cancellation."""

import asyncio

import pytest
from anvil_worker.config import get_settings
from anvil_worker.db import engine
from anvil_worker.eval_cache import generation_key
from anvil_worker.eval_runner import EvalRunner, summarize
from sqlalchemy import text

from .conftest import requires_services
from .test_eval_runner import _make_dataset, _make_run, _requeue, _results, _run_row

EXACT = [{"name": "exact_match", "config": {}}]


def target(trials: int, **extra) -> dict:
    return {
        "mode": "generate",
        "model": "gpt-4o-mini",
        "prompt": "{{question}}",
        "trials_per_item": trials,
        **extra,
    }


class Flaky:
    """Answers each prompt with the next of its scripted replies. An exception is raised."""

    def __init__(self, replies: dict[str, list]):
        self.replies = {prompt: list(items) for prompt, items in replies.items()}
        self.calls = 0
        self.running = self.most_at_once = 0

    def __call__(self, _name):
        return self

    async def ainvoke(self, prompt):
        self.calls += 1
        reply = self.replies[prompt].pop(0)
        self.running += 1
        self.most_at_once = max(self.most_at_once, self.running)
        await asyncio.sleep(0.01)
        self.running -= 1
        if isinstance(reply, Exception):
            raise reply
        usage = {"input_tokens": 1000, "output_tokens": 500}
        return type("Reply", (), {"content": reply, "usage_metadata": usage})()


def entry(*scores: float) -> dict:
    trials = [{"score": s, "detail": {}} for s in scores]
    return {"score": sum(scores) / len(scores), "detail": {}, "trials": trials}


def test_summary_has_pass_at_k_and_pass_hat_k():
    rows = [
        {"output": {"trials": ["a", "b"]}, "scores": {"g": entry(1.0, 1.0)}},
        {"output": {"trials": ["a", "b"]}, "scores": {"g": entry(0.0, 0.7)}},
        {"output": {"trials": ["a", "b"]}, "scores": {"g": entry(0.0, 0.0)}},
        {"output": {"trials": ["a", "b"]}, "scores": {"g": {"error": "trial 1 of 2: x"}}},
    ]
    grader = summarize(rows, [{"name": "g", "config": {}}])["graders"]["g"]
    assert grader["mean"] == pytest.approx((1.0 + 0.35 + 0.0) / 3)
    assert grader["pass_rate"] == pytest.approx(0.5)  # 3 of the 6 trials
    assert grader["pass_at_k"] == pytest.approx(2 / 3)
    assert grader["pass_hat_k"] == pytest.approx(1 / 3)
    assert (grader["scored_items"], grader["errored_items"]) == (3, 1)

    strict = summarize(rows, [{"name": "g", "config": {"threshold": 0.8}}])["graders"]["g"]
    assert strict["pass_at_k"] == strict["pass_hat_k"] == pytest.approx(1 / 3)


def test_summary_of_single_trials_has_no_new_fields():
    rows = [{"output": {"value": "a"}, "scores": {"g": {"score": 1.0, "detail": {}}}}]
    grader = summarize(rows, [{"name": "g", "config": {}}])["graders"]["g"]
    assert grader["pass_rate"] == 1.0
    assert "pass_at_k" not in grader and "pass_hat_k" not in grader


def test_every_trial_has_its_own_cache_key_and_the_first_keeps_the_old_one():
    args = (target(3), "q0", {"question": "q0"})
    keys = [generation_key(*args, trial) for trial in range(3)]
    assert len(set(keys)) == 3
    assert keys[0] == generation_key(*args)


@requires_services
async def test_trials_are_stored_and_aggregated(project_factory, redis_client):
    project_id = await project_factory()
    dataset_id, _ = await _make_dataset(project_id, n=2)
    models = Flaky({"q0": ["an answer", "no", "an answer"], "q1": ["an answer"] * 3})
    run_id = await _make_run(project_id, dataset_id, graders=EXACT, target=target(3))
    await EvalRunner(redis_client, model_factory=models).execute(run_id)

    assert models.calls == 6
    flaky, steady = sorted(
        await _results(run_id), key=lambda r: r["scores"]["exact_match"]["score"]
    )
    assert sorted(flaky["output"]["trials"]) == ["an answer", "an answer", "no"]
    scores = flaky["scores"]["exact_match"]
    assert scores["score"] == pytest.approx(2 / 3)
    # Each score is stored next to the output it belongs to.
    assert [t["score"] for t in scores["trials"]] == [
        float(output == "an answer") for output in flaky["output"]["trials"]
    ]
    assert steady["scores"]["exact_match"]["score"] == 1.0

    run = await _run_row(run_id)
    assert (run["status"], run["progress"], run["total"]) == ("completed", 2, 2)
    summary = run["summary"]
    assert summary["trials_per_item"] == 3
    grader = summary["graders"]["exact_match"]
    assert grader["mean"] == pytest.approx(5 / 6)
    assert grader["pass_rate"] == pytest.approx(5 / 6)
    assert (grader["pass_at_k"], grader["pass_hat_k"]) == (1.0, 0.5)


@requires_services
async def test_one_trial_gives_the_same_rows_as_no_setting(project_factory, redis_client):
    project_id = await project_factory()
    dataset_id, _ = await _make_dataset(project_id, n=2)
    seen = []
    for trials in (None, 1):
        config = target(1)
        if trials is None:
            del config["trials_per_item"]
        models = Flaky({"q0": ["an answer"], "q1": ["no"]})
        run_id = await _make_run(project_id, dataset_id, graders=EXACT, target=config)
        await EvalRunner(redis_client, model_factory=models).execute(run_id)
        summary = (await _run_row(run_id))["summary"]
        assert "trials_per_item" not in summary
        rows = sorted(await _results(run_id), key=lambda r: str(r["item_id"]))
        seen.append(
            (summary["graders"], [(r["output"], r["scores"], r["cost_usd"]) for r in rows])
        )
    assert seen[0] == seen[1]
    assert {str(output) for output, _, _ in seen[0][1]} == {"{'value': 'an answer'}", "{'value': 'no'}"}


@requires_services
async def test_cost_is_the_sum_of_the_trials(project_factory, redis_client):
    project_id = await project_factory()
    dataset_id, _ = await _make_dataset(project_id, n=1)
    costs = []
    for trials in (1, 4):
        models = Flaky({"q0": ["an answer"] * trials})
        run_id = await _make_run(project_id, dataset_id, graders=EXACT, target=target(trials))
        await EvalRunner(redis_client, model_factory=models).execute(run_id)
        costs.append((await _run_row(run_id))["summary"]["total_cost_usd"])
    assert costs[0] > 0
    assert costs[1] == pytest.approx(4 * costs[0], abs=2e-6)


@requires_services
async def test_cached_trials_keep_their_different_answers(project_factory, redis_client):
    project_id = await project_factory()
    dataset_id, _ = await _make_dataset(project_id, n=1)
    models = Flaky({"q0": ["an answer", "no", "maybe"]})
    outputs = []
    for _ in range(2):
        run_id = await _make_run(
            project_id, dataset_id, graders=EXACT, target=target(3, use_cache=True)
        )
        await EvalRunner(redis_client, model_factory=models).execute(run_id)
        (row,) = await _results(run_id)
        outputs.append(row["output"]["trials"])
    assert models.calls == 3  # the second run called nothing
    assert sorted(outputs[0]) == ["an answer", "maybe", "no"]
    assert outputs[1] == outputs[0]


@requires_services
async def test_a_failed_trial_fails_the_item_and_a_retry_reuses_the_others(
    project_factory, redis_client
):
    project_id = await project_factory()
    dataset_id, _ = await _make_dataset(project_id, n=1)
    models = Flaky({"q0": ["an answer", ValueError("boom"), "an answer", "an answer"]})
    run_id = await _make_run(
        project_id, dataset_id, graders=EXACT, target=target(3, use_cache=True)
    )
    await EvalRunner(redis_client, model_factory=models).execute(run_id)

    (row,) = await _results(run_id)
    assert row["error"].endswith("of 3: ValueError: boom")
    assert row["scores"] is None
    assert row["output"]["trials"].count(None) == 1
    assert row["cost_usd"] > 0  # the two replies were paid for
    summary = (await _run_row(run_id))["summary"]
    assert summary["failed_items"] == 1
    assert summary["graders"]["exact_match"]["mean"] is None

    # What the retry endpoint does to a failed item.
    async with engine.begin() as conn:
        await conn.execute(text("DELETE FROM eval_results WHERE error IS NOT NULL"))
    await _requeue(run_id)
    await EvalRunner(redis_client, model_factory=models).execute(run_id)
    assert models.calls == 4  # only the failed trial is called again
    assert (await _run_row(run_id))["summary"]["graders"]["exact_match"]["pass_hat_k"] == 1.0


class Judge(Flaky):
    """Also judges: an answer of "good" scores 1, and `down` makes judging "bad" fail."""

    down = True

    async def ainvoke(self, prompt):
        if prompt in self.replies:
            return await super().ainvoke(prompt)
        good = "good" in str(prompt)
        if self.down and not good:
            raise RuntimeError("judge exploded")
        raw = type("Raw", (), {"usage_metadata": {"input_tokens": 1000, "output_tokens": 500}})()
        return {"parsed": {"score": float(good), "reasoning": f"good: {good}"}, "raw": raw}


@requires_services
async def test_a_grader_error_in_one_trial_is_an_error_and_can_be_retried(
    project_factory, redis_client
):
    project_id = await project_factory()
    dataset_id, _ = await _make_dataset(project_id, n=1)
    graders = [*EXACT, {"name": "accuracy", "config": {"model": "gpt-4o-mini"}}]
    models = Judge({"q0": ["good", "bad"]})
    run_id = await _make_run(project_id, dataset_id, graders=graders, target=target(2))
    await EvalRunner(redis_client, model_factory=models).execute(run_id)

    (row,) = await _results(run_id)
    assert row["error"] is None
    assert "of 2: " in row["scores"]["accuracy"]["error"]
    assert row["scores"]["exact_match"]["score"] == 0.0
    grader = (await _run_row(run_id))["summary"]["graders"]["accuracy"]
    assert (grader["mean"], grader["errored_items"]) == (None, 1)
    assert "pass_at_k" not in grader

    # What the retry endpoint does to a failed grader.
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE eval_results SET scores = scores - 'accuracy'"))
    await _requeue(run_id)
    models.down = False
    await EvalRunner(redis_client, model_factory=models).execute(run_id)

    assert models.calls == 2  # no new answers
    (after,) = await _results(run_id)
    assert after["output"] == row["output"]
    accuracy = after["scores"]["accuracy"]
    assert accuracy["score"] == 0.5
    assert [t["score"] for t in accuracy["trials"]] == [
        float(output == "good") for output in row["output"]["trials"]
    ]
    reasoning = after["judge_reasoning"]["accuracy"]
    assert reasoning.startswith("Trial 1: ") and "\n\nTrial 2: " in reasoning
    assert after["cost_usd"] > row["cost_usd"]
    grader = (await _run_row(run_id))["summary"]["graders"]["accuracy"]
    assert (grader["pass_at_k"], grader["pass_hat_k"]) == (1.0, 0.0)


@requires_services
@pytest.mark.parametrize("trials", [2, 7])
async def test_trials_stay_within_the_concurrency_limit(project_factory, redis_client, trials):
    limit = get_settings().eval_item_concurrency
    project_id = await project_factory()
    dataset_id, _ = await _make_dataset(project_id, n=4)
    models = Flaky({f"q{i}": ["an answer"] * trials for i in range(4)})
    run_id = await _make_run(project_id, dataset_id, graders=EXACT, target=target(trials))
    await EvalRunner(redis_client, model_factory=models).execute(run_id)
    assert models.calls == 4 * trials
    assert 1 < models.most_at_once <= limit


@requires_services
async def test_cancelling_stops_after_the_current_batch(project_factory, redis_client):
    project_id = await project_factory()
    dataset_id, _ = await _make_dataset(project_id, n=6)
    run_id = await _make_run(project_id, dataset_id, graders=EXACT, target=target(5))

    class CancelOnFirstCall(Flaky):
        async def ainvoke(self, prompt):
            if self.calls == 0:
                async with engine.begin() as conn:
                    await conn.execute(
                        text("UPDATE eval_runs SET status = 'cancelled' WHERE id = :id"),
                        {"id": run_id},
                    )
            return await super().ainvoke(prompt)

    models = CancelOnFirstCall({f"q{i}": ["an answer"] * 5 for i in range(6)})
    await EvalRunner(redis_client, model_factory=models).execute(run_id)
    assert models.calls == 5  # one item, not five
    assert len(await _results(run_id)) == 1


@requires_services
async def test_rescore_mode_ignores_trials(project_factory, redis_client):
    project_id = await project_factory()
    dataset_id, _ = await _make_dataset(project_id, n=1)
    run_id = await _make_run(
        project_id, dataset_id, graders=EXACT, target={"mode": "rescore", "trials_per_item": 3}
    )
    await EvalRunner(redis_client).execute(run_id)
    (row,) = await _results(run_id)
    assert row["output"] == {"value": "an answer"}
    assert "trials" not in row["scores"]["exact_match"]
