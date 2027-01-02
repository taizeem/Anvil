"""`trials_per_item` on POST /v1/eval-runs: validation, limits and what is stored."""

import pytest
from anvil_api.config import get_settings

from .conftest import requires_services
from .test_datasets import make_dataset_with_items

pytestmark = requires_services


def create(tenant, dataset: dict, **fields):
    body = {
        "dataset_id": dataset["id"],
        "name": "run",
        "target": {"mode": "generate", "model": "gpt-4o-mini"},
        "graders": [{"name": "exact_match", "config": {}}],
        **fields,
    }
    return tenant.client.post("/v1/eval-runs", json=body)


async def test_trials_are_passed_to_the_worker(tenant):
    res = await create(tenant, await make_dataset_with_items(tenant, n=2), trials_per_item=3)
    assert res.status_code == 201, res.text
    assert res.json()["target_config"]["trials_per_item"] == 3
    assert res.json()["total"] == 2  # progress counts items


@pytest.mark.parametrize("fields", [{}, {"trials_per_item": 1}])
async def test_a_single_trial_is_not_stored(tenant, fields):
    res = await create(tenant, await make_dataset_with_items(tenant, n=2), **fields)
    assert res.status_code == 201, res.text
    assert "trials_per_item" not in res.json()["target_config"]


@pytest.mark.parametrize("trials", [0, -1, 11, 1.5, None])
async def test_trials_must_be_between_1_and_10(tenant, trials):
    res = await create(tenant, await make_dataset_with_items(tenant, n=2), trials_per_item=trials)
    assert res.status_code == 422
    assert set(res.json()["error"]) >= {"code", "message"}


async def test_rescore_mode_refuses_trials(tenant):
    dataset = await make_dataset_with_items(tenant, n=2)
    res = await create(tenant, dataset, target={"mode": "rescore"}, trials_per_item=2)
    assert res.status_code == 422
    res = await create(tenant, dataset, target={"mode": "rescore"}, trials_per_item=1)
    assert res.status_code == 201, res.text


async def test_the_item_limit_counts_trials(tenant, monkeypatch):
    dataset = await make_dataset_with_items(tenant, n=2)
    monkeypatch.setattr(get_settings(), "max_eval_items", 6)
    assert (await create(tenant, dataset, trials_per_item=3)).status_code == 201
    res = await create(tenant, dataset, trials_per_item=4)
    assert res.status_code == 400
    error = res.json()["error"]
    assert error["code"] == "too_many_trials"
    assert "2 items with 4 trials each are 8 generations" in error["message"]


async def test_another_tenants_dataset_is_404(tenant_factory):
    mine, other = await tenant_factory("Mine"), await tenant_factory("Other")
    res = await create(other, await make_dataset_with_items(mine), trials_per_item=2)
    assert res.status_code == 404
