"""GET /v1/projects/{id}/overview/cohorts: grouping, metrics, window and tenancy."""

import pytest

from .conftest import requires_services
from .test_read_api import ago, insert_trace

pytestmark = requires_services


def url(project_id: str) -> str:
    return f"/v1/projects/{project_id}/overview/cohorts"


async def cohorts(tenant, **params) -> dict:
    res = await tenant.client.get(url(tenant.project_id), params=params)
    assert res.status_code == 200, res.text
    return res.json()


async def test_each_model_gets_its_own_metrics(tenant):
    for latency in (100, 200, 300):
        await insert_trace(tenant.project_id, model="a", latency_ms=latency, cost=0.01)
    await insert_trace(tenant.project_id, model="b", status="error", latency_ms=900, cost=0.5)

    body = await cohorts(tenant, group_by="model")

    assert body["days"] == 30
    assert body["truncated"] is False
    first, second = body["cohorts"]
    assert first == {
        "cohort": "a",
        "trace_count": 3,
        "error_rate": 0.0,
        "p95_latency_ms": pytest.approx(290),
        "total_cost_usd": pytest.approx(0.03),
    }
    assert (second["cohort"], second["error_rate"], second["p95_latency_ms"]) == ("b", 1.0, 900)


@pytest.mark.parametrize("group_by", ["user_ref", "name"])
async def test_the_other_groupings_work(tenant, group_by):
    await insert_trace(tenant.project_id, **{group_by: "x"})
    await insert_trace(tenant.project_id, **{group_by: "x"})
    await insert_trace(tenant.project_id, **{group_by: "y"})

    body = await cohorts(tenant, group_by=group_by)

    assert [(c["cohort"], c["trace_count"]) for c in body["cohorts"]] == [("x", 2), ("y", 1)]


async def test_missing_values_form_one_cohort(tenant):
    await insert_trace(tenant.project_id, model=None, latency_ms=None, cost=None)

    [cohort] = (await cohorts(tenant, group_by="model"))["cohorts"]

    assert cohort["cohort"] is None
    assert cohort["p95_latency_ms"] is None
    assert cohort["total_cost_usd"] == 0


async def test_days_limits_the_window(tenant):
    await insert_trace(tenant.project_id, name="new")
    await insert_trace(tenant.project_id, name="old", started_at=ago(days=10))

    body = await cohorts(tenant, group_by="name", days=7)

    assert [c["cohort"] for c in body["cohorts"]] == ["new"]


async def test_limit_keeps_the_busiest_cohorts_and_says_so(tenant):
    for name in ("b", "b", "c", "a"):
        await insert_trace(tenant.project_id, name=name)

    body = await cohorts(tenant, group_by="name", limit=2)

    assert [c["cohort"] for c in body["cohorts"]] == ["b", "a"]
    assert body["truncated"] is True


@pytest.mark.parametrize(
    "params",
    [{}, {"group_by": "status"}, {"group_by": "name", "days": 0}, {"group_by": "name", "limit": 0}],
)
async def test_bad_parameters_are_422(tenant, params):
    res = await tenant.client.get(url(tenant.project_id), params=params)

    assert res.status_code == 422


async def test_another_tenant_gets_404(tenant_factory):
    mine = await tenant_factory("Mine")
    other = await tenant_factory("Other")
    await insert_trace(mine.project_id)

    res = await other.client.get(url(mine.project_id), params={"group_by": "model"})

    assert res.status_code == 404
    assert (await cohorts(other, group_by="model"))["cohorts"] == []


async def test_a_session_is_required(client, tenant):
    res = await client.get(url(tenant.project_id), params={"group_by": "model"})

    assert res.status_code == 401
