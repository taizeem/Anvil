"""Monitor score reasoning and cost migration (issue #280)."""

import uuid

from .conftest import requires_services
from .test_migration_api_keys import alembic, migration_db  # noqa: F401

pytestmark = requires_services


async def test_existing_scores_are_unknown_not_zero(migration_db):  # noqa: F811
    conn = migration_db
    alembic("upgrade", "0012")

    org_id, project_id, monitor_id, trace_id = (uuid.uuid4() for _ in range(4))
    await conn.execute("INSERT INTO organizations (id, name) VALUES ($1, 'Acme')", org_id)
    await conn.execute(
        "INSERT INTO projects (id, org_id, name, slug) VALUES ($1, $2, 'P', 'p')",
        project_id,
        org_id,
    )
    await conn.execute(
        "INSERT INTO monitor_configs (id, project_id, name) VALUES ($1, $2, 'quality')",
        monitor_id,
        project_id,
    )
    await conn.execute(
        "INSERT INTO traces (id, project_id, name, started_at) VALUES ($1, $2, 't', now())",
        trace_id,
        project_id,
    )
    await conn.execute(
        "INSERT INTO monitor_scores (id, monitor_id, trace_id) VALUES ($1, $2, $3)",
        uuid.uuid4(),
        monitor_id,
        trace_id,
    )

    alembic("upgrade", "0013")
    row = await conn.fetchrow("SELECT judge_reasoning, cost_usd FROM monitor_scores")
    assert dict(row) == {"judge_reasoning": None, "cost_usd": None}

    alembic("downgrade", "0012")
    columns = await conn.fetchrow("SELECT * FROM monitor_scores")
    assert "cost_usd" not in dict(columns)
