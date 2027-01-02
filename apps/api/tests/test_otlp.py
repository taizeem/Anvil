"""POST /v1/ingest/otlp: mapping, limits and tenancy."""

import json
import time
import uuid

import pytest
from anvil_api.config import get_settings
from anvil_api.redis_client import get_redis
from anvil_api.streams import TRACES_STREAM

from .conftest import requires_services

pytestmark = requires_services

URL = "/v1/ingest/otlp"


def attr(key: str, **value) -> dict:
    return {"key": key, "value": value}


def make_export(**resource) -> dict:
    now = time.time_ns()
    trace_id = uuid.uuid4().hex
    root = {
        "traceId": trace_id,
        "spanId": "1111111111111111",
        "name": "rag query",
        "startTimeUnixNano": str(now),
        "endTimeUnixNano": str(now + 2_000_000_000),
    }
    llm = {
        **root,
        "spanId": "2222222222222222",
        "parentSpanId": root["spanId"],
        "name": "chat",
        "endTimeUnixNano": str(now + 1_000_000_000),
        "attributes": [
            attr("gen_ai.operation.name", stringValue="chat"),
            attr("gen_ai.request.model", stringValue="gpt-4o-mini"),
            attr("gen_ai.usage.input_tokens", intValue="100"),
            attr("gen_ai.usage.output_tokens", intValue="50"),
            attr("gen_ai.input.messages", stringValue='[{"role": "user"}]'),
        ],
    }
    return {
        "resourceSpans": [
            {
                "resource": {"attributes": [attr(k, stringValue=v) for k, v in resource.items()]},
                "scopeSpans": [{"spans": [root, llm]}],
            }
        ]
    }


async def queued() -> list[dict]:
    entries = await get_redis().xrange(TRACES_STREAM)
    return [json.loads(fields["payload"]) for _id, fields in entries]


async def test_spans_are_mapped_and_queued(client, tenant):
    export = make_export(**{"service.name": "rag"})
    res = await client.post(URL, json=export, headers=tenant.headers)

    assert res.status_code == 200
    [trace] = await queued()
    assert trace["name"] == "rag query"
    assert trace["model"] == "gpt-4o-mini"
    root, llm = trace["spans"]
    assert llm["parent_span_id"] == root["id"]
    assert llm["type"] == "llm"
    assert (llm["tokens_in"], llm["tokens_out"]) == (100, 50)
    assert llm["input"] == [{"role": "user"}]
    assert llm["attributes"]["model"] == "gpt-4o-mini"
    assert llm["attributes"]["service.name"] == "rag"


async def test_project_id_comes_from_the_key(client, tenant_factory):
    mine = await tenant_factory("Mine")
    other = await tenant_factory("Other")

    export = make_export(project_id=other.project_id)
    export["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["attributes"] = [
        attr("project_id", stringValue=other.project_id)
    ]
    assert (await client.post(URL, json=export, headers=mine.headers)).status_code == 200
    [trace] = await queued()
    assert trace["project_id"] == mine.project_id


@pytest.mark.parametrize(
    "payload",
    [
        {},
        [],
        {"resourceSpans": 1},
        {"resourceSpans": [{"scopeSpans": [{"spans": [{"traceId": "xyz"}]}]}]},
    ],
)
async def test_invalid_payload_is_422(client, tenant, payload):
    res = await client.post(URL, json=payload, headers=tenant.headers)
    assert res.status_code == 422
    assert res.json()["error"]["code"] == "invalid_payload"
    assert await queued() == []


async def test_requires_an_api_key(client):
    assert (await client.post(URL, json=make_export())).status_code == 401


async def test_body_size_limit(client, tenant, monkeypatch):
    monkeypatch.setattr(get_settings(), "ingest_max_body_bytes", 10)
    res = await client.post(URL, json=make_export(), headers=tenant.headers)
    assert res.status_code == 413


async def test_rate_limit(client, tenant, monkeypatch):
    monkeypatch.setattr(get_settings(), "ingest_rate_limit_rpm", 0)
    res = await client.post(URL, json=make_export(), headers=tenant.headers)
    assert res.status_code == 429
    assert res.json()["error"]["code"] == "rate_limited"


async def test_backpressure(client, tenant, monkeypatch):
    await client.post(URL, json=make_export(), headers=tenant.headers)
    monkeypatch.setattr(get_settings(), "ingest_high_water", 0)
    res = await client.post(URL, json=make_export(), headers=tenant.headers)
    assert res.status_code == 429
    assert res.json()["error"]["code"] == "backpressure"


async def export_one(client, tenant, attributes: list) -> dict:
    """Posts one root span with `attributes` and returns it as queued."""
    export = make_export()
    spans = export["resourceSpans"][0]["scopeSpans"][0]["spans"]
    del spans[1]
    spans[0]["attributes"] = attributes
    res = await client.post(URL, json=export, headers=tenant.headers)
    assert res.status_code == 200, res.text
    [trace] = await queued()
    [span] = trace["spans"]
    return span


async def test_openinference_model_and_token_counts_are_mapped(client, tenant):
    span = await export_one(
        client,
        tenant,
        [
            attr("llm.model_name", stringValue="gpt-4o-mini"),
            attr("llm.token_count.prompt", intValue="12"),
            attr("llm.token_count.completion", intValue="7"),
        ],
    )

    assert span["type"] == "llm"
    assert (span["tokens_in"], span["tokens_out"]) == (12, 7)
    assert span["attributes"]["model"] == "gpt-4o-mini"


@pytest.mark.parametrize(
    ("key", "kind", "span_type"),
    [
        ("openinference.span.kind", "LLM", "llm"),
        ("openinference.span.kind", "RETRIEVER", "retrieval"),
        ("openinference.span.kind", "AGENT", "chain"),
        ("openinference.span.kind", "GUARDRAIL", "custom"),
        ("traceloop.span.kind", "workflow", "chain"),
        ("traceloop.span.kind", "tool", "tool"),
    ],
)
async def test_framework_span_kinds_are_mapped(client, tenant, key, kind, span_type):
    span = await export_one(client, tenant, [attr(key, stringValue=kind)])

    assert span["type"] == span_type


async def test_openllmetry_entity_input_and_output_are_mapped(client, tenant):
    span = await export_one(
        client,
        tenant,
        [
            attr("traceloop.entity.input", stringValue='{"question": "q"}'),
            attr("traceloop.entity.output", stringValue="answer"),
        ],
    )

    assert span["input"] == {"question": "q"}
    assert span["output"] == "answer"


async def test_flattened_retrieval_documents_become_chunks(client, tenant):
    span = await export_one(
        client,
        tenant,
        [
            attr("openinference.span.kind", stringValue="RETRIEVER"),
            attr("retrieval.documents.10.document.content", stringValue="second"),
            attr("retrieval.documents.2.document.content", stringValue="first"),
            attr("retrieval.documents.2.document.id", stringValue="doc-1"),
            attr("retrieval.documents.2.document.score", doubleValue=0.9),
            attr("retrieval.documents.2.document.metadata", stringValue='{"page": 3}'),
            attr("output.value", stringValue="raw"),
        ],
    )

    assert span["output"] == [
        {"text": "first", "metadata": {"page": 3, "id": "doc-1", "score": 0.9}},
        {"text": "second", "metadata": {}},
    ]
    assert span["attributes"]["output.value"] == "raw"
    assert not [key for key in span["attributes"] if key.startswith("retrieval.")]


async def test_retrieval_documents_sent_as_json_become_chunks(client, tenant):
    documents = '[{"document.content": "text", "document.id": "a"}]'
    span = await export_one(client, tenant, [attr("retrieval.documents", stringValue=documents)])

    assert span["output"] == [{"text": "text", "metadata": {"id": "a"}}]
