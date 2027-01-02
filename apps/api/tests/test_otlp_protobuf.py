"""POST /v1/ingest/otlp with protobuf bodies: same result as JSON, and clean errors."""

import base64
import copy

import pytest
from anvil_api.config import get_settings
from anvil_api.services.otlp import otlp_to_traces, protobuf_to_payload
from google.protobuf.json_format import ParseDict
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
    ExportTraceServiceResponse,
)

from .conftest import requires_services
from .test_otlp import URL, attr, make_export, queued

PROTOBUF = "application/x-protobuf"


def encode(export: dict) -> bytes:
    """The protobuf encoding of an OTLP/JSON export."""
    export = copy.deepcopy(export)
    for resource_spans in export["resourceSpans"]:
        for scope in resource_spans["scopeSpans"]:
            for span in scope["spans"]:
                for key in ("traceId", "spanId", "parentSpanId"):
                    if key in span:
                        span[key] = base64.b64encode(bytes.fromhex(span[key])).decode()
    return ParseDict(export, ExportTraceServiceRequest()).SerializeToString()


def post(client, tenant, body: bytes, content_type: str = PROTOBUF):
    return client.post(
        URL, content=body, headers={**tenant.headers, "Content-Type": content_type}
    )


def test_protobuf_and_json_give_the_same_traces():
    export = make_export(**{"service.name": "rag"})
    _root, llm = export["resourceSpans"][0]["scopeSpans"][0]["spans"]
    llm["status"] = {"code": 2, "message": "rate limited"}
    llm["attributes"] += [
        attr("empty", stringValue=""),
        attr("zero", intValue="0"),
        attr("big", intValue=str(2**63 - 1)),
        attr("temperature", doubleValue=0.25),
        attr("stream", boolValue=False),
        attr("stop", arrayValue={"values": [{"stringValue": "a"}, {"intValue": "1"}]}),
        attr("nested", kvlistValue={"values": [attr("k", stringValue="v")]}),
    ]

    traces = otlp_to_traces(protobuf_to_payload(encode(export)))
    assert traces == otlp_to_traces(export)
    _root, span = traces[0]["spans"]
    assert (span["status"], span["error"]) == ("error", "rate limited")
    assert span["attributes"]["zero"] == 0
    assert span["attributes"]["big"] == 2**63 - 1
    assert span["attributes"]["stream"] is False
    assert span["attributes"]["stop"] == ["a", 1]
    assert span["attributes"]["nested"] == {"k": "v"}


@requires_services
@pytest.mark.parametrize("content_type", [PROTOBUF, "Application/X-Protobuf; charset=utf-8"])
async def test_protobuf_spans_are_queued(client, tenant, content_type):
    export = make_export()
    res = await post(client, tenant, encode(export), content_type)

    assert res.status_code == 200
    assert res.headers["content-type"] == PROTOBUF
    assert ExportTraceServiceResponse.FromString(res.content) == ExportTraceServiceResponse()
    [trace] = await queued()
    assert trace["id"].replace("-", "") == (
        export["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["traceId"]
    )
    assert trace["project_id"] == tenant.project_id
    assert trace["model"] == "gpt-4o-mini"
    assert [span["name"] for span in trace["spans"]] == ["rag query", "chat"]


@requires_services
async def test_an_empty_protobuf_export_is_accepted(client, tenant):
    res = await post(client, tenant, b"")
    assert res.status_code == 200
    assert await queued() == []


@requires_services
@pytest.mark.parametrize("body", [b"\xff\xff", b'{"resourceSpans": []}', encode(make_export())[:-5]])
async def test_undecodable_protobuf_is_400(client, tenant, body):
    res = await post(client, tenant, body)
    assert res.status_code == 400
    assert res.json()["error"]["code"] == "invalid_protobuf"
    assert await queued() == []


@requires_services
@pytest.mark.parametrize("trace_id", ["", "00" * 16, "ab" * 8])
async def test_a_bad_trace_id_is_422(client, tenant, trace_id):
    export = make_export()
    export["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["traceId"] = trace_id
    res = await post(client, tenant, encode(export))
    assert res.status_code == 422
    assert res.json()["error"]["code"] == "invalid_payload"
    assert await queued() == []


@requires_services
async def test_limits_and_auth_apply_to_protobuf(client, tenant, monkeypatch):
    body = encode(make_export())
    res = await client.post(URL, content=body, headers={"Content-Type": PROTOBUF})
    assert res.status_code == 401

    with monkeypatch.context() as patch:
        patch.setattr(get_settings(), "ingest_max_body_bytes", 10)
        assert (await post(client, tenant, body)).status_code == 413
    monkeypatch.setattr(get_settings(), "ingest_rate_limit_rpm", 0)
    res = await post(client, tenant, body)
    assert res.status_code == 429
    assert res.json()["error"]["code"] == "rate_limited"


@requires_services
async def test_the_trace_endpoint_still_reads_only_json(client, tenant):
    res = await client.post(
        "/v1/ingest/traces",
        content=encode(make_export()),
        headers={**tenant.headers, "Content-Type": PROTOBUF},
    )
    assert res.status_code == 400
    assert res.json()["error"]["code"] == "invalid_json"
