import json
from fastapi.testclient import TestClient

from mcp_mesh.core.gateway import app, router


def test_api_key_auth_enforced_when_configured(monkeypatch):
    monkeypatch.setenv("MCP_MESH_API_KEY", "mesh-secret-token-2026")
    client = TestClient(app)

    # /health stays open for container/load-balancer probes and reports auth_enabled=True
    health_resp = client.get("/health")
    assert health_resp.status_code == 200
    assert health_resp.json()["auth_enabled"] is True

    # Missing API key -> HTTP 401 on /v1/mcp/*
    unauth_resp = client.get("/v1/mcp/tools")
    assert unauth_resp.status_code == 401

    # Wrong API key -> HTTP 401
    wrong_resp = client.get("/v1/mcp/tools", headers={"X-API-Key": "wrong-key"})
    assert wrong_resp.status_code == 401

    # Valid X-API-Key header -> HTTP 200
    valid_x_key = client.get("/v1/mcp/tools", headers={"X-API-Key": "mesh-secret-token-2026"})
    assert valid_x_key.status_code == 200

    # Valid Authorization: Bearer header -> HTTP 200
    valid_bearer = client.post(
        "/v1/mcp/rpc",
        headers={"Authorization": "Bearer mesh-secret-token-2026"},
        json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
    )
    assert valid_bearer.status_code == 200
    assert valid_bearer.json()["result"] == {}


def test_sse_telemetry_stream_emits_live_snapshots():
    router.register_tool(
        name="stream_probe_tool",
        description="Tool used to verify SSE telemetry frames",
        input_schema={"type": "object", "properties": {}},
        handler=lambda: "pong",
    )

    client = TestClient(app)
    client.post("/v1/mcp/tools/call", json={"name": "stream_probe_tool", "arguments": {}})

    stream_resp = client.get("/v1/mcp/stream?interval_sec=0.05&max_events=2")
    assert stream_resp.status_code == 200
    assert "text/event-stream" in stream_resp.headers["content-type"]

    data_lines = [
        line[len("data: "):]
        for line in stream_resp.text.splitlines()
        if line.startswith("data: ")
    ]
    assert len(data_lines) == 2

    first_frame = json.loads(data_lines[0])
    assert first_frame["version"] == "1.7.0"
    assert "timestamp" in first_frame
    assert "stream_probe_tool" in first_frame["tools"]
    assert first_frame["tools"]["stream_probe_tool"]["circuit_state"] == "closed"


def test_sse_telemetry_stream_requires_auth_when_key_set(monkeypatch):
    monkeypatch.setenv("MCP_MESH_API_KEY", "stream-key-99")
    client = TestClient(app)

    blocked = client.get("/v1/mcp/stream?max_events=1")
    assert blocked.status_code == 401

    allowed = client.get(
        "/v1/mcp/stream?interval_sec=0.05&max_events=1",
        headers={"X-API-Key": "stream-key-99"},
    )
    assert allowed.status_code == 200
    assert "event: telemetry" in allowed.text
