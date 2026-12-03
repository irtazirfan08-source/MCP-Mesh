import json
from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx

from mcp_mesh.core.gateway import app, router


def test_lifespan_auto_registers_builtin_tools_when_enabled(monkeypatch):
    monkeypatch.setenv("MCP_MESH_LOAD_DEMO_TOOLS", "true")

    try:
        with TestClient(app) as client:
            tools_resp = client.get("/v1/mcp/tools")
            assert tools_resp.status_code == 200
            tool_names = [t["name"] for t in tools_resp.json()["tools"]]
            assert "sql_query" in tool_names
            assert "code_sandbox" in tool_names

            # Execute auto-registered sql_query tool
            sql_resp = client.post(
                "/v1/mcp/tools/call",
                json={"name": "sql_query", "arguments": {"query": "SELECT 1", "limit": 3}},
            )
            assert sql_resp.status_code == 200
            assert "Returned 3 rows" in sql_resp.json()["content"][0]["text"]

            # Execute auto-registered code_sandbox tool
            box_resp = client.post(
                "/v1/mcp/tools/call",
                json={"name": "code_sandbox", "arguments": {"code": "print(42)"}},
            )
            assert box_resp.status_code == 200
            assert "print(42)" in box_resp.json()["content"][0]["text"]

            # Schema validation blocks wrong argument type with HTTP 422
            bad_resp = client.post(
                "/v1/mcp/tools/call",
                json={"name": "sql_query", "arguments": {"query": "SELECT 1", "limit": "three"}},
            )
            assert bad_resp.status_code == 422
    finally:
        router.unregister_tool("sql_query")
        router.unregister_tool("code_sandbox")


def test_lifespan_auto_federates_upstream_nodes_from_env(monkeypatch):
    upstream = FastAPI()

    @upstream.get("/v1/mcp/tools")
    def upstream_tools():
        return {
            "tools": [
                {
                    "name": "edge_ping",
                    "description": "Checks edge node liveness",
                    "inputSchema": {"type": "object", "properties": {}},
                }
            ]
        }

    @upstream.post("/v1/mcp/tools/call")
    def upstream_call(payload: dict):
        return {"isError": False, "content": [{"type": "text", "text": "edge-alive"}]}

    original_transport = router.http_transport
    router.http_transport = httpx.ASGITransport(app=upstream)
    monkeypatch.setenv(
        "MCP_MESH_UPSTREAM_NODES",
        json.dumps([{"namespace": "edge", "base_url": "http://edge-worker.local"}]),
    )

    try:
        with TestClient(app) as client:
            health = client.get("/health").json()
            assert health["federated_nodes_count"] >= 1

            call_resp = client.post(
                "/v1/mcp/tools/call",
                json={"name": "edge.edge_ping", "arguments": {}},
            )
            assert call_resp.status_code == 200
            assert call_resp.json()["content"][0]["text"] == "edge-alive"
    finally:
        router.unregister_upstream_node("edge")
        router.http_transport = original_transport