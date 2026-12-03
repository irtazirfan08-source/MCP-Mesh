from fastapi import FastAPI, Header, HTTPException
from fastapi.testclient import TestClient
import httpx

from mcp_mesh.core.gateway import app, router


def _build_mock_upstream_app() -> FastAPI:
    upstream = FastAPI()

    @upstream.get("/v1/mcp/tools")
    def upstream_tools(x_api_key: str = Header(default="")):
        if x_api_key != "upstream-secret-77":
            raise HTTPException(status_code=401, detail="Unauthorized upstream")
        return {
            "tools": [
                {
                    "name": "revenue_sum",
                    "description": "Computes regional revenue total",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "region": {"type": "string"},
                            "months": {"type": "integer"},
                        },
                        "required": ["region", "months"],
                    },
                },
                {
                    "name": "failing_report",
                    "description": "Simulates an upstream 500 failure",
                    "inputSchema": {"type": "object", "properties": {}},
                },
            ]
        }

    @upstream.post("/v1/mcp/tools/call")
    def upstream_call(payload: dict, x_api_key: str = Header(default="")):
        if x_api_key != "upstream-secret-77":
            raise HTTPException(status_code=401, detail="Unauthorized upstream")
        name = payload.get("name")
        args = payload.get("arguments") or {}
        if name == "revenue_sum":
            total = args["months"] * 12500
            return {
                "isError": False,
                "content": [{"type": "text", "text": f"{args['region']}:{total}"}],
            }
        raise HTTPException(status_code=500, detail="Upstream database offline")

    return upstream


def test_federate_upstream_node_discovers_and_executes_namespaced_tools():
    upstream_app = _build_mock_upstream_app()
    original_transport = router.http_transport
    router.http_transport = httpx.ASGITransport(app=upstream_app)

    try:
        client = TestClient(app)

        reg_resp = client.post(
            "/v1/mcp/nodes/register",
            json={
                "namespace": "analytics",
                "base_url": "http://upstream-analytics.local",
                "api_key": "upstream-secret-77",
            },
        )
        assert reg_resp.status_code == 200
        node_info = reg_resp.json()["node"]
        assert node_info["namespace"] == "analytics"
        assert node_info["tools_count"] == 2
        assert "analytics.revenue_sum" in node_info["registered_tools"]

        # Verify /v1/mcp/nodes lists the registered node
        nodes_resp = client.get("/v1/mcp/nodes")
        assert nodes_resp.status_code == 200
        assert any(n["namespace"] == "analytics" for n in nodes_resp.json()["nodes"])

        # Pre-flight JSON Schema validation still guards federated tools (HTTP 422)
        bad_args = client.post(
            "/v1/mcp/tools/call",
            json={"name": "analytics.revenue_sum", "arguments": {"region": "Dhaka"}},
        )
        assert bad_args.status_code == 422

        # Execute federated tool via REST /v1/mcp/tools/call
        call_resp = client.post(
            "/v1/mcp/tools/call",
            json={
                "name": "analytics.revenue_sum",
                "arguments": {"region": "Dhaka", "months": 3},
            },
        )
        assert call_resp.status_code == 200
        assert call_resp.json()["content"][0]["text"] == "Dhaka:37500"

        # Execute federated tool via JSON-RPC /v1/mcp/rpc
        rpc_resp = client.post(
            "/v1/mcp/rpc",
            json={
                "jsonrpc": "2.0",
                "id": 303,
                "method": "tools/call",
                "params": {
                    "name": "analytics.revenue_sum",
                    "arguments": {"region": "Chattogram", "months": 2},
                },
            },
        )
        assert rpc_resp.status_code == 200
        assert rpc_resp.json()["result"]["content"][0]["text"] == "Chattogram:25000"
    finally:
        router.unregister_upstream_node("analytics")
        router.http_transport = original_transport


def test_federated_upstream_failures_trip_local_circuit_breaker():
    upstream_app = _build_mock_upstream_app()
    original_transport = router.http_transport
    router.http_transport = httpx.ASGITransport(app=upstream_app)

    try:
        client = TestClient(app)
        client.post(
            "/v1/mcp/nodes/register",
            json={
                "namespace": "flaky_node",
                "base_url": "http://flaky.local",
                "api_key": "upstream-secret-77",
            },
        )

        # Default failure_threshold is 3 -> 3 upstream 500s trip the local circuit breaker
        for _ in range(3):
            err_resp = client.post(
                "/v1/mcp/tools/call",
                json={"name": "flaky_node.failing_report", "arguments": {}},
            )
            assert err_resp.status_code == 400

        # 4th call is immediately short-circuited with HTTP 503
        open_resp = client.post(
            "/v1/mcp/tools/call",
            json={"name": "flaky_node.failing_report", "arguments": {}},
        )
        assert open_resp.status_code == 503
    finally:
        router.unregister_upstream_node("flaky_node")
        router.http_transport = original_transport


def test_unregister_federated_node_removes_namespaced_tools():
    upstream_app = _build_mock_upstream_app()
    original_transport = router.http_transport
    router.http_transport = httpx.ASGITransport(app=upstream_app)

    try:
        client = TestClient(app)
        client.post(
            "/v1/mcp/nodes/register",
            json={
                "namespace": "temp_node",
                "base_url": "http://temp.local",
                "api_key": "upstream-secret-77",
            },
        )

        del_resp = client.delete("/v1/mcp/nodes/temp_node")
        assert del_resp.status_code == 200
        assert del_resp.json()["status"] == "unregistered"

        tool_names = [t["name"] for t in client.get("/v1/mcp/tools").json()["tools"]]
        assert "temp_node.revenue_sum" not in tool_names

        # Second delete returns HTTP 404
        assert client.delete("/v1/mcp/nodes/temp_node").status_code == 404
    finally:
        router.http_transport = original_transport
