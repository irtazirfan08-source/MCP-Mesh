import asyncio
from fastapi.testclient import TestClient

from mcp_mesh.core.gateway import app, router
from mcp_mesh.core.router import MCPToolRouter


def test_router_schema_validation_blocks_invalid_args_without_burning_tokens():
    async def _run():
        local_router = MCPToolRouter()
        local_router.register_tool(
            name="strict_query",
            description="Executes a typed query",
            input_schema={
                "type": "object",
                "properties": {
                    "sql": {"type": "string"},
                    "limit": {"type": "integer"},
                },
                "required": ["sql"],
                "additionalProperties": False,
            },
            handler=lambda sql, limit=10: f"{sql}:{limit}",
            rate_capacity=2.0,
            refill_rate_per_sec=0.1,
        )

        # Missing required 'sql' -> validation_error
        res_missing = await local_router.execute_tool("strict_query", {"limit": 5})
        assert res_missing["isError"] is True
        assert res_missing["error_type"] == "validation_error"
        assert "Missing required parameter: 'sql'" in res_missing["content"][0]["text"]

        # Boolean passed for integer 'limit' -> validation_error
        res_bool = await local_router.execute_tool("strict_query", {"sql": "SELECT 1", "limit": True})
        assert res_bool["isError"] is True
        assert res_bool["error_type"] == "validation_error"

        # Extra undeclared parameter -> validation_error
        res_extra = await local_router.execute_tool("strict_query", {"sql": "SELECT 1", "foo": "bar"})
        assert res_extra["isError"] is True
        assert res_extra["error_type"] == "validation_error"

        # Rate-limit tokens remain untouched (2.0) because validation runs pre-flight
        diag = local_router.get_diagnostics()
        assert diag["tools"]["strict_query"]["available_tokens"] == 2.0

    asyncio.run(_run())


def test_gateway_http_422_and_jsonrpc_32602_on_invalid_schema():
    router.register_tool(
        name="gw_typed_math",
        description="Multiplies an integer by two",
        input_schema={
            "type": "object",
            "properties": {"x": {"type": "integer"}},
            "required": ["x"],
        },
        handler=lambda x: x * 2,
    )

    client = TestClient(app)

    # REST /v1/mcp/tools/call returns HTTP 422 on schema mismatch
    rest_resp = client.post(
        "/v1/mcp/tools/call",
        json={"name": "gw_typed_math", "arguments": {"x": "not_an_int"}},
    )
    assert rest_resp.status_code == 422
    assert "Type mismatch for 'x'" in rest_resp.json()["detail"]

    # JSON-RPC /v1/mcp/rpc returns -32602 (Invalid params) on schema mismatch
    rpc_resp = client.post(
        "/v1/mcp/rpc",
        json={
            "jsonrpc": "2.0",
            "id": 77,
            "method": "tools/call",
            "params": {"name": "gw_typed_math", "arguments": {}},
        },
    )
    assert rpc_resp.status_code == 200
    assert rpc_resp.json()["error"]["code"] == -32602
    assert "Missing required parameter: 'x'" in rpc_resp.json()["error"]["message"]


def test_gateway_runtime_reset_and_unregister_lifecycle():
    def flaky_tool():
        raise RuntimeError("boom")

    router.register_tool(
        name="gw_lifecycle_tool",
        description="Tool used to verify reset and unregister endpoints",
        input_schema={"type": "object", "properties": {}},
        handler=flaky_tool,
        failure_threshold=1,
        recovery_timeout_sec=60.0,
    )

    client = TestClient(app)

    # Trip circuit breaker to OPEN
    fail_resp = client.post("/v1/mcp/tools/call", json={"name": "gw_lifecycle_tool", "arguments": {}})
    assert fail_resp.status_code == 400

    open_resp = client.post("/v1/mcp/tools/call", json={"name": "gw_lifecycle_tool", "arguments": {}})
    assert open_resp.status_code == 503

    # Reset single tool state -> circuit closes & counters clear
    reset_resp = client.post("/v1/mcp/tools/reset", json={"name": "gw_lifecycle_tool"})
    assert reset_resp.status_code == 200
    assert reset_resp.json()["status"] == "reset"
    assert reset_resp.json()["reset_count"] == 1

    diag = client.get("/v1/mcp/diagnostics").json()
    assert diag["tools"]["gw_lifecycle_tool"]["circuit_state"] == "closed"
    assert diag["tools"]["gw_lifecycle_tool"]["total_calls"] == 0

    # Unregister tool dynamically
    del_resp = client.delete("/v1/mcp/tools/gw_lifecycle_tool")
    assert del_resp.status_code == 200
    assert del_resp.json()["status"] == "unregistered"

    # Deleting again -> HTTP 404
    del_again = client.delete("/v1/mcp/tools/gw_lifecycle_tool")
    assert del_again.status_code == 404
