"""
MCP-Mesh FastAPI Gateway
Exposes standardized REST, JSON-RPC 2.0, federation, and SSE telemetry endpoints for agent
tool discovery, schema-validated single & batch RPC execution, and runtime lifecycle controls.
"""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import hmac
import json
import logging
import os
from typing import Any, Dict, List, Optional, Union
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
import httpx
from pydantic import BaseModel

from mcp_mesh.core.router import MCPToolRouter
from mcp_mesh.servers.builtin import register_builtin_tools

logger = logging.getLogger("mcp_mesh.gateway")
router = MCPToolRouter()


def _is_truthy_env(var_name: str) -> bool:
    return os.getenv(var_name, "").strip().lower() in ("1", "true", "yes", "on")


@asynccontextmanager
async def lifespan(app_instance: FastAPI):
    """Auto-registers built-in tools and upstream federation nodes configured via env vars."""
    if _is_truthy_env("MCP_MESH_LOAD_DEMO_TOOLS"):
        mounted = register_builtin_tools(router)
        logger.info("Auto-registered built-in tools: %s", mounted)

    raw_nodes = os.getenv("MCP_MESH_UPSTREAM_NODES", "").strip()
    if raw_nodes:
        try:
            node_specs = json.loads(raw_nodes)
            if isinstance(node_specs, list):
                for spec in node_specs:
                    if not isinstance(spec, dict):
                        continue
                    ns = spec.get("namespace")
                    url = spec.get("base_url")
                    if not ns or not url:
                        continue
                    try:
                        await router.register_upstream_node(
                            namespace=ns,
                            base_url=url,
                            api_key=spec.get("api_key"),
                            timeout_sec=spec.get("timeout_sec"),
                        )
                        logger.info("Auto-federated upstream node '%s' -> %s", ns, url)
                    except Exception as exc:
                        logger.warning("Startup federation skipped for '%s': %s", ns, exc)
        except json.JSONDecodeError as exc:
            logger.warning("Invalid MCP_MESH_UPSTREAM_NODES JSON: %s", exc)

    yield


app = FastAPI(title="MCP-Mesh Gateway", version="1.7.0", lifespan=lifespan)


def verify_api_key(request: Request) -> None:
    """Enforces X-API-Key or Bearer auth on /v1/mcp/* routes when MCP_MESH_API_KEY is set."""
    expected_key = os.getenv("MCP_MESH_API_KEY", "").strip()
    if not expected_key:
        return

    provided_key = request.headers.get("x-api-key", "").strip()
    if not provided_key:
        auth_header = request.headers.get("authorization", "").strip()
        if auth_header.lower().startswith("bearer "):
            provided_key = auth_header[7:].strip()

    if not provided_key or not hmac.compare_digest(provided_key, expected_key):
        raise HTTPException(
            status_code=401,
            detail="Invalid or missing API key.",
            headers={"WWW-Authenticate": "Bearer"},
        )


mcp_router = APIRouter(prefix="/v1/mcp", dependencies=[Depends(verify_api_key)])


class CallToolRequest(BaseModel):
    name: str
    arguments: Optional[Dict[str, Any]] = {}


class BatchCallRequest(BaseModel):
    calls: List[CallToolRequest]


class ResetRequest(BaseModel):
    name: Optional[str] = None


class RegisterNodeRequest(BaseModel):
    namespace: str
    base_url: str
    api_key: Optional[str] = None
    timeout_sec: Optional[float] = None


def _jsonrpc_result(req_id: Union[str, int, None], result: Any) -> Dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _jsonrpc_error(
    req_id: Union[str, int, None], code: int, message: str, data: Any = None
) -> Dict[str, Any]:
    err: Dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": err}


async def _dispatch_jsonrpc_item(item: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(item, dict):
        return _jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")

    is_notification = "id" not in item
    raw_id = item.get("id")
    req_id = raw_id if isinstance(raw_id, (str, int)) else None

    if item.get("jsonrpc") != "2.0":
        return None if is_notification else _jsonrpc_error(req_id, -32600, "Invalid Request: 'jsonrpc' must be '2.0'.")

    method = item.get("method")
    if not isinstance(method, str) or not method.strip():
        return None if is_notification else _jsonrpc_error(req_id, -32600, "Invalid Request: 'method' must be a non-empty string.")

    params = item.get("params")

    if method == "initialize":
        result = {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "MCP-Mesh Gateway", "version": app.version},
        }
        return None if is_notification else _jsonrpc_result(req_id, result)

    if method in ("ping", "notifications/initialized"):
        return None if is_notification else _jsonrpc_result(req_id, {})

    if method == "tools/list":
        return None if is_notification else _jsonrpc_result(req_id, {"tools": router.list_tools()})

    if method == "tools/call":
        if not isinstance(params, dict):
            return None if is_notification else _jsonrpc_error(req_id, -32602, "Invalid params: 'params' must be an object.")

        tool_name = params.get("name")
        if not isinstance(tool_name, str) or not tool_name.strip():
            return None if is_notification else _jsonrpc_error(req_id, -32602, "Invalid params: 'name' must be a non-empty string.")

        arguments = params.get("arguments")
        if arguments is None:
            arguments = {}
        elif not isinstance(arguments, dict):
            return None if is_notification else _jsonrpc_error(req_id, -32602, "Invalid params: 'arguments' must be an object.")

        tool_response = await router.execute_tool(name=tool_name, arguments=arguments)
        if is_notification:
            return None

        if tool_response.get("error_type") in ("not_found", "validation_error"):
            return _jsonrpc_error(req_id, -32602, tool_response["content"][0]["text"])

        return _jsonrpc_result(req_id, tool_response)

    return None if is_notification else _jsonrpc_error(req_id, -32601, f"Method not found: '{method}'.")


@app.get("/health")
def health():
    return {
        "status": "active",
        "version": app.version,
        "auth_enabled": bool(os.getenv("MCP_MESH_API_KEY", "").strip()),
        "registered_tools_count": len(router.tools),
        "federated_nodes_count": len(router.federated_nodes),
    }


@mcp_router.get("/tools")
def get_tools():
    """Returns all registered local and federated tool schemas formatted for LLM calling."""
    return {"tools": router.list_tools()}


@mcp_router.get("/diagnostics")
def get_diagnostics():
    """Returns circuit breaker states, token availability, and p50/p95 latency metrics."""
    return router.get_diagnostics()


@mcp_router.get("/stream")
async def stream_telemetry(
    request: Request,
    interval_sec: float = Query(default=1.0, ge=0.05, le=60.0),
    max_events: Optional[int] = Query(default=None, ge=1, le=1000),
):
    """Streams real-time circuit breaker and latency telemetry over Server-Sent Events (SSE)."""
    async def event_generator():
        event_id = 0
        while True:
            if await request.is_disconnected():
                break
            event_id += 1
            payload = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "version": app.version,
                **router.get_diagnostics(),
            }
            yield f"id: {event_id}\nevent: telemetry\ndata: {json.dumps(payload)}\n\n"
            if max_events is not None and event_id >= max_events:
                break
            await asyncio.sleep(interval_sec)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@mcp_router.post("/nodes/register")
async def register_node(req: RegisterNodeRequest):
    """Discovers tools from an upstream MCP node and mounts namespaced proxy handlers."""
    try:
        node = await router.register_upstream_node(
            namespace=req.namespace,
            base_url=req.base_url,
            api_key=req.api_key,
            timeout_sec=req.timeout_sec,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except httpx.HTTPStatusError as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Upstream node returned HTTP {exc.response.status_code}.",
        )
    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to discover upstream node: {str(exc)}",
        )
    return {"status": "registered", "node": node}


@mcp_router.get("/nodes")
def list_nodes():
    """Returns all registered upstream MCP-Mesh federation nodes."""
    return {"count": len(router.federated_nodes), "nodes": router.list_nodes()}


@mcp_router.delete("/nodes/{namespace}")
def unregister_node(namespace: str):
    """Unregisters a federated upstream node and removes all its namespaced proxy tools."""
    if not router.unregister_upstream_node(namespace):
        raise HTTPException(status_code=404, detail=f"Federated namespace '{namespace}' not found.")
    return {"status": "unregistered", "namespace": namespace}


@mcp_router.post("/tools/call")
async def call_tool(req: CallToolRequest):
    """Executes a single tool call requested by an LLM agent with validation and resilience."""
    response = await router.execute_tool(name=req.name, arguments=req.arguments or {})
    if response["isError"]:
        detail = response["content"][0]["text"]
        error_type = response.get("error_type")

        if error_type == "validation_error":
            raise HTTPException(status_code=422, detail=detail)
        if error_type == "rate_limited":
            raise HTTPException(
                status_code=429,
                detail=detail,
                headers={"Retry-After": str(response.get("retry_after_sec", 1))},
            )
        if error_type == "circuit_open":
            raise HTTPException(
                status_code=503,
                detail=detail,
                headers={"Retry-After": str(response.get("retry_after_sec", 15))},
            )
        if error_type == "timeout":
            raise HTTPException(status_code=504, detail=detail)
        raise HTTPException(status_code=400, detail=detail)

    return response


@mcp_router.post("/tools/batch")
async def call_tools_batch(req: BatchCallRequest):
    """Executes multiple independent tool calls concurrently and returns per-call results."""
    if not req.calls:
        raise HTTPException(status_code=400, detail="Batch 'calls' list cannot be empty.")

    payload = [{"name": item.name, "arguments": item.arguments or {}} for item in req.calls]
    results = await router.execute_batch(payload)
    error_count = sum(1 for item in results if item["isError"])
    return {
        "total": len(results),
        "errors": error_count,
        "results": results,
    }


@mcp_router.post("/tools/reset")
def reset_tools(req: Optional[ResetRequest] = None):
    """Resets circuit breakers, token buckets, and telemetry counters without restart."""
    target = req.name if req is not None else None
    try:
        summary = router.reset_tool_state(name=target)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    return {"status": "reset", **summary}


@mcp_router.delete("/tools/{name}")
def unregister_tool(name: str):
    """Dynamically unregisters a tool and clears its resilience policy at runtime."""
    if not router.unregister_tool(name):
        raise HTTPException(status_code=404, detail=f"Tool '{name}' not found.")
    return {"status": "unregistered", "tool": name}


@mcp_router.post("/rpc")
async def handle_jsonrpc(request: Request):
    """Spec-compliant MCP JSON-RPC 2.0 endpoint supporting single and batch wire payloads."""
    try:
        payload = await request.json()
    except Exception:
        return JSONResponse(
            status_code=200,
            content=_jsonrpc_error(None, -32700, "Parse error: invalid JSON payload."),
        )

    if isinstance(payload, list):
        if not payload:
            return JSONResponse(
                status_code=200,
                content=_jsonrpc_error(None, -32600, "Invalid Request: empty batch array."),
            )
        responses = await asyncio.gather(*(_dispatch_jsonrpc_item(item) for item in payload))
        filtered = [resp for resp in responses if resp is not None]
        if not filtered:
            return Response(status_code=204)
        return JSONResponse(status_code=200, content=filtered)

    response = await _dispatch_jsonrpc_item(payload)
    if response is None:
        return Response(status_code=204)
    return JSONResponse(status_code=200, content=response)


app.include_router(mcp_router)