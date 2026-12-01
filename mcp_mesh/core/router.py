"""
MCP-Mesh Tool Registry, Federation Aggregator, and Dynamic RPC Router.
Aggregates local and upstream MCP tool schemas, enforces input schema validation,
circuit breakers, rate limits, and execution timeouts, and dispatches calls with telemetry.
"""

from datetime import datetime, timezone
import re
from typing import Any, Callable, Dict, List, Optional
import asyncio
import inspect
import time
import httpx

from mcp_mesh.core.resilience import (
    CircuitBreakerOpenError,
    MeshResilienceManager,
    RateLimitExceededError,
)
from mcp_mesh.core.validator import ToolValidator

_NAMESPACE_PATTERN = re.compile(r"^[a-zA-Z0-9_-]+$")


class MCPToolRouter:
    def __init__(
        self,
        resilience_manager: Optional[MeshResilienceManager] = None,
        default_timeout_sec: float = 30.0,
        http_transport: Optional[httpx.AsyncBaseTransport] = None,
    ):
        if default_timeout_sec <= 0.0:
            raise ValueError("default_timeout_sec must be strictly positive.")
        self.tools: Dict[str, Dict[str, Any]] = {}
        self.execution_handlers: Dict[str, Callable] = {}
        self.tool_timeouts: Dict[str, float] = {}
        self.federated_nodes: Dict[str, Dict[str, Any]] = {}
        self.default_timeout_sec = float(default_timeout_sec)
        self.http_transport = http_transport
        self.resilience = resilience_manager or MeshResilienceManager()

    def register_tool(
        self,
        name: str,
        description: str,
        input_schema: dict,
        handler: Callable,
        failure_threshold: Optional[int] = None,
        recovery_timeout_sec: Optional[float] = None,
        rate_capacity: Optional[float] = None,
        refill_rate_per_sec: Optional[float] = None,
        timeout_sec: Optional[float] = None,
    ) -> None:
        """Registers an MCP-compliant tool with schema, handler, timeout, and resilience policy."""
        effective_timeout = (
            self.default_timeout_sec if timeout_sec is None else float(timeout_sec)
        )
        if effective_timeout <= 0.0:
            raise ValueError("timeout_sec must be strictly positive.")

        self.tools[name] = {
            "name": name,
            "description": description,
            "inputSchema": input_schema,
        }
        self.execution_handlers[name] = handler
        self.tool_timeouts[name] = effective_timeout
        self.resilience.register_tool_policy(
            tool_name=name,
            failure_threshold=failure_threshold,
            recovery_timeout_sec=recovery_timeout_sec,
            rate_capacity=rate_capacity,
            refill_rate_per_sec=refill_rate_per_sec,
        )

    def unregister_tool(self, name: str) -> bool:
        """Removes a registered tool, its handler, timeout, and resilience policy."""
        if name not in self.execution_handlers:
            return False
        self.tools.pop(name, None)
        self.execution_handlers.pop(name, None)
        self.tool_timeouts.pop(name, None)
        self.resilience.remove_tool_policy(name)
        return True

    def _build_remote_proxy(
        self,
        base_url: str,
        remote_tool_name: str,
        api_key: Optional[str],
        timeout_sec: float,
    ) -> Callable:
        """Creates an async proxy handler forwarding execution calls to an upstream MCP node."""

        async def _proxy(**kwargs: Any) -> str:
            headers = {"X-API-Key": api_key} if api_key else {}
            async with httpx.AsyncClient(
                transport=self.http_transport, timeout=timeout_sec
            ) as client:
                resp = await client.post(
                    f"{base_url}/v1/mcp/tools/call",
                    json={"name": remote_tool_name, "arguments": kwargs},
                    headers=headers,
                )

            if resp.status_code >= 400:
                try:
                    detail = resp.json().get("detail", resp.text)
                except Exception:
                    detail = resp.text
                raise RuntimeError(f"Upstream HTTP {resp.status_code}: {detail}")

            body = resp.json()
            if body.get("isError"):
                content = body.get("content") or [{}]
                raise RuntimeError(content[0].get("text", "Upstream tool execution failed."))

            content = body.get("content") or []
            return content[0].get("text", "") if content else ""

        return _proxy

    async def register_upstream_node(
        self,
        namespace: str,
        base_url: str,
        api_key: Optional[str] = None,
        timeout_sec: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Discovers tools from an upstream MCP-Mesh node and mounts namespaced proxy handlers."""
        clean_ns = namespace.strip()
        if not clean_ns or not _NAMESPACE_PATTERN.match(clean_ns):
            raise ValueError(
                "Invalid namespace: must contain only letters, numbers, underscores, or hyphens."
            )

        clean_url = base_url.strip().rstrip("/")
        if not clean_url.startswith(("http://", "https://")):
            raise ValueError("Invalid base_url: must start with 'http://' or 'https://'.")

        effective_timeout = (
            self.default_timeout_sec if timeout_sec is None else float(timeout_sec)
        )
        if effective_timeout <= 0.0:
            raise ValueError("timeout_sec must be strictly positive.")

        headers = {"X-API-Key": api_key} if api_key else {}
        async with httpx.AsyncClient(
            transport=self.http_transport, timeout=effective_timeout
        ) as client:
            discovery_resp = await client.get(f"{clean_url}/v1/mcp/tools", headers=headers)
            discovery_resp.raise_for_status()
            payload = discovery_resp.json()

        remote_tools = payload.get("tools")
        if not isinstance(remote_tools, list):
            raise ValueError("Upstream /v1/mcp/tools response missing 'tools' list.")

        if clean_ns in self.federated_nodes:
            self.unregister_upstream_node(clean_ns)

        mounted_tools: List[str] = []
        for spec in remote_tools:
            remote_name = spec.get("name")
            if not isinstance(remote_name, str) or not remote_name.strip():
                continue
            namespaced_name = f"{clean_ns}.{remote_name}"
            proxy_handler = self._build_remote_proxy(
                base_url=clean_url,
                remote_tool_name=remote_name,
                api_key=api_key,
                timeout_sec=effective_timeout,
            )
            raw_desc = spec.get("description", "")
            prefixed_desc = f"[{clean_ns}] {raw_desc}".strip()
            schema = spec.get("inputSchema") or {"type": "object", "properties": {}}

            self.register_tool(
                name=namespaced_name,
                description=prefixed_desc,
                input_schema=schema,
                handler=proxy_handler,
                timeout_sec=effective_timeout,
            )
            mounted_tools.append(namespaced_name)

        node_record = {
            "namespace": clean_ns,
            "base_url": clean_url,
            "auth_configured": bool(api_key),
            "tools_count": len(mounted_tools),
            "registered_tools": mounted_tools,
            "registered_at": datetime.now(timezone.utc).isoformat(),
        }
        self.federated_nodes[clean_ns] = node_record
        return node_record

    def list_nodes(self) -> List[Dict[str, Any]]:
        """Returns metadata for all currently registered upstream MCP nodes."""
        return list(self.federated_nodes.values())

    def unregister_upstream_node(self, namespace: str) -> bool:
        """Removes a federated upstream node and unregisters all of its namespaced tools."""
        node_record = self.federated_nodes.pop(namespace, None)
        if node_record is None:
            return False
        for tool_name in node_record.get("registered_tools", []):
            self.unregister_tool(tool_name)
        return True

    def reset_tool_state(self, name: Optional[str] = None) -> Dict[str, Any]:
        """Resets circuit breaker, token bucket, and telemetry for one tool or all tools."""
        if name is not None:
            if name not in self.tools:
                raise KeyError(f"Tool '{name}' not found on MCP-Mesh.")
            self.resilience.reset_tool(name)
            return {"reset_count": 1, "tools": [name]}

        count = self.resilience.reset_all()
        return {"reset_count": count, "tools": list(self.tools.keys())}

    def list_tools(self) -> List[Dict[str, Any]]:
        """Returns aggregated tool catalog for AI Agent context injection."""
        return list(self.tools.values())

    def get_diagnostics(self) -> Dict[str, Any]:
        """Returns circuit-breaker states, token-bucket availability, and latency percentiles."""
        return self.resilience.get_mesh_diagnostics()

    async def execute_tool(self, name: str, arguments: dict) -> Dict[str, Any]:
        """Dispatches JSON-RPC tool invocation with schema validation, guards, and telemetry."""
        if name not in self.execution_handlers:
            return {
                "isError": True,
                "error_type": "not_found",
                "content": [{"type": "text", "text": f"Tool '{name}' not found on MCP-Mesh."}],
                "latency_ms": 0.0,
            }

        schema = self.tools[name].get("inputSchema") or {}
        is_valid, validation_error = ToolValidator.validate_payload(schema, arguments)
        if not is_valid:
            return {
                "isError": True,
                "error_type": "validation_error",
                "content": [
                    {
                        "type": "text",
                        "text": f"Invalid arguments for tool '{name}': {validation_error}",
                    }
                ],
                "latency_ms": 0.0,
            }

        try:
            self.resilience.before_call(name)
        except RateLimitExceededError as exc:
            return {
                "isError": True,
                "error_type": "rate_limited",
                "retry_after_sec": exc.retry_after_sec,
                "content": [{"type": "text", "text": str(exc)}],
                "latency_ms": 0.0,
            }
        except CircuitBreakerOpenError as exc:
            return {
                "isError": True,
                "error_type": "circuit_open",
                "retry_after_sec": exc.retry_after_sec,
                "content": [{"type": "text", "text": str(exc)}],
                "latency_ms": 0.0,
            }

        handler = self.execution_handlers[name]
        timeout_sec = self.tool_timeouts.get(name, self.default_timeout_sec)
        t0 = time.perf_counter()

        try:
            if inspect.iscoroutinefunction(handler):
                coro = handler(**arguments)
            else:
                coro = asyncio.to_thread(handler, **arguments)

            result = await asyncio.wait_for(coro, timeout=timeout_sec)

            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.resilience.after_call(name, latency_ms=elapsed_ms, success=True)
            return {
                "isError": False,
                "content": [{"type": "text", "text": str(result)}],
                "latency_ms": round(elapsed_ms, 2),
            }
        except asyncio.TimeoutError:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.resilience.after_call(name, latency_ms=elapsed_ms, success=False)
            return {
                "isError": True,
                "error_type": "timeout",
                "timeout_sec": timeout_sec,
                "content": [
                    {
                        "type": "text",
                        "text": f"Tool '{name}' timed out after {timeout_sec}s.",
                    }
                ],
                "latency_ms": round(elapsed_ms, 2),
            }
        except Exception as e:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.resilience.after_call(name, latency_ms=elapsed_ms, success=False)
            return {
                "isError": True,
                "error_type": "execution_error",
                "content": [{"type": "text", "text": f"Execution error: {str(e)}"}],
                "latency_ms": round(elapsed_ms, 2),
            }

    async def execute_batch(self, calls: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Executes multiple independent tool calls concurrently via asyncio.gather."""
        tasks = [
            self.execute_tool(name=call["name"], arguments=call.get("arguments") or {})
            for call in calls
        ]
        raw_results = await asyncio.gather(*tasks)
        return [
            {"tool": call["name"], **result}
            for call, result in zip(calls, raw_results)
        ]