# MCP-Mesh: Distributed Agent Protocol Gateway & Tool Orchestrator

[![MCP-Mesh CI](https://github.com/irtazirfan08-source/MCP-Mesh/actions/workflows/ci.yml/badge.svg)](https://github.com/irtazirfan08-source/MCP-Mesh/actions/workflows/ci.yml)
![Python Version](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![PyTest](https://img.shields.io/badge/tests-25%20passed-brightgreen)
![Protocol](https://img.shields.io/badge/MCP-JSON--RPC%202.0-orange)

A lightweight, fault-tolerant Model Context Protocol (MCP) gateway, multi-node federation aggregator, and dynamic RPC tool router built with **FastAPI**. `MCP-Mesh` exposes REST, native JSON-RPC 2.0, and live Server-Sent Events (SSE) telemetry endpoints, federates remote MCP tool servers under isolated namespaces, enforces optional `MCP_MESH_API_KEY` authentication, JSON Schema argument validation, per-tool circuit breakers, token-bucket rate limits, and execution timeouts (`401`/`422`/`429`/`503`/`504`), and supports concurrent batch tool fan-out.

---

## Architecture Overview

```mermaid
flowchart TD
    Agent[LLM Agent / Client] -->|REST / JSON-RPC 2.0 / SSE| Auth[Optional API-Key Auth Guard]
    Auth -->|HTTP 401| Unauth[Unauthorized: X-API-Key / Bearer]
    Auth -->|Authorized| Gateway[FastAPI Gateway: mcp_mesh/core/gateway.py]

    subgraph API Endpoints
        Gateway -->|GET /health| Health[Node Health, Auth & Federation Status]
        Gateway -->|GET /v1/mcp/tools| Catalog[Local + Federated Tool Catalog]
        Gateway -->|POST & DELETE /v1/mcp/nodes| Fed[Multi-Node Upstream Federation]
        Gateway -->|GET /v1/mcp/diagnostics & /stream| Diag[Live Diagnostics & SSE Telemetry Stream]
        Gateway -->|POST /v1/mcp/tools/call & /batch| Router[MCPToolRouter: mcp_mesh/core/router.py]
        Gateway -->|POST /v1/mcp/tools/reset & DELETE| Router
        Gateway -->|POST /v1/mcp/rpc| Router
    end

    subgraph Resilience & Execution Middleware
        Router --> Validator[ToolValidator: JSON Schema Guard]
        Router --> Resilience[MeshResilienceManager: mcp_mesh/core/resilience.py]
        Router --> Timeout[Timeout Guard: asyncio.wait_for]
        Resilience --> Breaker[ToolCircuitBreaker: CLOSED / OPEN / HALF_OPEN]
        Resilience --> Limiter[TokenBucketRateLimiter: Burst & Refill Control]
        Resilience --> Telemetry[ToolTelemetry: p50 / p95 Latency & Error Rate]
    end

    Validator -->|Invalid Schema| HTTP422[HTTP 422 / JSON-RPC -32602]
    Breaker -->|Circuit Open| HTTP503[HTTP 503 Service Unavailable + Retry-After]
    Limiter -->|Rate Exceeded| HTTP429[HTTP 429 Too Many Requests + Retry-After]
    Timeout -->|Deadline Exceeded| HTTP504[HTTP 504 Gateway Timeout]
    Timeout -->|Within Deadline| Handlers[Built-in Tools & Remote Federated Nodes]
```

---

## API Endpoints & Environment Configuration

| Variable | Default | Description |
| :--- | :--- | :--- |
| `MCP_MESH_API_KEY` | *(unset)* | Require `X-API-Key` or `Authorization: Bearer` on all `/v1/mcp/*` routes |
| `MCP_MESH_LOAD_DEMO_TOOLS` | `false` (`true` in `run_gateway.py`) | Auto-register built-in `sql_query` and `code_sandbox` tools on startup |
| `MCP_MESH_UPSTREAM_NODES` | *(unset)* | JSON array of `{"namespace", "base_url", "api_key"}` nodes to auto-federate on startup |

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Public gateway health status, version, and local/federated counts |
| `GET` | `/v1/mcp/tools` | Aggregated local + federated tool catalog for LLM function calling |
| `POST` | `/v1/mcp/nodes/register` | Discover tools from an upstream MCP server and mount `<namespace>.<tool>` proxies |
| `GET` | `/v1/mcp/nodes` | List registered upstream federation nodes and mounted tool counts |
| `DELETE` | `/v1/mcp/nodes/{namespace}` | Unregister an upstream node and remove all of its namespaced tools |
| `GET` | `/v1/mcp/diagnostics` | Circuit breaker states, token-bucket availability, and p50/p95 latency |
| `GET` | `/v1/mcp/stream` | Real-time Server-Sent Events (SSE) stream of live mesh telemetry snapshots |
| `POST` | `/v1/mcp/tools/call` | Schema-validated tool execution (`422` validation, `429` rate limit, `503` circuit, `504` timeout) |
| `POST` | `/v1/mcp/tools/batch` | Concurrent fan-out execution across multiple independent tool calls |
| `POST` | `/v1/mcp/tools/reset` | Runtime reset of circuit breakers, token buckets, and telemetry counters |
| `DELETE` | `/v1/mcp/tools/{name}` | Dynamic tool deregistration and resilience policy cleanup |
| `POST` | `/v1/mcp/rpc` | Spec-compliant MCP JSON-RPC 2.0 endpoint (`initialize`, `tools/list`, `tools/call`, batch arrays) |

---

## Multi-Node Docker Compose Quickstart

```bash
docker compose up --build -d
curl -H "X-API-Key: gateway-public-key" http://localhost:8000/v1/mcp/tools
```