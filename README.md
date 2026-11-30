# MCP-Mesh: Distributed Agent Protocol Gateway & Tool Orchestrator

[![MCP-Mesh CI](https://github.com/irtazirfan08-source/MCP-Mesh/actions/workflows/ci.yml/badge.svg)](https://github.com/irtazirfan08-source/MCP-Mesh/actions/workflows/ci.yml)
![Python Version](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![PyTest](https://img.shields.io/badge/tests-19%20passed-brightgreen)
![Protocol](https://img.shields.io/badge/MCP-JSON--RPC%202.0-orange)

A lightweight, fault-tolerant Model Context Protocol (MCP) gateway and dynamic RPC tool router built with **FastAPI**. `MCP-Mesh` exposes REST, native JSON-RPC 2.0, and live Server-Sent Events (SSE) telemetry endpoints, enforces optional `MCP_MESH_API_KEY` authentication, JSON Schema argument validation, per-tool circuit breakers, token-bucket rate limits, and execution timeouts (`401`/`422`/`429`/`503`/`504`), and supports concurrent batch tool fan-out.

---

## Architecture Overview

```mermaid
flowchart TD
    Agent[LLM Agent / Client] -->|REST / JSON-RPC 2.0 / SSE| Auth[Optional API-Key Auth Guard]
    Auth -->|HTTP 401| Unauth[Unauthorized: X-API-Key / Bearer]
    Auth -->|Authorized| Gateway[FastAPI Gateway: mcp_mesh/core/gateway.py]

    subgraph API Endpoints
        Gateway -->|GET /health| Health[Node Health & Auth Status]
        Gateway -->|GET /v1/mcp/tools| Catalog[Aggregated Tool Schema Catalog]
        Gateway -->|GET /v1/mcp/diagnostics & /stream| Diag[Live Diagnostics & SSE Telemetry Stream]
        Gateway -->|POST /v1/mcp/tools/call| Router[MCPToolRouter: mcp_mesh/core/router.py]
        Gateway -->|POST /v1/mcp/tools/batch| Router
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
    Timeout -->|Within Deadline| Handlers[Async & Sync Tool Handlers: mcp_mesh/servers/]