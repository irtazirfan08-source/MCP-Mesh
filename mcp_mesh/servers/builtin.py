"""
Built-in demo tools mounted automatically when MCP_MESH_LOAD_DEMO_TOOLS is enabled.
"""

from typing import List

from mcp_mesh.core.router import MCPToolRouter
from mcp_mesh.servers.mock_tools import sample_sandbox_runner, sample_sql_executor


def register_builtin_tools(router: MCPToolRouter) -> List[str]:
    """Registers the built-in SQL and sandbox demo tools with strict JSON Schemas."""
    router.register_tool(
        name="sql_query",
        description="Executes a parameterized read-only SQL query against the analytics store.",
        input_schema={
            "type": "object",
            "properties": {
                "query": {"type": "string"},
                "limit": {"type": "integer"},
            },
            "required": ["query"],
            "additionalProperties": False,
        },
        handler=sample_sql_executor,
    )

    router.register_tool(
        name="code_sandbox",
        description="Executes an isolated code snippet inside the MCP-Mesh sandbox.",
        input_schema={
            "type": "object",
            "properties": {
                "code": {"type": "string"},
            },
            "required": ["code"],
            "additionalProperties": False,
        },
        handler=sample_sandbox_runner,
    )

    return ["sql_query", "code_sandbox"]