import os
import uvicorn

if __name__ == "__main__":
    os.environ.setdefault("MCP_MESH_LOAD_DEMO_TOOLS", "true")
    uvicorn.run("mcp_mesh.core.gateway:app", host="0.0.0.0", port=8000, reload=False)
