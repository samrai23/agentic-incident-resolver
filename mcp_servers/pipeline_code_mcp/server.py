"""Pipeline-code MCP server: the copilot's fixed-repo code tools for HolmesGPT.

The generic GitHub MCP server takes `owner`/`repo` arguments, so a model using it would
have to be told the repository. This server wraps `PipelineCodeTools` instead: bound to the
deployed repo and branch, limited to the pipeline directories and `common/`.
"""

from __future__ import annotations

from mcp.server.mcpserver import MCPServer

from mcp_servers._common import READ_ONLY, add_healthz
from pipeline.code.tools import (
    COMMIT_DESCRIPTION,
    COMMITS_DESCRIPTION,
    READ_DESCRIPTION,
    PipelineCodeTools,
)

INSTRUCTIONS = (
    "Read-only access to the pipeline source code as deployed: read files with line numbers, "
    "list recent commits touching a pipeline directory, show one commit's files."
)


def build_server(tools: PipelineCodeTools) -> MCPServer:
    server = MCPServer(
        name="pipeline-code-mcp",
        title="Pipeline code (read-only)",
        instructions=INSTRUCTIONS,
        version="0.5.0",
    )
    add_healthz(server, "pipeline-code-mcp")

    @server.tool(title="Read pipeline file", description=READ_DESCRIPTION, annotations=READ_ONLY)
    def read_pipeline_file(path: str, start_line: int = 1, end_line: int = 0) -> str:
        return tools.read_file(path, start_line, end_line or None)

    @server.tool(
        title="List pipeline commits", description=COMMITS_DESCRIPTION, annotations=READ_ONLY
    )
    def list_pipeline_commits(path: str, days: int = 14) -> str:
        return tools.list_commits(path, days)

    @server.tool(title="Get pipeline commit", description=COMMIT_DESCRIPTION, annotations=READ_ONLY)
    def get_pipeline_commit(sha: str) -> str:
        return tools.get_commit(sha)

    return server
