import sys

from mcp_servers._common import serve
from mcp_servers.argo_workflows_mcp.server import build_from_settings

sys.exit(serve(build_from_settings, name="argo_workflows_mcp", default_port=8001))
