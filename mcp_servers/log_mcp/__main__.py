import sys

from mcp_servers._common import serve
from mcp_servers.log_mcp.server import build_from_settings

sys.exit(serve(build_from_settings, name="log_mcp", default_port=8002))
