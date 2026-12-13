import sys

from mcp_servers._common import serve
from mcp_servers.historical_inc_mcp.server import build_from_settings

sys.exit(serve(build_from_settings, name="historical_inc_mcp", default_port=8004))
