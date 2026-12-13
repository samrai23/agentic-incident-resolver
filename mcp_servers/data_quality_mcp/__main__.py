import sys

from mcp_servers._common import serve
from mcp_servers.data_quality_mcp.server import build_from_settings

sys.exit(serve(build_from_settings, name="data_quality_mcp", default_port=8003))
