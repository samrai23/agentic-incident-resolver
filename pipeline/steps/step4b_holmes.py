"""Step 4b: novel-incident investigation (HolmesGPT, ReAct fallback) over MCP tools.

Input : route.json (`ScoreRouteOutput`).
Output: rca.json (`InvestigateOutput`) with `source_path` `holmesgpt_low_conf` or
        `react_low_conf` (and why Holmes was not used), or `none` when the LLM budget is
        spent. Both get our read-only MCP servers plus the fixed-repo pipeline-code tools
        (GitHub MCP or the local repo underneath); for HolmesGPT those are served as the
        `pipeline_code` MCP server on 127.0.0.1 for the lifetime of this step.
"""

from __future__ import annotations

import logging
import sys
from contextlib import ExitStack

from mcp_servers.pipeline_code_mcp.server import build_server as build_code_server
from pipeline.catalog import get_catalog
from pipeline.code.host import close_host, code_host_from_settings
from pipeline.code.tools import PipelineCodeTools
from pipeline.investigation.holmes import CliHolmesRunner
from pipeline.investigation.local_mcp import serve_local
from pipeline.investigation.service import investigate_novel_path
from pipeline.investigation.toolbox import Toolbox, connect_mcp_servers
from pipeline.llm.gateway import gateway_from_settings
from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import ScoreRouteOutput
from pipeline.settings import get_settings
from pipeline.steps._io import base_parser, read_model, write_model

log = logging.getLogger("pipeline.steps.step4b_holmes")


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--route", required=True)
    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level, service="step4b-holmes")

    routed = read_model(args.route, ScoreRouteOutput)
    run_id = args.run_id or routed.run_id
    with bind_run_id(run_id):
        gateway = gateway_from_settings(settings)
        catalog = get_catalog()
        host = code_host_from_settings(settings)
        # HolmesGPT reads code through the copilot's fixed-repo tools, served on loopback
        # for this step only (the generic GitHub server would need the repository name).
        code_tools = PipelineCodeTools(host, catalog) if host is not None else None
        stack = ExitStack()
        servers = dict(settings.mcp_servers)
        if code_tools is not None:
            servers["pipeline_code"] = stack.enter_context(
                serve_local(build_code_server(code_tools), name="pipeline-code")
            )
        holmes = CliHolmesRunner(
            settings.holmes_bin,
            settings.llm_model,
            settings.gemini_api_key.get_secret_value(),
            servers,
        )

        def toolbox() -> Toolbox:
            return Toolbox(
                connect_mcp_servers(settings.mcp_servers),
                host,
                catalog,
                max_calls=settings.react_max_tool_calls,
            )

        try:
            out = investigate_novel_path(
                routed.model_copy(update={"run_id": run_id}),
                gateway,
                catalog,
                mode=settings.novel_path,
                holmes=holmes,
                toolbox_factory=toolbox,
                max_llm_calls=settings.novel_max_llm_calls,
                holmes_timeout_s=settings.holmes_timeout_s,
                reserve=gateway.reserve,
                holmes_code_read=(lambda: code_tools.code_read) if code_tools else None,
            )
        finally:
            stack.close()
            close_host(host)
        write_model(args.out, out)
        rca = out.rca
        log.info(
            "investigated",
            extra={
                "source_path": rca.source_path if rca else None,
                "category": rca.category if rca else None,
                "confidence": rca.confidence if rca else None,
                "llm_calls": rca.llm_calls if rca else 0,
                "tool_calls": rca.tool_calls if rca else [],
                "out": args.out,
            },
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
