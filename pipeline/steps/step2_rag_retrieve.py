"""Step 2: retrieve similar past incidents (hybrid RAG) and the relevant pipeline code.

Input : workflow_failure.json (`FetchContextOutput`).
Output: retrieval.json (`RetrieveOutput`): top-k incidents from the knowledge base
        (s3://knowledge-base/kb/index, dense cosine + BM25 fused) and the source around
        the failing lines, read at the deployed branch (GitHub MCP or the local repo).
"""

from __future__ import annotations

import logging
import sys

from pipeline.catalog import get_catalog
from pipeline.clients.objectstore import S3ObjectStore
from pipeline.code.host import close_host, code_host_from_settings
from pipeline.investigation.service import retrieve
from pipeline.knowledge.embedder import FastEmbedder
from pipeline.knowledge.retriever import Retriever
from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import FetchContextOutput
from pipeline.settings import get_settings
from pipeline.steps._io import base_parser, read_model, write_model

log = logging.getLogger("pipeline.steps.step2_rag_retrieve")


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--context", required=True)
    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level, service="step2-rag-retrieve")

    fetched = read_model(args.context, FetchContextOutput)
    run_id = args.run_id or fetched.run_id
    with bind_run_id(run_id):
        retriever = Retriever.load(
            S3ObjectStore.from_settings(settings, settings.kb_bucket),
            FastEmbedder.from_settings(settings),
            settings.kb_prefix,
        )
        host = code_host_from_settings(settings)
        try:
            out = retrieve(
                run_id,
                fetched.failure,
                retriever,
                get_catalog(),
                host,
                top_k=settings.top_k,
                code_window=settings.code_window_lines,
            )
        finally:
            close_host(host)
        write_model(args.out, out)
        log.info(
            "retrieved",
            extra={
                "kb_rows": out.kb_rows,
                "top": [(h.inc_id, round(h.dense_cosine, 3)) for h in out.similar[:3]],
                "code": [c.path for c in out.code],
                "out": args.out,
            },
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
