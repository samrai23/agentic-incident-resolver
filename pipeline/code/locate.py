"""`locate_code`: the pipeline source around the failure (BUILD_SPEC 12.5).

Stack paths are `/code/<pkg>/<file>.py` inside the pipeline image and the repository holds
the same tree, so `sales_forecast/feature_builder.py` is both the frame's file (after the
collector strips `/code/`) and the repository path. When the log has no traceback of ours
(an OOM kill, an image pull), the failing step's file comes from `config/pipelines.yaml`.

Each snippet is read at the deployed ref and keeps +/- `window` lines around the
innermost frame of that file, numbered like an editor so the LLM can cite lines.
"""

from __future__ import annotations

import logging

from pipeline.catalog import Catalog
from pipeline.code.host import CodeHost
from pipeline.models import CodeSnippet, StackFrame, WorkflowFailure

log = logging.getLogger("pipeline.code.locate")

MAX_SNIPPETS = 2
SHARED_DIRS = ("common/",)  # shared helpers every pipeline imports


def number_lines(lines: list[str], start: int) -> str:
    width = len(str(start + len(lines) - 1))
    return "\n".join(f"{n:>{width}} | {text}" for n, text in enumerate(lines, start))


def _snippet(host: CodeHost, path: str, focus: list[int], window: int) -> CodeSnippet | None:
    content = host.read_file(path)
    if content is None:
        return None
    lines = content.text.splitlines()
    if not lines:
        return None
    if focus:
        centre = focus[-1]  # innermost frame of this file
        start = max(1, centre - window)
        end = min(len(lines), centre + window)
    else:
        start, end = 1, min(len(lines), 2 * window)
    return CodeSnippet(
        path=path,
        ref=content.ref,
        blob_sha=content.blob_sha,
        start_line=start,
        end_line=end,
        focus_lines=sorted({n for n in focus if start <= n <= end}),
        text=number_lines(lines[start - 1 : end], start),
        source=host.source,
    )


def _ordered_files(frames: list[StackFrame], repo_dir: str | None) -> list[tuple[str, list[int]]]:
    """Files of our frames, innermost first; the pipeline's own dir before shared code."""
    by_file: dict[str, list[int]] = {}
    for frame in frames:  # outermost first, so lists end with the innermost line
        by_file.setdefault(frame.file, []).append(frame.line)
    innermost_first = sorted(
        by_file, key=lambda f: max(i for i, fr in enumerate(frames) if fr.file == f), reverse=True
    )

    def rank(path: str) -> int:
        if repo_dir and path.startswith(repo_dir.rstrip("/") + "/"):
            return 0
        if path.startswith(SHARED_DIRS):
            return 2
        return 1

    innermost_first.sort(key=rank)
    return [(f, by_file[f]) for f in innermost_first]


def locate_code(
    failure: WorkflowFailure, catalog: Catalog, host: CodeHost | None, window: int = 60
) -> list[CodeSnippet]:
    """At most two snippets of pipeline code relevant to the failure; [] without a host."""
    if host is None:
        return []
    ctx = failure.inc_context
    spec = catalog.pipelines.get(ctx.pipeline or "") or (
        catalog.pipeline_of_workflow(ctx.workflow_run or "")
    )
    repo_dir = spec.repo_dir if spec else None
    wanted = _ordered_files(failure.stack_frames, repo_dir)
    if not wanted and spec and failure.failed_step:
        step_file = spec.step_file(failure.failed_step)
        wanted = [(step_file, [])] if step_file else []

    snippets: list[CodeSnippet] = []
    for path, lines in wanted:
        if len(snippets) == MAX_SNIPPETS:
            break
        try:
            snippet = _snippet(host, path, lines, window)
        except Exception as exc:
            log.warning("cannot read code", extra={"path": path, "error": str(exc)[:200]})
            continue
        if snippet is not None:
            snippets.append(snippet)
    log.info(
        "code located",
        extra={"files": [s.path for s in snippets], "source": host.source, "ref": host.ref},
    )
    return snippets
