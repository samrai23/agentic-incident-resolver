"""Turn a step's raw log into compact, comparable evidence.

* traceback blocks (Python format, chained exceptions split into separate blocks);
* up to 5 de-duplicated WARN lines and 10 de-duplicated ERROR lines, timestamps stripped;
* the exception line of the last traceback, and the frames under `/code/` (our code);
* an `error_signature`: what failed and where, normalised so that the same defect on
  another day (other dates, ids, pod hashes) produces the same text;
* `build_llm_context`: the v3 "WORKFLOW FAILURE CONTEXT" window handed to the LLM.

Pure functions over text; no I/O.
"""

from __future__ import annotations

import re
from datetime import datetime

from pydantic import BaseModel

from pipeline.models import StackFrame

TRACEBACK_START = "Traceback (most recent call last):"
CODE_ROOT = "/code/"
MAX_WARN = 5
MAX_ERROR = 10
MAX_SIGNATURE = 4000
MAX_CONTEXT = 8000

_TIMESTAMP = re.compile(r"^\s*\d{4}-\d{2}-\d{2}[T ][\d:.,]+Z?\s+")
_LEVEL = re.compile(r"^(?:\[?[\w.-]+\]?\s+)?(WARN|WARNING|ERROR|CRITICAL|FATAL)\b")
_FRAME = re.compile(r'^\s*File "(?P<file>[^"]+)", line (?P<line>\d+), in (?P<func>.+)$')
_EXC_LINE = re.compile(
    r"^(?P<type>[A-Za-z_][\w.]*(?:Error|Exception|Exit|Interrupt|Warning|Killed)?)(?::\s?(?P<msg>.*))?$"
)
_CHAIN_MARKERS = (
    "During handling of the above exception, another exception occurred:",
    "The above exception was the direct cause of the following exception:",
)

# Normalisation for signatures: volatile tokens become placeholders.
_NORMALISE = (
    (re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?Z?)?\b"), "<date>"),
    (
        re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I),
        "<uuid>",
    ),
    (re.compile(r"\b0x[0-9a-f]+\b", re.I), "<addr>"),
    # Argo run suffix (5 chars with a digit): sales-forecast-x7k2p -> sales-forecast-<run>.
    # Requiring a digit keeps real words such as "train-model" intact.
    (re.compile(r"\b([a-z][a-z0-9-]*?)-(?=[a-z]*\d)[a-z0-9]{5}\b"), r"\1-<run>"),
    (re.compile(r"\b\d{5,}\b"), "<n>"),
)


class Frame(BaseModel):
    file: str
    line: int
    func: str


class TracebackBlock(BaseModel):
    lines: list[str]
    frames: list[Frame]
    exception: str  # "AssertionError: transactions has 1 missing week(s): …"

    @property
    def exception_type(self) -> str:
        return self.exception.split(":", 1)[0].strip()


class LogExtract(BaseModel):
    tracebacks: list[TracebackBlock]
    warn_lines: list[str]
    error_lines: list[str]
    last_line: str

    @property
    def last_traceback(self) -> TracebackBlock | None:
        return self.tracebacks[-1] if self.tracebacks else None

    @property
    def stack_files(self) -> list[str]:
        """Our source files (under /code/) in the last traceback, outermost first."""
        tb = self.last_traceback
        if tb is None:
            return []
        seen: list[str] = []
        for f in tb.frames:
            if f.file.startswith(CODE_ROOT):
                rel = f.file[len(CODE_ROOT) :]
                if rel not in seen:
                    seen.append(rel)
        return seen


def own_frames(ex: LogExtract) -> list[StackFrame]:
    """Frames of our code (under /code/) in the last traceback, outermost first."""
    tb = ex.last_traceback
    if tb is None:
        return []
    return [
        StackFrame(file=f.file[len(CODE_ROOT) :], line=f.line, func=f.func)
        for f in tb.frames
        if f.file.startswith(CODE_ROOT) and f.line > 0
    ]


def strip_timestamp(line: str) -> str:
    return _TIMESTAMP.sub("", line).rstrip()


def normalise(text: str) -> str:
    for pattern, repl in _NORMALISE:
        text = pattern.sub(repl, text)
    return text


def _dedup(lines: list[str], limit: int) -> list[str]:
    out: list[str] = []
    for line in lines:
        if line and line not in out:
            out.append(line)
        if len(out) >= limit:
            break
    return out


def traceback_blocks(lines: list[str]) -> list[TracebackBlock]:
    """Every Python traceback in `lines`, in order. Chained exceptions are separate blocks."""
    blocks: list[TracebackBlock] = []
    i = 0
    while i < len(lines):
        if lines[i].strip() != TRACEBACK_START:
            i += 1
            continue
        body = [lines[i].rstrip()]
        frames: list[Frame] = []
        i += 1
        exception = ""
        while i < len(lines):
            raw = lines[i].rstrip()
            if raw.startswith((" ", "\t")):  # frame, source line or caret line
                body.append(raw)
                m = _FRAME.match(raw)
                if m:
                    frames.append(Frame(file=m["file"], line=int(m["line"]), func=m["func"]))
                i += 1
                continue
            if raw.strip() == "":
                i += 1
                continue
            exception = strip_timestamp(raw)
            body.append(raw)
            i += 1
            break
        blocks.append(TracebackBlock(lines=body, frames=frames, exception=exception))
    return blocks


def extract(text: str) -> LogExtract:
    lines = text.splitlines()
    warn: list[str] = []
    error: list[str] = []
    for raw in lines:
        line = strip_timestamp(raw)
        m = _LEVEL.match(line)
        if not m:
            continue
        (warn if m.group(1).startswith("WARN") else error).append(line)
    non_empty = [strip_timestamp(line) for line in lines if line.strip()]
    return LogExtract(
        tracebacks=traceback_blocks(lines),
        warn_lines=_dedup(warn, MAX_WARN),
        error_lines=_dedup(error, MAX_ERROR),
        last_line=non_empty[-1] if non_empty else "",
    )


def python_signature(ex: LogExtract) -> str:
    """Exception line of the last traceback + our frames, normalised."""
    tb = ex.last_traceback
    if tb is None:
        return ""
    ours = [f for f in tb.frames if f.file.startswith(CODE_ROOT)]
    frames = [f"  {f.file[len(CODE_ROOT) :]}:{f.line} in {f.func}" for f in ours]
    return normalise("\n".join([tb.exception, *frames]))[:MAX_SIGNATURE]


def oom_signature(step: str, ex: LogExtract | None) -> str:
    last = ex.last_line if ex else ""
    return normalise(f"OOMKilled exit 137 in step {step}; log ends: {last}")[:MAX_SIGNATURE]


def generic_signature(step: str, message: str | None, ex: LogExtract | None) -> str:
    """No traceback and not OOM: the node message plus the last error line, if any."""
    parts = [f"step {step} failed"]
    if message:
        parts.append(message)
    if ex and ex.error_lines:
        parts.append(ex.error_lines[-1])
    return normalise("; ".join(parts))[:MAX_SIGNATURE]


def build_llm_context(
    step: str,
    workflow_run: str,
    log_time: datetime | None,
    log_path: str | None,
    lines: list[str],
    window: int = 100,
) -> str:
    """The v3 `_build_llm_context`: header + the lines around the error.

    With a traceback: `window` lines from its start. Otherwise: the last `window`
    meaningful error lines, or the log tail when there are none (e.g. an OOM kill).
    """
    starts = [i for i, line in enumerate(lines) if line.strip() == TRACEBACK_START]
    if starts:
        body = lines[starts[-1] : starts[-1] + window]
    else:
        meaningful = [line for line in lines if is_meaningful_error(line)]
        body = meaningful[-window:] if meaningful else lines[-window:]
    header = (
        "=== WORKFLOW FAILURE CONTEXT ===\n"
        f"workflow_run : {workflow_run}\n"
        f"failed_step  : {step}\n"
        f"log_time     : {log_time.isoformat() if log_time else 'unknown'}\n"
        f"log_path     : {log_path or 'unknown'}\n"
        f"{'=' * 40}\n"
    )
    text = header + "\n".join(strip_timestamp(line) for line in body)
    return text[:MAX_CONTEXT]


_MEANINGFUL = ("ERROR", "Exception", "Traceback", "FAILED", "Error:", "raise ", "assert ")


def is_meaningful_error(line: str) -> bool:
    return any(k in line for k in _MEANINGFUL)
