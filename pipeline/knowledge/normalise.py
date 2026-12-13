"""One normaliser for knowledge-base documents **and** queries (BUILD_SPEC section 11).

Two incidents caused by the same defect differ in run names, pod hashes, dates, ids and
the client they hit. Those tokens carry no meaning for "have we seen this before?" and
would only split the vocabulary, so both sides of a search pass through `normalise`:

    sales-forecast-x7k2p / sales-forecast-<run>  -> sales-forecast-<wf>
    1305269400 (pod hash), 2048000 (any 5+ digit number) -> <n>
    2026-03-24, 2026-03-24T10:34:18Z            -> <date>
    pl-freshmart-ns                               -> pl-<client>-ns
    s3://marts/freshmart/…, freshmart_mart        -> s3://marts/<client>/…, <client>_mart

Lower-casing comes first and whitespace is collapsed last. `tokens` is the BM25
tokenizer over the same text. The order of the rules matters (dates before numbers, runs
before hashes).

Run names: Argo appends 5 characters from `[a-z0-9]` to the workflow's generateName, and
some suffixes have no digit (`sales-forecast-pxxgx`). So a run is `<known pipeline>-<5>`
(pipelines from config/pipelines.yaml); for unknown names only suffixes containing a digit
count, which keeps step names such as `train-model` intact.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from functools import lru_cache

_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    # ISO dates and timestamps (already "<date>" when the evidence normaliser ran first).
    (re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[t ]\d{2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?z?)?\b"), "<date>"),
    (re.compile(r"\b\d{2}:\d{2}:\d{2}(?:[.,]\d+)?\b"), "<time>"),
    (
        re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I),
        "<uuid>",
    ),
    (re.compile(r"\b0x[0-9a-f]+\b", re.I), "<addr>"),
    # Argo run names of unknown pipelines: a 5-char suffix with a digit, or "<run>".
    (re.compile(r"\b([a-z][a-z0-9-]*?)-(?:<run>|(?=[a-z]*\d)[a-z0-9]{5})(?![a-z0-9])"), r"\1-<wf>"),
    # Client names in namespaces, mart paths and mart tables.
    (re.compile(r"\bpl-[a-z0-9][a-z0-9-]*?-ns\b"), "pl-<client>-ns"),
    (re.compile(r"\bmarts/[a-z0-9][a-z0-9_-]*/"), "marts/<client>/"),
    (re.compile(r"\b[a-z0-9]+_mart\b"), "<client>_mart"),
    # Pod hashes and other long numbers.
    (re.compile(r"\b\d{5,}\b"), "<n>"),
)
_SPACE = re.compile(r"\s+")
_TOKEN = re.compile(r"<[a-z]+>|[a-z0-9_]+(?:\.[a-z0-9_]+)*")

# Words that occur in almost every document and only add noise to BM25.
STOPWORDS = frozenset(
    [
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "by",
        "for",
        "from",
        "has",
        "in",
        "is",
        "it",
        "of",
        "on",
        "or",
        "that",
        "the",
        "this",
        "to",
        "was",
        "were",
        "with",
        "step",
        "failed",
        "failure",
        "error",
    ]
)


@lru_cache(maxsize=8)
def _run_rule(pipelines: tuple[str, ...]) -> re.Pattern[str] | None:
    if not pipelines:
        return None
    names = "|".join(re.escape(p) for p in sorted(pipelines, key=len, reverse=True))
    return re.compile(rf"\b({names})-[a-z0-9]{{5}}(?![a-z0-9])")


def _known_pipelines() -> tuple[str, ...]:
    try:
        from pipeline.catalog import get_catalog

        return tuple(get_catalog().pipelines)
    except Exception:  # no catalog (e.g. a bare notebook): the generic rule still applies
        return ()


def normalise(text: str, pipelines: Iterable[str] | None = None) -> str:
    """Canonical form of a document or query text."""
    out = (text or "").lower()
    rule = _run_rule(tuple(pipelines) if pipelines is not None else _known_pipelines())
    if rule is not None:
        out = rule.sub(r"\1-<wf>", out)
    for pattern, repl in _RULES:
        out = pattern.sub(repl, out)
    return _SPACE.sub(" ", out).strip()


def tokens(text: str) -> list[str]:
    """BM25 tokens of already-normalised text: identifiers, dotted names, placeholders."""
    return [t for t in _TOKEN.findall(text) if t not in STOPWORDS and len(t) > 1]
