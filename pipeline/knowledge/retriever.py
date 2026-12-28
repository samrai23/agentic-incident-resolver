"""Search the incident index: dense (FAISS) + sparse (BM25), fused with RRF.

* **Ranking** uses reciprocal-rank fusion, `score = Σ 1 / (k + rank)` with `k = 60`, over
  the dense and the BM25 rankings. Ranks, not raw scores, are fused, so the two scales
  never need calibrating against each other.
* **Similarity** for the router is the **dense cosine** of each hit (kept separately):
  a fused score says "best of these", the cosine says "how close in absolute terms".
* The retriever refuses an index built with another embedding model (different vector
  space): it raises `IndexModelMismatch` instead of returning meaningless neighbours.
* An empty or missing knowledge base is not an error: `search` returns no hits, which
  the router reads as similarity 0.

`ReloadingRetriever` serves a long-lived process (the incident-history MCP server): it
checks `manifest.json` at most every `interval_s` and swaps in a new index when the
`build_id` changes. A failed reload keeps the old index serving.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Literal

import numpy as np

from pipeline.clients.objectstore import ObjectStore
from pipeline.knowledge.embedder import Embedder
from pipeline.knowledge.index_builder import (
    BM25_FILE,
    FAISS_FILE,
    MANIFEST_FILE,
    META_FILE,
    IndexRow,
    query_text,
)
from pipeline.knowledge.normalise import normalise, tokens
from pipeline.models import HistoricalIncident, KbManifest

log = logging.getLogger(__name__)

RRF_K = 60


SearchMode = Literal["hybrid", "dense", "bm25"]


class IndexModelMismatch(RuntimeError):
    pass


class IndexCorrupt(RuntimeError):
    pass


class Retriever:
    def __init__(
        self,
        manifest: KbManifest | None,
        index,  # faiss.Index | None
        token_lists: list[list[str]],
        rows: list[IndexRow],
        embedder: Embedder,
    ) -> None:
        from rank_bm25 import BM25Okapi

        self.manifest = manifest
        self.rows = rows
        self.embedder = embedder
        self._index = index
        # BM25Okapi divides by the corpus size; an empty corpus has no model.
        self._bm25 = BM25Okapi(token_lists) if rows and any(token_lists) else None

    # ------------------------------------------------------------------ loading
    @classmethod
    def empty(cls, embedder: Embedder) -> Retriever:
        return cls(None, None, [], [], embedder)

    @classmethod
    def from_files(
        cls, manifest: KbManifest, files: dict[str, bytes], embedder: Embedder
    ) -> Retriever:
        import faiss

        if manifest.embedding_model != embedder.model_name:
            raise IndexModelMismatch(
                f"index was built with {manifest.embedding_model!r}; this process embeds "
                f"with {embedder.model_name!r}. Rebuild the index (make kb-refresh) or set "
                "EMBEDDING_MODEL to match."
            )
        meta = json.loads(files[META_FILE])
        bm25 = json.loads(files[BM25_FILE])
        index = faiss.deserialize_index(np.frombuffer(files[FAISS_FILE], dtype=np.uint8))
        rows = [IndexRow.model_validate(r) for r in meta["rows"]]
        ids = {meta.get("build_id"), bm25.get("build_id")}
        if ids != {manifest.build_id}:
            raise IndexCorrupt(f"index files belong to builds {sorted(map(str, ids))}")
        if not (index.ntotal == len(rows) == len(bm25["tokens"]) == manifest.rows):
            raise IndexCorrupt(
                f"row counts disagree: faiss={index.ntotal} meta={len(rows)} "
                f"bm25={len(bm25['tokens'])} manifest={manifest.rows}"
            )
        if index.d != embedder.dim:
            raise IndexModelMismatch(f"index dim {index.d} != embedder dim {embedder.dim}")
        return cls(manifest, index, bm25["tokens"], rows, embedder)

    @classmethod
    def load(cls, store: ObjectStore, embedder: Embedder, prefix: str = "kb/") -> Retriever:
        """Load `<prefix>index/` from the store; an empty retriever if nothing was built yet."""
        base = f"{prefix.rstrip('/')}/index/"
        raw = store.get(base + MANIFEST_FILE)
        if raw is None:
            log.warning("no knowledge index yet; searches return nothing", extra={"at": base})
            return cls.empty(embedder)
        manifest = KbManifest.model_validate_json(raw)
        files: dict[str, bytes] = {}
        for name in (FAISS_FILE, BM25_FILE, META_FILE):
            data = store.get(base + name)
            if data is None:
                raise IndexCorrupt(f"{base}{name} is missing")
            files[name] = data
        return cls.from_files(manifest, files, embedder)

    # ------------------------------------------------------------------ search
    @property
    def size(self) -> int:
        return len(self.rows)

    def search(
        self,
        query: str,
        k: int = 5,
        *,
        pipeline: str | None = None,
        candidates: int = 50,
        mode: SearchMode = "hybrid",
    ) -> list[HistoricalIncident]:
        """Top-k incidents for a (raw or normalised) query text, best first.

        `mode` "hybrid" (the default, used by the copilot) fuses both rankings with RRF;
        "dense" and "bm25" rank by one side only. The evaluation compares the three."""
        if not self.rows or not query.strip():
            return []
        allowed = [i for i, r in enumerate(self.rows) if pipeline is None or r.pipeline == pipeline]
        if not allowed:
            return []
        q = normalise(query)

        # Dense: cosine with every allowed row (exact; the flat index is small).
        qv = self.embedder.embed([q])[0]
        n = self._index.ntotal
        sims, ids = self._index.search(np.ascontiguousarray(qv[None, :], dtype=np.float32), n)
        cosine = {int(i): float(s) for i, s in zip(ids[0], sims[0], strict=True) if i >= 0}
        dense_order = sorted(allowed, key=lambda i: -cosine.get(i, -1.0))[:candidates]
        dense_rank = {i: r + 1 for r, i in enumerate(dense_order)}

        # Sparse: BM25 over normalised tokens; only rows sharing a token get a rank.
        sparse_rank: dict[int, int] = {}
        q_tokens = tokens(q)
        if self._bm25 is not None and q_tokens:
            scores = self._bm25.get_scores(q_tokens)
            overlap = set(q_tokens)
            hits = [
                i for i in allowed if overlap.intersection(self._bm25_tokens(i)) and scores[i] > 0
            ]
            hits.sort(key=lambda i: -scores[i])
            sparse_rank = {i: r + 1 for r, i in enumerate(hits[:candidates])}

        sides = {
            "hybrid": (dense_rank, sparse_rank),
            "dense": (dense_rank,),
            "bm25": (sparse_rank,),
        }
        fused: dict[int, float] = {}
        for ranks in sides[mode]:
            for i, rank in ranks.items():
                fused[i] = fused.get(i, 0.0) + 1.0 / (RRF_K + rank)
        order = sorted(fused, key=lambda i: (-fused[i], -cosine.get(i, 0.0), self.rows[i].inc_id))
        return [self._hit(i, cosine, fused, dense_rank, sparse_rank) for i in order[:k]]

    def search_failure(
        self,
        pipeline: str | None,
        failed_step: str | None,
        error_signature: str,
        k: int = 5,
        *,
        mode: SearchMode = "hybrid",
    ) -> list[HistoricalIncident]:
        """Search with the query side of the document format."""
        return self.search(query_text(pipeline, failed_step, error_signature), k, mode=mode)

    def get(self, inc_id: str) -> IndexRow | None:
        return next((r for r in self.rows if r.inc_id == inc_id), None)

    # ------------------------------------------------------------------ helpers
    def _bm25_tokens(self, i: int) -> list[str]:
        assert self._bm25 is not None
        return list(self._bm25.doc_freqs[i])

    def _hit(self, i, cosine, fused, dense_rank, sparse_rank) -> HistoricalIncident:
        r = self.rows[i]
        return HistoricalIncident(
            inc_id=r.inc_id,
            created_at=r.created_at,
            pipeline=r.pipeline,
            failed_step=r.failed_step,
            error_signature=r.error_signature,
            root_cause_category=r.root_cause_category,
            rca=r.rca,
            steps_to_resolve=r.steps_to_resolve,
            dense_cosine=round(cosine.get(i, 0.0), 4),
            fused_score=round(fused[i], 6),
            dense_rank=dense_rank.get(i),
            sparse_rank=sparse_rank.get(i),
        )


class ReloadingRetriever:
    """A retriever that follows `manifest.json` (for long-running servers)."""

    def __init__(
        self,
        store: ObjectStore,
        embedder: Embedder,
        prefix: str = "kb/",
        interval_s: float = 30.0,
    ) -> None:
        self.store = store
        self.embedder = embedder
        self.prefix = prefix
        self.interval_s = interval_s
        self._lock = threading.Lock()
        self._current = Retriever.empty(embedder)
        self._etag: str | None = None
        self._checked = float("-inf")
        self.last_error: str | None = None
        self.reloads = 0

    @property
    def manifest_key(self) -> str:
        return f"{self.prefix.rstrip('/')}/index/{MANIFEST_FILE}"

    def get(self) -> Retriever:
        now = time.monotonic()
        if now - self._checked < self.interval_s:
            return self._current
        with self._lock:
            if now - self._checked < self.interval_s:
                return self._current
            self._checked = now
            try:
                etag = self.store.etag(self.manifest_key)
                if etag != self._etag:
                    fresh = Retriever.load(self.store, self.embedder, self.prefix)
                    if fresh.manifest is not None or etag is None:
                        self._current, self._etag = fresh, etag
                        self.reloads += 1
                        log.info(
                            "knowledge index loaded",
                            extra={
                                "build_id": fresh.manifest.build_id if fresh.manifest else None,
                                "rows": fresh.size,
                            },
                        )
                self.last_error = None
            except Exception as exc:  # keep serving the previous index
                self.last_error = f"{type(exc).__name__}: {exc}"[:300]
                log.warning("knowledge index reload failed", extra={"error": self.last_error})
        return self._current
