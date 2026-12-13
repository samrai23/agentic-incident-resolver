"""Build the hybrid incident index (v3 `rag_index_builder`, BUILD_SPEC 11).

Document text (normalised, see `normalise.py`):

    pipeline | failed_step | error_signature | root_cause_category | rca

`error_signature` falls back to the alert's FINAL_MESSAGE when no logs were archived, so
old incidents still say *what* failed.

Artifacts (`kb/index/`):

    faiss.index    IndexFlatIP over L2-normalised vectors (inner product = cosine)
    bm25.json      BM25 token lists (the BM25Okapi model is rebuilt from them on load;
                   no pickle is ever deserialised from object storage)
    meta.json      one entry per row: what a hit returns, plus the document text
    manifest.json  model, dim, rows, build time, source report, content hash (written last)

Exact search over a flat index is the right tool at this scale (hundreds to tens of
thousands of incidents); an approximate index would only add recall loss.
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from datetime import datetime, timezone

import numpy as np
from pydantic import BaseModel

from pipeline.knowledge.embedder import Embedder
from pipeline.knowledge.normalise import normalise, tokens
from pipeline.models import EnrichedIncident, KbManifest

log = logging.getLogger(__name__)

FAISS_FILE = "faiss.index"
BM25_FILE = "bm25.json"
META_FILE = "meta.json"
MANIFEST_FILE = "manifest.json"
INDEX_FILES = (FAISS_FILE, BM25_FILE, META_FILE)  # the manifest is written after these


class IndexRow(BaseModel):
    """What the index keeps per incident (meta.json)."""

    inc_id: str
    created_at: datetime
    pipeline: str | None
    failed_step: str | None
    failure_kind: str | None
    error_signature: str
    root_cause_category: str
    rca: str
    steps_to_resolve: str
    log_key: str | None
    enrichment_status: str
    doc: str


class BuiltIndex(BaseModel):
    manifest: KbManifest
    files: dict[str, bytes]  # INDEX_FILES -> content


def signature_or_alert(inc: EnrichedIncident) -> str:
    if inc.error_signature:
        return inc.error_signature
    if inc.final_message:
        return f"alert: {inc.final_message}"
    return ""


def document_text(inc: EnrichedIncident) -> str:
    parts = [
        inc.pipeline or "",
        inc.failed_step or "",
        signature_or_alert(inc),
        inc.root_cause_category,
        inc.rca,
    ]
    return normalise(" | ".join(parts))


def query_text(pipeline: str | None, failed_step: str | None, error_signature: str) -> str:
    """The query side of `document_text` (what an investigation knows before an RCA)."""
    return normalise(" | ".join([pipeline or "", failed_step or "", error_signature]))


def content_hash(model: str, docs: list[str], ids: list[str]) -> str:
    h = hashlib.sha256(model.encode())
    for inc_id, doc in zip(ids, docs, strict=True):
        h.update(b"\0" + inc_id.encode() + b"\0" + doc.encode())
    return h.hexdigest()


def build_index(
    incidents: list[EnrichedIncident],
    embedder: Embedder,
    *,
    source_report: str,
    enrichment: dict[str, int] | None = None,
) -> BuiltIndex:
    import faiss  # heavy; only the builder and retriever need it

    rows = [
        IndexRow(
            inc_id=i.inc_id,
            created_at=i.created_at,
            pipeline=i.pipeline,
            failed_step=i.failed_step,
            failure_kind=i.failure_kind,
            error_signature=signature_or_alert(i),
            root_cause_category=i.root_cause_category,
            rca=i.rca,
            steps_to_resolve=i.steps_to_resolve,
            log_key=i.log_key,
            enrichment_status=i.enrichment_status,
            doc=document_text(i),
        )
        for i in incidents
    ]
    docs = [r.doc for r in rows]
    vectors = embedder.embed(docs) if docs else np.zeros((0, embedder.dim), dtype=np.float32)
    index = faiss.IndexFlatIP(embedder.dim)
    if len(vectors):
        index.add(np.ascontiguousarray(vectors, dtype=np.float32))

    build_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"
    manifest = KbManifest(
        build_id=build_id,
        embedding_model=embedder.model_name,
        embedding_dim=embedder.dim,
        rows=len(rows),
        built_at=datetime.now(timezone.utc),
        source_report=source_report,
        content_hash=content_hash(embedder.model_name, docs, [r.inc_id for r in rows]),
        enrichment=enrichment or {},
    )
    files = {
        FAISS_FILE: faiss.serialize_index(index).tobytes(),
        BM25_FILE: json.dumps(
            {"build_id": build_id, "tokens": [tokens(d) for d in docs]}, separators=(",", ":")
        ).encode(),
        META_FILE: json.dumps(
            {"build_id": build_id, "rows": [r.model_dump(mode="json") for r in rows]},
            indent=1,
        ).encode(),
    }
    log.info(
        "knowledge index built",
        extra={"build_id": build_id, "rows": len(rows), "model": embedder.model_name},
    )
    return BuiltIndex(manifest=manifest, files=files)
