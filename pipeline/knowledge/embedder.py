"""Text embeddings behind a protocol: fastembed (ONNX, CPU) for real, a hashing fake for tests.

`FastEmbedder` runs `BAAI/bge-small-en-v1.5` (384 dims) through fastembed, i.e. ONNX
Runtime on the CPU with no PyTorch. fastembed serves Qdrant's quantised ONNX export of
the model (~65 MB). Images bake the model into `EMBEDDING_CACHE_DIR` and set
`HF_HUB_OFFLINE=1`, so pods never download anything at run time.

Vectors are L2-normalised float32, so inner product = cosine (`faiss.IndexFlatIP`).
"""

from __future__ import annotations

import hashlib
import logging
from typing import Protocol

import numpy as np

from pipeline.knowledge.normalise import tokens
from pipeline.settings import Settings

log = logging.getLogger(__name__)


class Embedder(Protocol):
    model_name: str
    dim: int

    def embed(self, texts: list[str]) -> np.ndarray: ...  # (n, dim) float32, unit rows


def _unit(rows: np.ndarray) -> np.ndarray:
    rows = np.asarray(rows, dtype=np.float32)
    norms = np.linalg.norm(rows, axis=1, keepdims=True)
    return rows / np.where(norms == 0, 1.0, norms)


class FastEmbedder:
    def __init__(self, model_name: str, cache_dir: str | None = None, threads: int | None = None):
        from fastembed import TextEmbedding  # heavy (onnxruntime); only when embedding

        self.model_name = model_name
        self._model = TextEmbedding(model_name=model_name, cache_dir=cache_dir, threads=threads)
        self.dim = int(self._model.embedding_size)
        log.info("embedding model loaded", extra={"model": model_name, "dim": self.dim})

    @classmethod
    def from_settings(cls, s: Settings) -> FastEmbedder:
        return cls(s.embedding_model, cache_dir=s.embedding_cache_dir or None)

    def embed(self, texts: list[str]) -> np.ndarray:
        if not texts:
            return np.zeros((0, self.dim), dtype=np.float32)
        return _unit(np.stack(list(self._model.embed(texts, batch_size=64))))


class HashingEmbedder:
    """Deterministic bag-of-tokens vectors (feature hashing). Offline tests only:
    similar token sets give high cosine, so retrieval logic can be tested exactly."""

    def __init__(self, dim: int = 256, model_name: str = "test/hashing-256") -> None:
        self.dim = dim
        self.model_name = model_name

    def embed(self, texts: list[str]) -> np.ndarray:
        out = np.zeros((len(texts), self.dim), dtype=np.float32)
        for i, text in enumerate(texts):
            for tok in tokens(text):
                h = int.from_bytes(hashlib.blake2b(tok.encode(), digest_size=8).digest(), "big")
                out[i, h % self.dim] += 1.0 if (h >> 32) & 1 else -1.0
        return _unit(out)
