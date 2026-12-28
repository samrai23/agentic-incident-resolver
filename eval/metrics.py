"""Pure metric functions: no I/O, no models, easy to test by hand."""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence

from pydantic import BaseModel


class Rate(BaseModel):
    """`hits` out of `n`. `value` is None when there is nothing to score."""

    hits: int
    n: int

    @property
    def value(self) -> float | None:
        return self.hits / self.n if self.n else None

    def text(self) -> str:
        v = self.value
        return "n/a (0 cases)" if v is None else f"{v:.0%} ({self.hits}/{self.n})"


def rate(flags: Iterable[bool]) -> Rate:
    items = list(flags)
    return Rate(hits=sum(1 for f in items if f), n=len(items))


def hit_at_k(retrieved: Sequence[str | None], relevant: str, k: int = 3) -> bool:
    """True when any of the top-k retrieved labels equals the relevant one."""
    return relevant in list(retrieved)[:k]


def reciprocal_rank(retrieved: Sequence[str | None], relevant: str) -> float:
    for i, label in enumerate(retrieved, start=1):
        if label == relevant:
            return 1.0 / i
    return 0.0


def confusion(pairs: Iterable[tuple[str, str]]) -> dict[str, dict[str, int]]:
    """{expected: {predicted: count}} for (expected, predicted) pairs."""
    out: dict[str, dict[str, int]] = {}
    for expected, predicted in pairs:
        row = out.setdefault(expected, {})
        row[predicted] = row.get(predicted, 0) + 1
    return out


def percentile(values: Sequence[float], q: float) -> float | None:
    """Linear-interpolated percentile (q in 0..100), as numpy's default."""
    data = sorted(v for v in values if v is not None and not math.isnan(v))
    if not data:
        return None
    if len(data) == 1:
        return data[0]
    pos = (len(data) - 1) * q / 100.0
    lo, hi = math.floor(pos), math.ceil(pos)
    return data[lo] + (data[hi] - data[lo]) * (pos - lo)


class CalibrationCase(BaseModel):
    """One incident as the router sees it, plus whether a one-shot diagnosis got it right."""

    similarity: float
    step_match: bool
    forced: bool = False  # routed one-shot by a rule, whatever the threshold (OOM rule)
    blocked: bool = False  # routed novel by a rule, whatever the threshold (deploy rule)
    one_shot_correct: bool


class CalibrationPoint(BaseModel):
    threshold: float
    one_shot: int
    total: int
    correct: int

    @property
    def one_shot_rate(self) -> float:
        return self.one_shot / self.total if self.total else 0.0

    @property
    def accuracy(self) -> float | None:
        return self.correct / self.one_shot if self.one_shot else None


def routed_one_shot(case: CalibrationCase, threshold: float) -> bool:
    """The router's rules (pipeline/investigation/router.py) at a given threshold."""
    if case.blocked:
        return False
    if case.forced:
        return True
    return case.similarity >= threshold and case.step_match


def thresholds(start: float = 0.5, stop: float = 0.9, step: float = 0.05) -> list[float]:
    n = round((stop - start) / step)
    return [round(start + i * step, 4) for i in range(n + 1)]


def sweep(cases: Sequence[CalibrationCase], grid: Sequence[float]) -> list[CalibrationPoint]:
    points = []
    for t in grid:
        chosen = [c for c in cases if routed_one_shot(c, t)]
        points.append(
            CalibrationPoint(
                threshold=t,
                one_shot=len(chosen),
                total=len(cases),
                correct=sum(1 for c in chosen if c.one_shot_correct),
            )
        )
    return points


class Recommendation(BaseModel):
    threshold: float | None
    reason: str


def recommend(
    points: Sequence[CalibrationPoint], target_accuracy: float, min_cases: int
) -> Recommendation:
    """A threshold is eligible when one-shot accuracy meets the target there and at every
    higher threshold (each with at least `min_cases` one-shot cases), so the choice does not
    rest on a lucky dip. Among eligible thresholds, take the one that sends the most
    incidents down the cheap one-shot path; when several tie, the highest of them, which
    keeps the widest margin against unseen failures for the same one-shot rate."""
    ordered = sorted(points, key=lambda p: p.threshold)

    def ok(p: CalibrationPoint) -> bool:
        return p.one_shot < min_cases or (p.accuracy or 0.0) >= target_accuracy

    eligible = [
        p
        for i, p in enumerate(ordered)
        if p.one_shot >= min_cases and all(ok(q) for q in ordered[i:])
    ]
    if not eligible:
        return Recommendation(
            threshold=None,
            reason=f"no threshold reaches {target_accuracy:.0%} one-shot accuracy with at least "
            f"{min_cases} one-shot cases; keep the current threshold and collect more data",
        )
    best_rate = max(p.one_shot for p in eligible)
    p = max((q for q in eligible if q.one_shot == best_rate), key=lambda q: q.threshold)
    return Recommendation(
        threshold=p.threshold,
        reason=f"highest one-shot rate ({p.one_shot_rate:.0%}) with one-shot accuracy of at "
        f"least {target_accuracy:.0%} here and at every higher threshold ({p.correct}/"
        f"{p.one_shot} at {p.threshold:.2f}); the highest threshold giving that rate",
    )
