"""Score and route: one-shot for known patterns, the novel path otherwise (BUILD_SPEC 12.2).

similarity = dense cosine of the top retrieved incident (0 with an empty knowledge base).

Rules, in order:
1. A recent deploy touched a file in the failing traceback -> novel. A deploy-caused
   failure needs the code read, whatever the history says.
2. An OOM kill whose top hit is a `resource_limits` incident -> one-shot (memory
   failures carry no traceback, so step + kind is the whole signature).
3. similarity >= threshold **and** the top hit failed at the same step -> one-shot.
4. Otherwise -> novel.
"""

from __future__ import annotations

from pipeline.models import HistoricalIncident, RouteDecision, WorkflowFailure


def deploy_touches_stack(failure: WorkflowFailure) -> list[str]:
    """Files changed by a recent deploy that also appear in the failing traceback."""
    stack = set(failure.stack_files) | {f.file for f in failure.stack_frames}
    touched = []
    for deploy in failure.recent_deploys:
        for path in deploy.files:
            if path in stack and path not in touched:
                touched.append(path)
    return touched


def route(
    failure: WorkflowFailure, similar: list[HistoricalIncident], threshold: float
) -> RouteDecision:
    top = similar[0] if similar else None
    similarity = round(float(top.dense_cosine), 4) if top else 0.0
    step = failure.failed_step
    step_match = bool(top and step and top.failed_step == step)
    base = {
        "similarity": similarity,
        "threshold": threshold,
        "top_inc": top.inc_id if top else None,
        "top_failed_step": top.failed_step if top else None,
        "top_category": top.root_cause_category if top else None,
        "failed_step": step,
        "step_match": step_match,
    }

    touched = deploy_touches_stack(failure)
    if touched:
        shas = ", ".join(d.sha[:7] for d in failure.recent_deploys if set(d.files) & set(touched))
        return RouteDecision(
            path="novel",
            override="deploy_touches_stack",
            reason=f"recent deploy {shas} changed {', '.join(touched)}, which is in the "
            "failing traceback: the code must be read",
            **base,
        )
    if (
        failure.failure_kind == "oom_killed"
        and top
        and top.root_cause_category == "resource_limits"
    ):
        return RouteDecision(
            path="one_shot",
            override="oom_known_resource_limits",
            reason=f"OOM kill and the top match {top.inc_id} is a resource_limits incident",
            **base,
        )
    if top is None:
        return RouteDecision(path="novel", reason="the knowledge base returned no incident", **base)
    if similarity >= threshold and step_match:
        return RouteDecision(
            path="one_shot",
            reason=f"top match {top.inc_id} has similarity {similarity:.3f} >= {threshold} "
            f"at the same step ({step})",
            **base,
        )
    if similarity < threshold:
        reason = f"top match {top.inc_id} similarity {similarity:.3f} < threshold {threshold}"
    else:
        reason = (
            f"top match {top.inc_id} is similar ({similarity:.3f}) but failed at "
            f"{top.failed_step or 'an unknown step'}, not {step or 'an unknown step'}"
        )
    return RouteDecision(path="novel", reason=reason, **base)
