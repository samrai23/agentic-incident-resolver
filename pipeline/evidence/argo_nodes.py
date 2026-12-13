"""Failed steps of a workflow, from the Argo API or rebuilt from the S3 log archive.

Rules (BUILD_SPEC 10.1):
* failed nodes are `type == Pod` with `phase in {Failed, Error}`; exit code 1 is never
  required (an OOM kill is 137 and has no traceback);
* `primary` is the **last attempt** of the **first failing step in step order**;
* exit-handler steps (`steps_to_ignore`) report failures but never cause them.

Once Argo drops a workflow (TTL), the S3 archive still holds every pod's `main.log`, and
the exit handler's `record-failure` log holds FINAL_MESSAGE, which names every failed node
with its message ("OOMKilled (exit code 137)", "main: Error (exit code 1)"). That is
enough to rebuild the same `FailedNode`s.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any

from pipeline.clients.logstore import LogObject
from pipeline.models import FailedNode, FailureKind

FAILED_PHASES = ("Failed", "Error")
_ATTEMPT = re.compile(r"\((\d+)\)$")
_EXIT = re.compile(r"^(?:[\w-]+:\s+)?(?P<reason>[A-Za-z][\w-]*)\s+\(exit code (?P<code>-?\d+)\)")
_FINAL_ENTRY = re.compile(
    r"(?P<display>[^\[\];]+?) \[(?P<template>[^\]]*)\] (?P<phase>Failed|Error): "
    r"(?P<message>.*?)(?=; [^;\[\]]+? \[[^\]]*\] (?:Failed|Error): |$)"
)
_STRUCTURAL = ("No more retries left", "child '")
FINAL_MESSAGE_PREFIX = "FINAL_MESSAGE="
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _ts(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def parse_exit(message: str | None) -> tuple[str | None, int | None]:
    """'OOMKilled (exit code 137)' -> ('OOMKilled', 137).

    'main: Error (exit code 1)' -> ('Error', 1).
    """
    if not message:
        return None, None
    m = _EXIT.match(message.strip())
    if not m:
        return None, None
    return m["reason"], int(m["code"])


def attempt_of(display_name: str) -> int:
    m = _ATTEMPT.search(display_name)
    return int(m.group(1)) + 1 if m else 1


def pod_name(workflow: str, node: dict[str, Any]) -> str:
    """Argo POD_NAMES=v2: <workflow>-<template>-<node id hash>."""
    node_id = node.get("id", "")
    suffix = node_id[len(workflow) + 1 :] if node_id.startswith(workflow + "-") else node_id
    template = node.get("templateName") or ""
    return f"{workflow}-{template}-{suffix}" if template else node_id


def _log_key(node: dict[str, Any]) -> str | None:
    for art in (node.get("outputs") or {}).get("artifacts") or []:
        if art.get("name") == "main-logs":
            return (art.get("s3") or {}).get("key")
    return None


# ----------------------------------------------------------------------------- Argo API
def failed_nodes_from_workflow(
    wf: dict[str, Any], ignore: tuple[str, ...] = ()
) -> list[FailedNode]:
    workflow = wf.get("metadata", {}).get("name", "")
    out: list[FailedNode] = []
    for node in (wf.get("status", {}).get("nodes") or {}).values():
        if node.get("type") != "Pod" or node.get("phase") not in FAILED_PHASES:
            continue
        template = node.get("templateName") or ""
        if template in ignore:
            continue
        display = node.get("displayName") or template
        reason, code = parse_exit(node.get("message"))
        exit_code = (node.get("outputs") or {}).get("exitCode")
        out.append(
            FailedNode(
                node_id=node.get("id", ""),
                step=_ATTEMPT.sub("", display),
                template=template,
                phase=node["phase"],
                exit_code=int(exit_code) if exit_code not in (None, "") else code,
                termination_reason=reason,
                message=node.get("message"),
                attempt=attempt_of(display),
                started_at=_ts(node.get("startedAt")),
                finished_at=_ts(node.get("finishedAt")),
                pod_name=pod_name(workflow, node),
                log_key=_log_key(node),
            )
        )
    return sorted(out, key=lambda n: (n.started_at is None, n.started_at or _EPOCH, n.attempt))


def final_message_of(wf: dict[str, Any]) -> str | None:
    for p in (wf.get("status", {}).get("outputs") or {}).get("parameters") or []:
        if p.get("name") == "FINAL_MESSAGE":
            return p.get("value")
    return None


# ----------------------------------------------------------------------------- S3 archive
def parse_final_message(text: str) -> list[tuple[str, str, str, str]]:
    """Entries (display, template, phase, message) of pod-level failures in FINAL_MESSAGE."""
    entries = []
    for m in _FINAL_ENTRY.finditer(text.strip()):
        display, template, phase, message = (
            m["display"].strip(),
            m["template"].strip(),
            m["phase"],
            m["message"].strip(),
        )
        if not template or template == "main" or message.startswith(_STRUCTURAL):
            continue
        entries.append((display, template, phase, message))
    return entries


def final_message_from_log(log_text: str) -> str | None:
    for line in reversed(log_text.splitlines()):
        idx = line.find(FINAL_MESSAGE_PREFIX)
        if idx != -1:
            return line[idx + len(FINAL_MESSAGE_PREFIX) :].strip()
    return None


def failed_nodes_from_archive(
    objects: list[LogObject],
    final_message: str | None,
    ignore: tuple[str, ...] = (),
) -> list[FailedNode]:
    """Rebuild failed nodes from archived logs (+ FINAL_MESSAGE when it was recorded).

    Attempts of a step are its pods in creation order. Without FINAL_MESSAGE the failed
    step can't be known for sure, so the last step that ran is reported (phase Failed,
    exit code unknown) and the caller relies on the log content.
    """
    by_step: dict[str, list[LogObject]] = {}
    for obj in sorted(objects, key=lambda o: (o.last_modified, o.key)):
        if obj.step not in ignore:
            by_step.setdefault(obj.step, []).append(obj)
    entries = parse_final_message(final_message) if final_message else []
    if not objects or (not by_step and not entries):
        return []

    def node(obj: LogObject, attempt: int, phase: str, message: str | None) -> FailedNode:
        reason, code = parse_exit(message)
        return FailedNode(
            node_id=f"{obj.workflow}-{obj.pod.rsplit('-', 1)[-1]}",  # Argo node id = <wf>-<hash>
            step=obj.step,
            template=obj.step,
            phase=phase,  # type: ignore[arg-type]
            exit_code=code,
            termination_reason=reason,
            message=message,
            attempt=attempt,
            started_at=None,
            finished_at=obj.last_modified,
            pod_name=obj.pod,
            log_key=obj.key,
        )

    workflow = objects[0].workflow

    def podless(template: str, attempt: int, phase: str, message: str | None) -> FailedNode:
        reason, code = parse_exit(message)
        return FailedNode(
            node_id=f"{workflow}-{template}-{attempt}",
            step=template,
            template=template,
            phase=phase,  # type: ignore[arg-type]
            exit_code=code,
            termination_reason=reason,
            message=message,
            attempt=attempt,
            started_at=None,
            finished_at=None,
            pod_name=None,
            log_key=None,
        )

    out: list[FailedNode] = []
    if entries:
        for display, template, phase, message in entries:
            pods = by_step.get(template) or []
            idx = attempt_of(display) - 1
            if 0 <= idx < len(pods):
                out.append(node(pods[idx], idx + 1, phase, message))
            elif pods and not _ATTEMPT.search(display):
                out.append(node(pods[-1], len(pods), phase, message))
            elif not pods and template not in ignore:
                # The pod never ran (image pull, quota, unschedulable): no log was
                # archived, but FINAL_MESSAGE still names the step and the reason.
                out.append(podless(template, attempt_of(display), phase, message))
        unique = {n.pod_name or n.node_id: n for n in out}  # one node per pod
        return sorted(unique.values(), key=lambda n: (n.finished_at or _EPOCH, n.attempt))
    if not by_step:
        return []
    last_step = max(by_step, key=lambda s: by_step[s][-1].last_modified)
    pods = by_step[last_step]
    return [node(p, i + 1, "Failed", None) for i, p in enumerate(pods)]


# ----------------------------------------------------------------------------- selection
def select_primary(nodes: list[FailedNode], step_order: list[str]) -> FailedNode | None:
    """Last attempt of the first failing step in step order (unknown steps go last)."""
    if not nodes:
        return None
    rank = {s: i for i, s in enumerate(step_order)}

    def first_seen(n: FailedNode) -> tuple[int, int]:
        return (rank.get(n.step, len(rank)), 0)

    first_step = min(nodes, key=first_seen).step
    attempts = [n for n in nodes if n.step == first_step]
    return max(attempts, key=lambda n: n.attempt)


def classify(
    primary: FailedNode | None, exception_type: str | None, has_traceback: bool
) -> FailureKind:
    if primary is not None:
        if primary.termination_reason == "OOMKilled" or primary.exit_code == 137:
            return "oom_killed"
        msg = primary.message or ""
        if "ImagePull" in msg or "ErrImagePull" in msg:
            return "image_pull"
    if exception_type and ("Timeout" in exception_type or exception_type.endswith("TimedOut")):
        return "timeout"
    if has_traceback:
        return "python_exception"
    return "unknown"
