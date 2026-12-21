"""The single definition of "the aiops pipeline run for issue X".

Both triggers (the Argo Events Sensor and the NerdGraph poller) name the workflow
`aiops-pipeline-<issueId lower-cased>`. Kubernetes refuses a second object with the same name, so
whichever trigger arrives second gets `AlreadyExists` and does nothing: exactly-once
pipeline run per issue without any shared lock. `argo/sensor.yaml` mirrors
these constants; `tests/unit/test_triage_submission.py` keeps the two in step.
"""

from __future__ import annotations

import json
import re
from typing import Any, Literal

from pipeline.models import IssueWebhookPayload

TEMPLATE_NAME = "aiops-incident-pipeline"
NAME_PREFIX = "aiops-pipeline-"
PAYLOAD_PARAM = "webhook-payload"
LABEL_TRIGGER = "incident-copilot/trigger"
LABEL_ISSUE = "incident-copilot/issue-id"
# Issue ids the copilot API invents when no New Relic issue is known (POST /triage).
MANUAL_PREFIX = "manual-"
# The Sensor's Go template for metadata.name (must produce the same string).
SENSOR_NAME_TEMPLATE = "aiops-pipeline-{{ .Input.body.issueId | lower }}"

# Issue ids accepted by both triggers (the Sensor filters on this exact pattern). With the
# prefix the name stays a valid DNS-1123 label (<= 63 chars), like a Kubernetes name must.
ISSUE_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9-]{0,46}[A-Za-z0-9]$"
_ISSUE_ID = re.compile(ISSUE_ID_PATTERN)


def triage_workflow_name(issue_id: str) -> str:
    if not _ISSUE_ID.match(issue_id):
        raise ValueError(f"issue id {issue_id!r} can't form a valid workflow name")
    return NAME_PREFIX + issue_id.lower()


def build_triage_workflow(
    payload: IssueWebhookPayload,
    namespace: str,
    trigger: Literal["sensor", "poller", "manual"],
) -> dict[str, Any]:
    """The Workflow object (as the Argo API expects it) for one issue."""
    name = triage_workflow_name(payload.issue_id)
    return {
        "apiVersion": "argoproj.io/v1alpha1",
        "kind": "Workflow",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": {LABEL_TRIGGER: trigger, LABEL_ISSUE: payload.issue_id.lower()},
        },
        "spec": {
            "workflowTemplateRef": {"name": TEMPLATE_NAME},
            "arguments": {
                "parameters": [
                    {"name": PAYLOAD_PARAM, "value": json.dumps(payload.wire(), sort_keys=True)}
                ]
            },
        },
    }
