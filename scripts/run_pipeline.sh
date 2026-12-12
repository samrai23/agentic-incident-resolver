#!/usr/bin/env bash
# Submit a pipeline workflow for a client.
#
#   scripts/run_pipeline.sh <pipeline> [client] [--wait]
#   scripts/run_pipeline.sh sales-forecast              # client defaults to freshmart
#   scripts/run_pipeline.sh promo-uplift urbancart --wait
#
# Prints WORKFLOW=<name>. With --wait, waits for completion and prints the phase, the
# failed step(s) and FINAL_MESSAGE; exits 0 on Succeeded, 3 on Failed/Error.
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
need kubectl

pipeline="${1:-}"; shift || true
client=""; wait=0
for a in "$@"; do
  case "$a" in
    --wait) wait=1 ;;
    -*) die "unknown flag $a" ;;
    *) client="$a" ;;
  esac
done

case "$pipeline" in
  sales-forecast) client="${client:-freshmart}" ;;
  promo-uplift)   client="${client:-urbancart}" ;;
  *) die "usage: run_pipeline.sh <sales-forecast|promo-uplift> [client] [--wait]" ;;
esac
case "$client" in
  freshmart) team=forecasting ;;
  urbancart) team=promo-analytics ;;
  *) die "unknown client '$client'" ;;
esac
ns="pl-${client}-ns"

name="$(k create -o jsonpath='{.metadata.name}' -f - <<YAML
apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  generateName: ${pipeline}-
  namespace: ${ns}
  labels:
    incident-copilot/pipeline: ${pipeline}
    incident-copilot/client: ${client}
    incident-copilot/team: ${team}
spec:
  workflowTemplateRef:
    name: ${pipeline}
  arguments:
    parameters:
      - name: client
        value: ${client}
YAML
)"
echo "WORKFLOW=${name}"
echo "NAMESPACE=${ns}"
[[ $wait -eq 1 ]] || exit 0

timeout_s="${RUN_TIMEOUT_S:-900}"
start=$(date +%s)
phase=""
while :; do
  phase="$(k -n "$ns" get workflow "$name" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  case "$phase" in Succeeded|Failed|Error) break ;; esac
  (( $(date +%s) - start > timeout_s )) && die "timed out after ${timeout_s}s (phase=${phase:-Pending})"
  sleep 5
done

echo "PHASE=${phase}"
k -n "$ns" get workflow "$name" -o json | "$PY" -c '
import json, sys
wf = json.load(sys.stdin)
st = wf.get("status", {})
name = wf["metadata"]["name"]
nodes = sorted(st.get("nodes", {}).values(), key=lambda n: n.get("startedAt") or "")
for n in nodes:
    if n.get("type") == "Pod" and n.get("phase") in ("Failed", "Error"):
        tmpl = n.get("templateName")
        # POD_NAMES=v2: <workflow>-<template>-<hash>, where the node id is <workflow>-<hash>
        pod = "%s-%s-%s" % (name, tmpl, n["id"].rsplit("-", 1)[-1])
        print("FAILED_STEP=%s pod=%s msg=%s" % (tmpl, pod, n.get("message")))
for p in (st.get("outputs") or {}).get("parameters") or []:
    if p.get("name") == "FINAL_MESSAGE":
        print("FINAL_MESSAGE=" + (p.get("value") or ""))
'
[[ "$phase" == "Succeeded" ]] || exit 3
