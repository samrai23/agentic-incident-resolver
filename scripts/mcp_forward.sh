#!/usr/bin/env bash
# Port-forward the in-cluster MCP servers to localhost, for laptop runs of the copilot
# (`python -m pipeline.aiops_pipeline`, HolmesGPT, notebooks). Ctrl-C stops all of them.
#
#   scripts/mcp_forward.sh
#
# Ports match the MCP_*_URL defaults in config/config.yaml. Loopback only.
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

FORWARDS=(
  "argo-workflows-mcp 18001:8001"
  "log-mcp 18002:8002"
  "data-quality-mcp 18003:8003"
  "historical-inc-mcp 18004:8004"
  "kubernetes-mcp-server 18080:8080"
  "servicenow-mcp 18005:8005"
  "github-mcp 8082:8082"
  "github-mcp-writer 8083:8083"
)
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT INT TERM
for entry in "${FORWARDS[@]}"; do
  read -r svc ports <<<"$entry"
  if ! k -n aiops get svc "$svc" >/dev/null 2>&1; then
    warn "service $svc not found; skipped"
    continue
  fi
  kubectl --context "$KCTX" -n aiops port-forward --address 127.0.0.1 "svc/$svc" "$ports" >/dev/null &
  pids+=("$!")
  log "$svc -> http://localhost:${ports%%:*}/"
done
(( ${#pids[@]} )) || die "no MCP services found (make cluster-up)"
log "forwarding ${#pids[@]} MCP servers; Ctrl-C to stop"
wait
