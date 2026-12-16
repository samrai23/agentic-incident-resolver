#!/usr/bin/env bash
# Open MCP Inspector (in-cluster, preloaded with the four MCP servers) on 127.0.0.1.
#
#   scripts/mcp_ui.sh          # port-forwards 6274 (UI) + 6275 (Apps sandbox), Ctrl-C stops
#
# The Inspector prints a per-launch API token; the link below carries it, so the page opens
# already authorised. Bound to loopback only: the Inspector's backend can spawn processes,
# so it must never be reachable from the network.
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

k -n aiops rollout status deployment/mcp-inspector --timeout=120s >/dev/null \
  || die "mcp-inspector is not running (make cluster-up)"
TOKEN="$(k -n aiops logs deployment/mcp-inspector 2>/dev/null \
  | grep -oE 'MCP_INSPECTOR_API_TOKEN=[A-Za-z0-9_-]+' | tail -n1 | cut -d= -f2 || true)"

log "MCP Inspector: http://localhost:6274/${TOKEN:+?MCP_INSPECTOR_API_TOKEN=$TOKEN}"
[[ -n "$TOKEN" ]] || warn "token not found in the Inspector log; paste it from: kubectl -n aiops logs deploy/mcp-inspector"
log "servers: argo-workflows, archived-logs, data-quality, incident-history, kubernetes, github (pick one, Connect, Tools)"
exec kubectl --context "$KCTX" -n aiops port-forward --address 127.0.0.1 svc/mcp-inspector 6274:6274 6275:6275
