#!/usr/bin/env bash
# Delete the kind cluster (and with it every in-cluster resource and S3 object).
#   infra/teardown.sh          # asks for confirmation
#   infra/teardown.sh --yes
source "$(dirname "${BASH_SOURCE[0]}")/../scripts/_common.sh"
need kind

if ! kind get clusters 2>/dev/null | tr -d '\r' | grep -qx "$CLUSTER_NAME"; then
  log "no kind cluster named '$CLUSTER_NAME'"; exit 0
fi
if [[ "${1:-}" != "--yes" ]]; then
  read -r -p "Delete kind cluster '$CLUSTER_NAME' and all its data? [y/N] " ans
  [[ "$ans" =~ ^[Yy]$ ]] || { log "aborted"; exit 1; }
fi
kind delete cluster --name "$CLUSTER_NAME"
log "cluster deleted (local files under data/ are kept)"
