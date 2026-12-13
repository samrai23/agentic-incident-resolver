#!/usr/bin/env bash
# Repair kubectl access to an EXISTING kind cluster whose API-server host port was taken
# from it. On Windows, Hyper-V reserves blocks of dynamic ports (see
# `netsh interface ipv4 show excludedportrange protocol=tcp`) and the reservation moves on
# reboot; a cluster created with a random API port can then come back without it.
#
# Fix without recreating the cluster (no data lost): a socat relay on the kind network
# publishes the API server on 127.0.0.1:16443 (outside the dynamic range), and the
# kubeconfig points there. The API server certificate already covers 127.0.0.1.
# New clusters pin apiServerPort 16443 in k8s/kind-cluster.yaml and never need this.
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

PORT="${APISERVER_PORT:-16443}"
NODE="${CLUSTER_NAME}-control-plane"
RELAY="${CLUSTER_NAME}-apiserver-relay"
IMAGE="alpine/socat:1.8.0.3"

need docker kubectl
docker inspect "$NODE" >/dev/null 2>&1 || die "kind node container $NODE not found"
if [[ "$(docker inspect "$NODE" --format '{{(index (index .NetworkSettings.Ports "6443/tcp") 0).HostPort}}' 2>/dev/null)" == "$PORT" ]]; then
  log "API server already published on $PORT by the node itself; nothing to do"; exit 0
fi
docker rm -f "$RELAY" >/dev/null 2>&1 || true
docker run -d --name "$RELAY" --network kind --restart unless-stopped \
  -p "127.0.0.1:${PORT}:6443" "$IMAGE" \
  "tcp-listen:6443,fork,reuseaddr" "tcp-connect:${NODE}:6443" >/dev/null
kubectl config set-cluster "$KCTX" --server="https://127.0.0.1:${PORT}" >/dev/null
for _ in $(seq 1 30); do k get --raw /readyz >/dev/null 2>&1 && break; sleep 2; done
k get --raw /readyz >/dev/null || die "API server still unreachable through the relay"
log "kubectl -> https://127.0.0.1:${PORT} (relay $RELAY, restarts with Docker)"
