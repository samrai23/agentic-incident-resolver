#!/usr/bin/env bash
# Idempotent bring-up of the local platform. Safe to re-run; each phase adds a section.
#
#   infra/setup.sh              # everything built so far
#   SKIP_BUILD=1 infra/setup.sh # reuse already-loaded images
#
# Phase 1: kind cluster, SeaweedFS + buckets, Argo Workflows, images, client
#          namespaces, results-api, pipeline code + WorkflowTemplates.
# Phase 2: Argo Events (+ validating webhook), aiops namespace + RBAC, secrets/config
#          rendered from .env, mock observability + mock ITSM, JetStream EventBus,
#          webhook EventSource + triage Sensor, triage WorkflowTemplate, poller (0 replicas).
source "$(dirname "${BASH_SOURCE[0]}")/../scripts/_common.sh"
load_dotenv

ARGO_WORKFLOWS_VERSION="${ARGO_WORKFLOWS_VERSION:-v4.1.6}"   # verified 2026-11-17
ARGO_EVENTS_VERSION="${ARGO_EVENTS_VERSION:-v1.9.11}"        # verified 2026-12-12 (>= 2 weeks old)
CLIENTS=("freshmart:forecasting" "urbancart:promo-analytics")
CACHE="$ROOT/data/cache"
mkdir -p "$CACHE"

# ---------------------------------------------------------------- preflight
section_preflight() {
  log "preflight"
  need docker kind kubectl curl
  docker info >/dev/null 2>&1 || die "Docker engine is not running. Start Docker Desktop ('Engine running') and retry."
  local mem_bytes gib
  mem_bytes="$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo 0)"
  gib=$(( mem_bytes / 1024 / 1024 / 1024 ))
  if (( gib < 6 )); then
    warn "Docker has ${gib} GiB of memory; the full stack needs about 6-8 GiB (Docker Desktop > Settings > Resources)."
  else
    log "docker memory: ${gib} GiB"
  fi
}

# ---------------------------------------------------------------- cluster
section_cluster() {
  if kind get clusters 2>/dev/null | tr -d '\r' | grep -qx "$CLUSTER_NAME"; then
    log "kind cluster '$CLUSTER_NAME' exists"
  else
    log "creating kind cluster '$CLUSTER_NAME'"
    kind create cluster --config "$ROOT/infra/kind-cluster.yaml" --wait 120s
  fi
  k cluster-info >/dev/null || die "cannot reach cluster context $KCTX"
}

# ---------------------------------------------------------------- storage
section_storage() {
  log "SeaweedFS (namespace storage)"
  k apply -f "$ROOT/infra/k8s/seaweedfs.yaml" >/dev/null
  k -n storage rollout status deployment/seaweedfs --timeout=300s
  log "buckets: argo-artifacts, marts, investigations, knowledge-base"
  k -n storage delete job create-buckets --ignore-not-found >/dev/null
  k apply -f "$ROOT/infra/k8s/buckets-job.yaml" >/dev/null
  k -n storage wait --for=condition=complete job/create-buckets --timeout=300s >/dev/null \
    || { k -n storage logs job/create-buckets || true; die "bucket job failed"; }
  k -n storage logs job/create-buckets | tail -n 5
}

# ---------------------------------------------------------------- argo workflows
section_argo() {
  local manifest="$CACHE/argo-workflows-install-${ARGO_WORKFLOWS_VERSION}.yaml"
  if [[ ! -s "$manifest" ]]; then
    log "downloading Argo Workflows ${ARGO_WORKFLOWS_VERSION} install.yaml"
    curl -fsSL -o "$manifest" \
      "https://github.com/argoproj/argo-workflows/releases/download/${ARGO_WORKFLOWS_VERSION}/install.yaml"
  fi
  log "Argo Workflows ${ARGO_WORKFLOWS_VERSION} (namespace argo, full CRDs, server-side apply)"
  k create namespace argo --dry-run=client -o yaml | k apply -f - >/dev/null
  k apply --server-side --force-conflicts -n argo -f "$manifest" >/dev/null
  # --auth-mode=server: the UI/API use the server's ServiceAccount (local only).
  k -n argo patch deployment argo-server --type=json -p \
    '[{"op":"replace","path":"/spec/template/spec/containers/0/args","value":["server","--auth-mode=server"]}]' >/dev/null
  k -n argo patch service argo-server --type=merge -p \
    '{"spec":{"type":"NodePort","ports":[{"name":"web","port":2746,"targetPort":2746,"nodePort":32746}]}}' >/dev/null
  k -n argo rollout status deployment/workflow-controller --timeout=300s
  k -n argo rollout status deployment/argo-server --timeout=300s
}

# ---------------------------------------------------------------- images
section_images() {
  if [[ "${SKIP_BUILD:-0}" == "1" ]]; then
    log "SKIP_BUILD=1: not rebuilding images"
  else
    log "building images pipelines:dev, mocks:dev and copilot:dev"
    docker build -q -f "$ROOT/images/pipelines.Dockerfile" -t pipelines:dev "$ROOT" >/dev/null
    docker build -q -f "$ROOT/images/mocks.Dockerfile" -t mocks:dev "$ROOT" >/dev/null
    docker build -q -f "$ROOT/images/copilot.Dockerfile" -t copilot:dev "$ROOT" >/dev/null
  fi
  log "loading images into kind"
  kind load docker-image pipelines:dev mocks:dev copilot:dev --name "$CLUSTER_NAME" >/dev/null
}

# ---------------------------------------------------------------- clients
section_clients() {
  local entry client team
  for entry in "${CLIENTS[@]}"; do
    client="${entry%%:*}"; team="${entry#*:}"
    log "client namespace pl-${client}-ns (team ${team})"
    sed -e "s/__CLIENT__/${client}/g" -e "s/__TEAM__/${team}/g" \
      "$ROOT/infra/k8s/client-namespace.template.yaml" | k apply -f - >/dev/null
  done
  log "results-api (dependency of promo-uplift/publish-results)"
  k apply -f "$ROOT/infra/k8s/results-api.yaml" >/dev/null
  k -n pl-urbancart-ns rollout restart deployment/results-api >/dev/null 2>&1 || true
  k -n pl-urbancart-ns rollout status deployment/results-api --timeout=180s
}

# ---------------------------------------------------------------- pipelines
section_pipelines() {
  log "pipeline code -> ConfigMaps"
  bash "$ROOT/scripts/sync_code.sh"
  local entry client tpl
  for entry in "${CLIENTS[@]}"; do
    client="${entry%%:*}"
    for tpl in sales-forecast promo-uplift; do
      k -n "pl-${client}-ns" apply -f "$ROOT/infra/argo/workflow-templates/${tpl}.yaml" >/dev/null
    done
    log "WorkflowTemplates applied in pl-${client}-ns"
  done
}

# ---------------------------------------------------------------- phase 2: argo events
section_argo_events() {
  local f
  for f in install install-validating-webhook; do
    local manifest="$CACHE/argo-events-${f}-${ARGO_EVENTS_VERSION}.yaml"
    if [[ ! -s "$manifest" ]]; then
      log "downloading Argo Events ${ARGO_EVENTS_VERSION} ${f}.yaml"
      curl -fsSL -o "$manifest" \
        "https://github.com/argoproj/argo-events/releases/download/${ARGO_EVENTS_VERSION}/${f}.yaml"
    fi
  done
  log "Argo Events ${ARGO_EVENTS_VERSION} (namespace argo-events, server-side apply)"
  k create namespace argo-events --dry-run=client -o yaml | k apply -f - >/dev/null
  k apply --server-side --force-conflicts -f "$CACHE/argo-events-install-${ARGO_EVENTS_VERSION}.yaml" >/dev/null
  k -n argo-events rollout status deployment/controller-manager --timeout=300s
  # Admission webhook: rejects invalid EventBus/EventSource/Sensor specs at apply time.
  k apply --server-side --force-conflicts -f "$CACHE/argo-events-install-validating-webhook-${ARGO_EVENTS_VERSION}.yaml" >/dev/null
  k -n argo-events rollout status deployment/events-webhook --timeout=300s
}

# ---------------------------------------------------------------- phase 2: aiops + config
section_aiops() {
  log "aiops namespace, ServiceAccounts, RBAC, artifact repository"
  k apply -f "$ROOT/infra/k8s/aiops-namespace.yaml" >/dev/null
  k create namespace monitoring --dry-run=client -o yaml | k apply -f - >/dev/null
  log "secrets + config rendered from .env (mock credentials generated on first run)"
  "$PY" "$ROOT/scripts/render_k8s.py" secrets | k apply -f - >/dev/null
}

# ---------------------------------------------------------------- phase 2: mocks
section_mocks() {
  log "mock observability (New Relic-compatible) + mock ITSM (ServiceNow-compatible)"
  k apply -f "$ROOT/infra/k8s/mocks.yaml" >/dev/null
  if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
    k -n monitoring rollout restart deployment/mock-servicenow deployment/mock-newrelic >/dev/null
  fi
  k -n monitoring rollout status deployment/mock-servicenow --timeout=180s
  k -n monitoring rollout status deployment/mock-newrelic --timeout=180s
}

# ---------------------------------------------------------------- phase 2: events + triage
section_events() {
  log "JetStream EventBus (aiops/default)"
  # spec.jetstream.streamConfig is immutable. If it changed, recreate the bus (it only
  # holds in-flight events; the senders retry) and restart its clients afterwards.
  local out
  if ! out="$(k apply -f "$ROOT/infra/argo/events/eventbus.yaml" 2>&1)"; then
    if grep -q "immutable" <<<"$out"; then
      warn "EventBus config changed an immutable field: recreating aiops/default"
      # The controller refuses to delete a bus while an EventSource/Sensor uses it, and
      # only re-checks on its next reconcile: remove the clients, then nudge it.
      k -n aiops delete sensor triage --ignore-not-found --wait=true >/dev/null
      k -n aiops delete eventsource newrelic --ignore-not-found --wait=true >/dev/null
      k -n aiops delete eventbus default --wait=false >/dev/null
      k -n aiops annotate eventbus default incident-copilot/nudge="$(date +%s)" --overwrite >/dev/null 2>&1 || true
      k -n aiops wait --for=delete eventbus/default --timeout=180s >/dev/null
      k apply -f "$ROOT/infra/argo/events/eventbus.yaml" >/dev/null
    else
      die "EventBus apply failed: $out"
    fi
  fi
  local i
  for i in $(seq 1 60); do
    [[ "$(k -n aiops get eventbus default -o jsonpath='{.status.conditions[?(@.type=="Deployed")].status}' 2>/dev/null)" == "True" ]] && break
    sleep 3
  done
  k -n aiops rollout status statefulset/eventbus-default-js --timeout=300s

  log "triage WorkflowTemplate + poller (scaled to 0)"
  k apply -f "$ROOT/infra/argo/workflow-templates/triage.yaml" >/dev/null
  k apply -f "$ROOT/infra/k8s/poller.yaml" >/dev/null
  if [[ "${SKIP_BUILD:-0}" != "1" ]] && [[ "$(k -n aiops get deploy poller -o jsonpath='{.spec.replicas}')" != "0" ]]; then
    k -n aiops rollout restart deployment/poller >/dev/null
  fi

  log "EventSource newrelic (webhook :12000/newrelic) + Sensor triage"
  k apply -f "$ROOT/infra/argo/events/eventsource-newrelic.yaml" >/dev/null
  "$PY" "$ROOT/scripts/render_k8s.py" sensor | k apply -f - >/dev/null
  for i in $(seq 1 60); do
    if k -n aiops get deploy -l eventsource-name=newrelic -o name 2>/dev/null | grep -q . \
       && k -n aiops get deploy -l sensor-name=triage -o name 2>/dev/null | grep -q .; then
      break
    fi
    sleep 3
  done
  k -n aiops rollout status "$(k -n aiops get deploy -l eventsource-name=newrelic -o name)" --timeout=180s
  k -n aiops rollout status "$(k -n aiops get deploy -l sensor-name=triage -o name)" --timeout=180s
}

summary() {
  cat <<TXT

$(log "platform is up (phases 1-2)")
  Argo UI/API        : https://localhost:2746   (self-signed TLS; Event Flow page shows the trigger)
  Mock observability : http://localhost:9000    (issues, webhook deliveries, events)
  Mock ITSM          : http://localhost:9100    (user/password: SERVICENOW_USER / _PASSWORD in .env)
  Webhook (EventSrc) : http://localhost:12000/newrelic
  S3 (SeaweedFS)     : http://localhost:8333    (local-only identity copilot / copilot-secret)
  Next               : make seed && make itsm-seed, then  make inject SCENARIO=<name> RUN=1
TXT
}

section_preflight
section_cluster
section_storage
section_argo
section_images
section_clients
section_argo_events
section_aiops
section_mocks
section_events
section_pipelines
summary
