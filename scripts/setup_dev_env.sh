#!/usr/bin/env bash
# Idempotent bring-up of the local platform. Safe to re-run; each phase adds a section.
#
#   scripts/setup_dev_env.sh              # everything built so far
#   SKIP_BUILD=1 scripts/setup_dev_env.sh # reuse already-loaded images
#
# Phase 1: kind cluster, SeaweedFS + buckets, Argo Workflows, images, client
#          namespaces, results-api, pipeline code + WorkflowTemplates.
# Phase 2: Argo Events (+ validating webhook), aiops namespace + RBAC, secrets/config
#          rendered from .env, mock observability + mock ITSM, JetStream EventBus,
#          webhook EventSource + triage Sensor, triage WorkflowTemplate, poller (0 replicas).
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
load_dotenv

ARGO_WORKFLOWS_VERSION="${ARGO_WORKFLOWS_VERSION:-v4.1.6}"   # verified 2026-11-17
ARGO_EVENTS_VERSION="${ARGO_EVENTS_VERSION:-v1.9.11}"        # verified 2026-12-12 (>= 2 weeks old)
CLIENTS=("freshmart:forecasting" "urbancart:promo-analytics")
CACHE="$ROOT/data/cache"
mkdir -p "$CACHE"
PLATFORM="${PLATFORM:-kind}"   # kind (local) | gke (scripts/deploy_to_gke.sh sets it)

# Apply a manifest. With IMAGE_REGISTRY set (GKE), our images `<name>:dev` become
# `<registry>/<name>:<IMAGE_TAG>`; locally the file is applied unchanged.
kapply() {
  local file="$1"; shift
  if [[ -n "${IMAGE_REGISTRY:-}" ]]; then
    sed -E "s#image: (aiops-pipeline|aiops-holmes|mocks|pipelines):dev#image: ${IMAGE_REGISTRY}/\1:${IMAGE_TAG:-dev}#" "$file" \
      | k "$@" apply -f -
  else
    k "$@" apply -f "$file"
  fi
}

# ---------------------------------------------------------------- preflight
section_preflight() {
  log "preflight"
  if [[ "$PLATFORM" == "gke" ]]; then need docker kubectl curl; else need docker kind kubectl curl; fi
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
  if [[ "$PLATFORM" == "gke" ]]; then
    k cluster-info >/dev/null || die "cannot reach GKE context $KCTX"
    log "GKE context $KCTX"; return
  fi
  if kind get clusters 2>/dev/null | tr -d '\r' | grep -qx "$CLUSTER_NAME"; then
    log "kind cluster '$CLUSTER_NAME' exists"
  else
    log "creating kind cluster '$CLUSTER_NAME'"
    kind create cluster --config "$ROOT/k8s/kind-cluster.yaml" --wait 120s
  fi
  k cluster-info >/dev/null || die "cannot reach cluster context $KCTX"
}

# ---------------------------------------------------------------- storage
section_storage() {
  log "SeaweedFS (namespace storage)"
  kapply "$ROOT/k8s/seaweedfs.yaml" >/dev/null
  k -n storage rollout status deployment/seaweedfs --timeout=300s
  log "buckets: argo-artifacts, marts, investigations, knowledge-base"
  k -n storage delete job create-buckets --ignore-not-found >/dev/null
  kapply "$ROOT/k8s/buckets-job.yaml" >/dev/null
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
  if [[ "$PLATFORM" == "gke" ]]; then
    [[ "${SKIP_BUILD:-0}" == "1" ]] || REGISTRY="$IMAGE_REGISTRY" TAG="${IMAGE_TAG:-dev}" \
      bash "$ROOT/scripts/build_push_images.sh" --push
    return
  fi
  if [[ "${SKIP_BUILD:-0}" == "1" ]]; then
    log "SKIP_BUILD=1: not rebuilding images"
    kind load docker-image pipelines:dev mocks:dev aiops-pipeline:dev aiops-holmes:dev \
      --name "$CLUSTER_NAME" >/dev/null
  else
    bash "$ROOT/scripts/build_push_images.sh"
  fi
}

# ---------------------------------------------------------------- clients
section_clients() {
  local entry client team
  for entry in "${CLIENTS[@]}"; do
    client="${entry%%:*}"; team="${entry#*:}"
    log "client namespace pl-${client}-ns (team ${team})"
    sed -e "s/__CLIENT__/${client}/g" -e "s/__TEAM__/${team}/g" \
      "$ROOT/k8s/client-namespace.template.yaml" | k apply -f - >/dev/null
  done
  log "results-api (dependency of promo-uplift/publish-results)"
  kapply "$ROOT/k8s/results-api.yaml" >/dev/null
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
      kapply "$ROOT/argo/pipelines/${tpl}.yaml" -n "pl-${client}-ns" >/dev/null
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
  kapply "$ROOT/k8s/namespace.yaml" >/dev/null
  kapply "$ROOT/k8s/serviceaccounts.yaml" >/dev/null
  k create namespace monitoring --dry-run=client -o yaml | k apply -f - >/dev/null
  log "secrets + config rendered from .env (mock credentials generated on first run)"
  "$PY" "$ROOT/scripts/render_k8s.py" secrets | k apply -f - >/dev/null
}

# ---------------------------------------------------------------- phase 2: mocks
section_mocks() {
  log "mock observability (New Relic-compatible) + mock ITSM (ServiceNow-compatible)"
  kapply "$ROOT/k8s/mocks.yaml" >/dev/null
  # Always restart: the mocks read their credentials from Secrets via envFrom, which is
  # fixed at pod start, so a re-rendered Secret (or a new image) needs a new pod.
  k -n monitoring rollout restart deployment/mock-servicenow deployment/mock-newrelic >/dev/null
  k -n monitoring rollout status deployment/mock-servicenow --timeout=180s
  k -n monitoring rollout status deployment/mock-newrelic --timeout=180s
}

# ---------------------------------------------------------------- phase 2: events + triage
section_events() {
  log "JetStream EventBus (aiops/default)"
  # spec.jetstream.streamConfig is immutable. If it changed, recreate the bus (it only
  # holds in-flight events; the senders retry) and restart its clients afterwards.
  local out
  if ! out="$(kapply "$ROOT/argo/eventbus.yaml" 2>&1)"; then
    if grep -q "immutable" <<<"$out"; then
      warn "EventBus config changed an immutable field: recreating aiops/default"
      # The controller refuses to delete a bus while an EventSource/Sensor uses it, and
      # only re-checks on its next reconcile: remove the clients, then nudge it.
      k -n aiops delete sensor new-relic-sensor --ignore-not-found --wait=true >/dev/null
      k -n aiops delete eventsource new-relic-webhook --ignore-not-found --wait=true >/dev/null
      k -n aiops delete eventbus default --wait=false >/dev/null
      k -n aiops annotate eventbus default incident-copilot/nudge="$(date +%s)" --overwrite >/dev/null 2>&1 || true
      k -n aiops wait --for=delete eventbus/default --timeout=180s >/dev/null
      kapply "$ROOT/argo/eventbus.yaml" >/dev/null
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

  log "aiops-incident-pipeline WorkflowTemplate + poller (scaled to 0)"
  kapply "$ROOT/argo/workflow-template.yaml" >/dev/null
  kapply "$ROOT/k8s/poller.yaml" >/dev/null
  if [[ "${SKIP_BUILD:-0}" != "1" ]] && [[ "$(k -n aiops get deploy poller -o jsonpath='{.spec.replicas}')" != "0" ]]; then
    k -n aiops rollout restart deployment/poller >/dev/null
  fi

  log "EventSource new-relic-webhook (:12000/nr-alert) + Sensor new-relic-sensor"
  kapply "$ROOT/argo/eventsource.yaml" >/dev/null
  "$PY" "$ROOT/scripts/render_k8s.py" sensor | k apply -f - >/dev/null
  for i in $(seq 1 60); do
    if k -n aiops get deploy -l eventsource-name=new-relic-webhook -o name 2>/dev/null | grep -q . \
       && k -n aiops get deploy -l sensor-name=new-relic-sensor -o name 2>/dev/null | grep -q .; then
      break
    fi
    sleep 3
  done
  k -n aiops rollout status "$(k -n aiops get deploy -l eventsource-name=new-relic-webhook -o name)" --timeout=180s
  k -n aiops rollout status "$(k -n aiops get deploy -l sensor-name=new-relic-sensor -o name)" --timeout=180s
}

# ---------------------------------------------------------------- phase 3: MCP servers
section_mcp() {
  log "MCP servers (argo-workflows, archived logs, data quality, incident history, kubernetes, github) + MCP Inspector"
  # The Inspector's server list became a Secret (phase 5: the GitHub entry has a token).
  k -n aiops delete configmap mcp-inspector-servers --ignore-not-found >/dev/null
  kapply "$ROOT/k8s/mcp-servers.yaml" >/dev/null
  # Always restart: with SKIP_BUILD=1 a freshly loaded :dev image is otherwise not picked up.
  k -n aiops rollout restart deployment/argo-workflows-mcp deployment/log-mcp \
    deployment/data-quality-mcp deployment/historical-inc-mcp deployment/servicenow-mcp >/dev/null
  # The Inspector reads its server list at start.
  k -n aiops rollout restart deployment/mcp-inspector >/dev/null
  local d
  for d in argo-workflows-mcp log-mcp data-quality-mcp historical-inc-mcp kubernetes-mcp-server \
    github-mcp servicenow-mcp github-mcp-writer mcp-inspector; do
    k -n aiops rollout status "deployment/$d" --timeout=300s
  done
}

# ---------------------------------------------------------------- phase 4: knowledge base
section_kb() {
  log "Knowledge refresh CronWorkflow (kb-refresh, Mondays 06:00 UTC)"
  kapply "$ROOT/argo/kb-refresh.yaml" >/dev/null
}

# ---------------------------------------------------------------- phase 5: investigation
section_investigation() {
  log "LLM state volume (shared request budget) for the investigation steps"
  kapply "$ROOT/k8s/llm-state.yaml" >/dev/null
}

# ---------------------------------------------------------------- phase 6: publish + API
section_api() {
  log "copilot API (POST /triage, GET /runs/{id}, GET /healthz)"
  kapply "$ROOT/k8s/api.yaml" >/dev/null
  k -n aiops rollout restart deployment/copilot-api >/dev/null
  k -n aiops rollout status deployment/copilot-api --timeout=180s
}

summary() {
  cat <<TXT

$(log "platform is up (phases 1-6)")
  Argo UI/API        : https://localhost:2746   (self-signed TLS; Event Flow page shows the trigger)
  Mock observability : http://localhost:9000    (issues, webhook deliveries, events)
  Mock ITSM          : http://localhost:9100    (user/password: MOCK_SERVICENOW_USER / _PASSWORD in .env)
  Webhook (EventSrc) : http://localhost:12000/nr-alert
  MCP Inspector      : make mcp-ui              (port-forward; opens with its token)
  S3 (SeaweedFS)     : http://localhost:8333    (local-only identity copilot / copilot-secret)
  Knowledge refresh  : https://localhost:2746/cron-workflows/aiops/kb-refresh
  Copilot API        : make api-ui              (http://localhost:8000/docs, token API_TOKEN in .env)
  Next               : make seed && make itsm-seed && make history-logs && make kb-refresh,
                       then  make inject SCENARIO=<name> RUN=1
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
section_mcp
section_kb
section_investigation
section_api
section_pipelines
summary
