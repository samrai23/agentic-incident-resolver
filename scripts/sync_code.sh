#!/usr/bin/env bash
# Sync pipeline code (pipeline-monorepo working copy) into per-client ConfigMaps:
#   code-common, code-sales-forecast, code-promo-uplift   (mounted at /code/<pkg>)
# Source: data/pipeline-monorepo (CODE_REPO_MODE=local, default) or a clone of
# GITHUB_OWNER/GITHUB_PIPELINE_REPO (CODE_REPO_MODE=github). Code changes need no rebuild.
#
#   scripts/sync_code.sh            # all client namespaces
#   scripts/sync_code.sh freshmart  # one client
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
load_dotenv
need kubectl

out="$(PYTHONPATH="$ROOT/scripts" "$PY" -m _lib.code_repo ensure)"
CODE_DIR="$(sed -n 's/^CODE_DIR=//p' <<<"$out" | tr -d '\r')"
CODE_SHA="$(sed -n 's/^CODE_SHA=//p' <<<"$out" | tr -d '\r')"
CODE_MODE="$(sed -n 's/^CODE_MODE=//p' <<<"$out" | tr -d '\r')"
[[ -d "$CODE_DIR" ]] || die "code dir not found: $CODE_DIR"

clients=("$@")
[[ ${#clients[@]} -gt 0 ]] || clients=(freshmart urbancart)

for client in "${clients[@]}"; do
  ns="pl-${client}-ns"
  k get namespace "$ns" >/dev/null 2>&1 || die "namespace $ns not found; run 'make cluster-up' first"
  for pkg in common sales_forecast promo_uplift; do
    cm="code-${pkg//_/-}"
    k -n "$ns" create configmap "$cm" --from-file="$CODE_DIR/$pkg" --dry-run=client -o yaml \
      | k apply -f - >/dev/null
    k -n "$ns" annotate configmap "$cm" --overwrite \
      "incident-copilot/code-sha=$CODE_SHA" "incident-copilot/code-source=$CODE_MODE" >/dev/null
  done
  log "synced code ${CODE_SHA:0:10} ($CODE_MODE) into $ns"
done
