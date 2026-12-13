#!/usr/bin/env bash
# Deploy the same platform to GKE Autopilot (v3 target). NOT run as part of this project:
# it creates billable Google Cloud resources. Without --yes it only prints the plan.
#
#   GCP_PROJECT=my-project GCP_REGION=europe-west2 scripts/deploy_to_gke.sh          # plan
#   GCP_PROJECT=my-project GCP_REGION=europe-west2 scripts/deploy_to_gke.sh --yes    # do it
#
# What it does (each step idempotent):
#   1. enables container + artifactregistry APIs
#   2. Artifact Registry docker repo  <region>-docker.pkg.dev/<project>/incident-copilot
#   3. GKE Autopilot cluster          incident-copilot (regional, release channel regular)
#   4. builds + pushes the three images (tag = git short sha)
#   5. runs scripts/setup_dev_env.sh with PLATFORM=gke against that context: the same
#      sections, manifests and versions as kind; images are qualified with the registry.
# Storage stays SeaweedFS in-cluster (same S3 API, PVC-backed). Swapping to GCS is a
# config change (S3_ENDPOINT=https://storage.googleapis.com + HMAC keys); see
# docs/gke-deployment.md. Nothing is exposed publicly: reach UIs with kubectl port-forward.
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

YES=0; [[ "${1:-}" == "--yes" ]] && YES=1
PROJECT="${GCP_PROJECT:?set GCP_PROJECT}"
REGION="${GCP_REGION:-europe-west2}"
GKE_CLUSTER="${GKE_CLUSTER:-incident-copilot}"
REPO="${AR_REPO:-incident-copilot}"
TAG="${IMAGE_TAG:-$(git -C "$ROOT" rev-parse --short HEAD)}"
REGISTRY="${REGION}-docker.pkg.dev/${PROJECT}/${REPO}"
GKE_CTX="gke_${PROJECT}_${REGION}_${GKE_CLUSTER}"

plan() {
  cat <<TXT
Plan (project ${PROJECT}, region ${REGION}):
  gcloud services enable container.googleapis.com artifactregistry.googleapis.com
  gcloud artifacts repositories create ${REPO} --repository-format=docker --location=${REGION}
  gcloud container clusters create-auto ${GKE_CLUSTER} --region=${REGION} --release-channel=regular
  push images to ${REGISTRY} (tag ${TAG})
  PLATFORM=gke KCTX=${GKE_CTX} scripts/setup_dev_env.sh
Costs: Autopilot bills per pod resource request; Artifact Registry per GB stored.
TXT
}

plan
if (( ! YES )); then
  log "dry run: re-run with --yes to create these resources"; exit 0
fi

need gcloud docker kubectl
gcloud config set project "$PROJECT" >/dev/null
gcloud services enable container.googleapis.com artifactregistry.googleapis.com
gcloud artifacts repositories describe "$REPO" --location="$REGION" >/dev/null 2>&1 \
  || gcloud artifacts repositories create "$REPO" --repository-format=docker --location="$REGION"
gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet
gcloud container clusters describe "$GKE_CLUSTER" --region="$REGION" >/dev/null 2>&1 \
  || gcloud container clusters create-auto "$GKE_CLUSTER" --region="$REGION" --release-channel=regular
gcloud container clusters get-credentials "$GKE_CLUSTER" --region="$REGION"

PLATFORM=gke KCTX="$GKE_CTX" IMAGE_REGISTRY="$REGISTRY" IMAGE_TAG="$TAG" \
  bash "$ROOT/scripts/setup_dev_env.sh"
log "deployed to ${GKE_CTX}; UIs: kubectl --context ${GKE_CTX} -n argo port-forward svc/argo-server 2746"
