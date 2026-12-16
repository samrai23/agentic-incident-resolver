#!/usr/bin/env bash
# Build the project images and ship them where the cluster can pull them
# (v3 scripts/build_push_images.sh).
#
#   scripts/build_push_images.sh                       # build + `kind load` (local, default)
#   REGISTRY=europe-west2-docker.pkg.dev/<project>/aiops TAG=$(git rev-parse --short HEAD) \
#     scripts/build_push_images.sh --push              # build + tag + docker push (GKE etc.)
#
# Images:
#   aiops-pipeline  docker/Dockerfile.pipeline          pipeline steps, poller, custom MCP servers
#   aiops-holmes    docker/Dockerfile.holmes            aiops-pipeline + HolmesGPT (novel path)
#   mocks           docker/Dockerfile.mocks             results-api + offline test doubles
#   pipelines       docker/Dockerfile.sample-pipelines  the synthetic client pipelines
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

TAG="${TAG:-dev}"
PUSH=0
[[ "${1:-}" == "--push" ]] && PUSH=1

declare -A DOCKERFILES=(
  [aiops-pipeline]=docker/Dockerfile.pipeline
  [aiops-holmes]=docker/Dockerfile.holmes
  [mocks]=docker/Dockerfile.mocks
  [pipelines]=docker/Dockerfile.sample-pipelines
)

need docker
names=()
for image in aiops-pipeline aiops-holmes mocks pipelines; do  # holmes builds on aiops-pipeline
  log "building ${image}:${TAG}"
  docker build -q -f "$ROOT/${DOCKERFILES[$image]}" --build-arg "BASE=aiops-pipeline:${TAG}" \
    -t "${image}:${TAG}" "$ROOT" >/dev/null
  names+=("${image}:${TAG}")
done

if (( PUSH )); then
  [[ -n "${REGISTRY:-}" ]] || die "--push needs REGISTRY (e.g. <region>-docker.pkg.dev/<project>/<repo>)"
  for name in "${names[@]}"; do
    docker tag "$name" "${REGISTRY}/${name}"
    docker push "${REGISTRY}/${name}"
  done
  log "pushed ${#names[@]} images to ${REGISTRY} (tag ${TAG})"
else
  need kind
  log "loading ${names[*]} into kind cluster ${CLUSTER_NAME}"
  kind load docker-image "${names[@]}" --name "$CLUSTER_NAME" >/dev/null
fi
