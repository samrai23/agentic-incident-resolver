# Deploying to GKE (Autopilot)

The project runs on a local kind cluster for free. The same platform deploys to GKE with
one script, which reuses the local setup's sections, manifests and pinned versions.
**It was written and dry-run tested but not executed** in this project, because it
creates billable resources.

## What changes between kind and GKE

| Concern | kind (default) | GKE |
|---|---|---|
| Cluster | `kind create cluster` (k8s/kind-cluster.yaml) | `gcloud container clusters create-auto` |
| Images | built locally, `kind load` | pushed to Artifact Registry; `kapply` rewrites `name:dev` to `<registry>/name:<git sha>` at apply time |
| kubectl context | `kind-incident-copilot` | `gke_<project>_<region>_incident-copilot` (`KCTX`) |
| Object storage | SeaweedFS (S3 API) on a PVC | same; optionally GCS through its S3-compatible XML API |
| UIs | host ports mapped by kind | `kubectl port-forward` (nothing is exposed publicly) |
| Everything else | identical manifests, versions and RBAC | identical |

## Run it

```bash
gcloud auth login && gcloud auth application-default login
GCP_PROJECT=<project> GCP_REGION=europe-west2 scripts/deploy_to_gke.sh        # prints the plan
GCP_PROJECT=<project> GCP_REGION=europe-west2 scripts/deploy_to_gke.sh --yes  # creates it
```

The script enables the Container and Artifact Registry APIs, creates the registry and an
Autopilot cluster if they don't exist, pushes the three images tagged with the git short
SHA, then runs `PLATFORM=gke scripts/setup_dev_env.sh` against the new context. Every
step is idempotent, so it is safe to re-run after a failure.

## Using GCS instead of SeaweedFS

All storage code uses the S3 API (boto3, DuckDB httpfs, Argo's S3 artifact repository),
so moving to GCS is a configuration change:

1. Create buckets `argo-artifacts`, `marts`, `investigations` and `knowledge-base` (names
   must be globally unique, so prefix them and set the `storage.*_bucket` keys in
   `config/config.yaml`).
2. Create an HMAC key for a service account with `roles/storage.objectAdmin` on those
   buckets, and put it in `.env` as `S3_ACCESS_KEY` / `S3_SECRET_KEY`.
3. Point `S3_ENDPOINT` (and the `s3-credentials` / artifact-repository ConfigMap in
   `k8s/namespace.yaml`) at `https://storage.googleapis.com`.
4. Skip the SeaweedFS section.

In production, Workload Identity with Argo's native GCS artifact driver avoids long-lived
HMAC keys. That is the recommended next step, at the cost of a second code path for log
reads.

## Production hardening not covered here

- Argo Server with `--auth-mode=sso` behind an Ingress with IAP, instead of `server` mode.
- A 3-replica JetStream EventBus (ADR on single-node JetStream in the phase 2 notes).
- The Events webhook behind an HTTPS load balancer with Cloud Armor instead of a tunnel.
- Secrets from Secret Manager (External Secrets Operator) instead of rendered `.env`.
- MCP Inspector is a development tool: do not deploy it to a shared cluster.

## Cost notes

Autopilot bills for the resource requests of running pods, and the platform's requests
are small. The idle footprint (Argo, Events, SeaweedFS, mocks, MCP servers) is a few
vCPU-hours a day. Delete the cluster when you are done:
`gcloud container clusters delete incident-copilot --region <region>`.
