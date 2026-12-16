# Windows setup

incident-copilot runs on Windows 10/11 through **Git Bash** (primary) or **WSL2 Ubuntu**.

## 1. Docker Desktop

- Install Docker Desktop and make sure it is **running** ("Engine running" in the dashboard)
  before any `make cluster-*` command. `scripts/setup_dev_env.sh` stops with a clear error if it isn't.
- Give Docker at least 6–8 GB of memory (Settings → Resources). With everything up (Argo,
  Argo Events, SeaweedFS, mocks, the MCP pod and one pipeline), budget about 6–8 GB. `make cluster-up`
  prints a warning if Docker has less than 6 GiB.
- A machine with 12–16 GB of RAM is recommended.

## 2. Tools

From **PowerShell**:

```powershell
winget install Kubernetes.kind Kubernetes.kubectl ezwinports.make
```

Then **reopen Git Bash** so the new `PATH` is picked up. Also needed:

- Git for Windows (provides Git Bash),
- Python ≥ 3.11 on `PATH` as `python`.

Check:

```bash
docker info >/dev/null && echo docker ok
kind version; kubectl version --client; make --version; python --version
```

### Only for real New Relic: cloudflared

New Relic has to reach the webhook on this machine, which has no public address.
`cloudflared` opens a temporary public URL that forwards to `localhost:12000`. It is free
and needs no Cloudflare account. The mocks don't need it, and neither does the poller.

```powershell
winget install --id Cloudflare.cloudflared --version 2026.11.2
```

Reopen Git Bash, then run `make tunnel`: it opens the tunnel and points New Relic at the new
URL. Keep it running while you demo; Ctrl-C closes the URL. The reasoning is in
`docs/decisions.md`, ADR-32.

## 3. Shells

- **Git Bash** is the primary shell. All scripts detect `MINGW*|MSYS*|CYGWIN*`, export
  `MSYS_NO_PATHCONV=1` and compute `ROOT` with `pwd -W`, so native Windows tools get usable paths.
- **WSL2 Ubuntu** works too: install Docker Desktop's WSL integration for that distro and the
  Linux versions of kind/kubectl/make/python inside it.
- Never use the `docker-desktop` WSL distro. It is Docker's internal VM, not a dev shell.

## 4. Line endings

`.gitattributes` forces LF for all text files. If you cloned before it existed, re-checkout:

```bash
git rm --cached -r . -q && git reset --hard
```

CRLF line endings in `.sh` files cause errors like `$'\r': command not found`.

## 5. Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| Odd path errors like `C:/Program Files/Git/...` inserted into arguments | MSYS path conversion. It is the **first suspect** for odd script failures. Scripts set `MSYS_NO_PATHCONV=1`; do the same when running `kubectl`/`docker` by hand with `/paths`. |
| `docker: error during connect ... dockerDesktopLinuxEngine` | Docker Desktop not running. |
| `python` opens the Microsoft Store | Disable the "App execution aliases" for python in Windows Settings, or install Python from python.org. |
| `make: bash: command not found` | Run `make` from Git Bash, not PowerShell/cmd. |
| Port 2746/8333 already in use when creating the cluster | Another process uses the port; stop it, then `make cluster-down && make cluster-up`. |
| Pipeline pods stuck in `ErrImageNeverPull`/`ImagePullBackOff` for `pipelines:dev` | Images not loaded into kind: `make images`. |
| After a reboot: `kubectl ... dial tcp 127.0.0.1:5xxxx ... actively refused`, while ports 2746/8333 still work | Hyper-V reserved the block of dynamic ports that held kind's API port (`netsh interface ipv4 show excludedportrange protocol=tcp`). `make fix-apiserver` relays the API to 127.0.0.1:16443 without recreating the cluster. Clusters created from the current `k8s/kind-cluster.yaml` pin port 16443 and don't hit this. |
