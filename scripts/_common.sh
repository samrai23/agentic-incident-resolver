# shellcheck shell=bash
# Shared prelude for every shell script. Source it; don't execute it.
# Git Bash (MINGW/MSYS/Cygwin): disable MSYS path conversion and use Windows-style ROOT
# (pwd -W) so native tools such as python.exe and kubectl.exe get usable paths.
set -euo pipefail

_here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    export MSYS_NO_PATHCONV=1
    IS_WINDOWS=1
    ROOT="$(cd "$_here/.." && pwd -W)"
    ;;
  *)
    IS_WINDOWS=0
    ROOT="$(cd "$_here/.." && pwd)"
    ;;
esac
export ROOT IS_WINDOWS

CLUSTER_NAME="${CLUSTER_NAME:-incident-copilot}"
KCTX="${KCTX:-kind-${CLUSTER_NAME}}"  # GKE: deploy_to_gke.sh sets its own context
export CLUSTER_NAME KCTX

if [[ -x "$ROOT/.venv/Scripts/python.exe" ]]; then
  PY="$ROOT/.venv/Scripts/python.exe"
elif [[ -x "$ROOT/.venv/bin/python" ]]; then
  PY="$ROOT/.venv/bin/python"
elif command -v python3 >/dev/null 2>&1 && python3 -c "" >/dev/null 2>&1; then
  PY="python3"
else
  PY="python"
fi
export PY

k() { kubectl --context "$KCTX" "$@"; }

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33mWARN:\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

need() {
  local c
  for c in "$@"; do command -v "$c" >/dev/null 2>&1 || die "'$c' not found on PATH (see docs/setup-windows.md)"; done
}

# Load .env (git-ignored) if present; values already exported win.
load_dotenv() {
  local f="$ROOT/.env"
  [[ -f "$f" ]] || return 0
  local line key val
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%$'\r'}"
    [[ -z "$line" || "$line" =~ ^[[:space:]]*# || "$line" != *=* ]] && continue
    key="${line%%=*}"; key="${key//[[:space:]]/}"; key="${key#export}"
    val="${line#*=}"; val="${val%%[[:space:]]#*}"
    val="${val#"${val%%[![:space:]]*}"}"; val="${val%"${val##*[![:space:]]}"}"
    val="${val%\"}"; val="${val#\"}"; val="${val%\'}"; val="${val#\'}"
    if [[ -z "${!key+x}" ]]; then export "$key=$val"; fi
  done < "$f"
  return 0
}
