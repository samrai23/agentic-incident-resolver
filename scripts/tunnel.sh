#!/usr/bin/env bash
# Expose the Argo Events webhook (localhost:12000) to real New Relic through a free
# cloudflared "quick tunnel" (no account needed). Only for NEW_RELIC_MODE=real; the mock
# reaches the EventSource inside the cluster.
#
#   scripts/tunnel.sh             # prints the public URL, keeps the tunnel open (Ctrl-C stops)
#   scripts/tunnel.sh --configure # also runs setup_newrelic.py with that URL
#
# Anyone who learns the URL can POST to it; the Sensor only acts on requests carrying the
# X-Webhook-Secret header, so the URL alone triggers nothing. Quick-tunnel URLs change on
# every start: re-run with --configure after a restart.
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
load_dotenv

need cloudflared curl
curl -fsS -o /dev/null -X POST "http://localhost:12000/newrelic" -d '{}' \
  || die "Argo Events webhook is not reachable on localhost:12000 (run make cluster-up)"

LOGFILE="$(mktemp)"
trap 'kill "${PID:-0}" 2>/dev/null || true; rm -f "$LOGFILE"' EXIT
cloudflared tunnel --no-autoupdate --url http://localhost:12000 >"$LOGFILE" 2>&1 &
PID=$!

URL=""
for _ in $(seq 1 60); do
  URL="$(grep -oE 'https://[a-z0-9-]+\.trycloudflare\.com' "$LOGFILE" | head -n1 || true)"
  [[ -n "$URL" ]] && break
  kill -0 "$PID" 2>/dev/null || { cat "$LOGFILE"; die "cloudflared exited"; }
  sleep 1
done
[[ -n "$URL" ]] || die "no tunnel URL after 60s; see cloudflared output above"

log "webhook URL for New Relic: ${URL}/newrelic"
if [[ "${1:-}" == "--configure" ]]; then
  "$PY" "$ROOT/scripts/setup_newrelic.py" --webhook-url "${URL}/newrelic"
fi
log "tunnel open (Ctrl-C to close)"
wait "$PID"
