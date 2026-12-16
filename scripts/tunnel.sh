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
curl -fsS -X POST "http://localhost:12000/nr-alert" -d "{}" >/dev/null \
  || die "Argo Events webhook is not reachable on localhost:12000 (run make cluster-up)"

LOGFILE="$(mktemp)"
PID=""
trap '[[ -n "$PID" ]] && kill "$PID" 2>/dev/null; rm -f "$LOGFILE"' EXIT

# Start a tunnel and print nothing until its URL answers from the internet. Quick tunnels
# sometimes connect without their DNS name ever being published; New Relic's webhook then
# fails silently, so such a tunnel is dropped and another one requested.
open_tunnel() {
  URL=""
  : >"$LOGFILE"
  cloudflared tunnel --no-autoupdate --url http://localhost:12000 >"$LOGFILE" 2>&1 &
  PID=$!
  local _
  for _ in $(seq 1 60); do
    URL="$(grep -oE 'https://[a-z0-9-]+\.trycloudflare\.com' "$LOGFILE" | head -n1 || true)"
    [[ -n "$URL" ]] && grep -q "Registered tunnel connection" "$LOGFILE" && break
    kill -0 "$PID" 2>/dev/null || { cat "$LOGFILE"; die "cloudflared exited"; }
    sleep 1
  done
  [[ -n "$URL" ]] || return 1
  sleep 5  # let the name appear first: resolvers cache "does not exist"
  for _ in $(seq 1 15); do
    # A request without the shared secret: accepted by the EventSource, ignored by the Sensor.
    curl -fsS -m 10 --doh-url https://1.1.1.1/dns-query -X POST "${URL}/nr-alert" -d '{}' \
      >/dev/null 2>&1 && return 0
    sleep 4
  done
  return 1
}

for attempt in 1 2 3 4; do
  log "opening a quick tunnel (attempt ${attempt})"
  open_tunnel && break
  warn "${URL:-no URL} is not reachable from the internet; trying another tunnel"
  kill "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
  PID=""
  (( attempt < 4 )) || die "no reachable quick tunnel after 4 attempts; try later, or use the poller (make poller-on)"
done

log "webhook URL for New Relic: ${URL}/nr-alert"
if [[ "${1:-}" == "--configure" ]]; then
  "$PY" "$ROOT/scripts/setup_newrelic.py" --webhook-url "${URL}/nr-alert"
fi
log "tunnel open (Ctrl-C to close)"
wait "$PID"
