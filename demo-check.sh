#!/bin/sh
# Runs the demo image with the limits of a small free host and checks the books.
set -eu
url=http://127.0.0.1:8191
docker run -d --name payonce-demo --cpus 0.1 -m 512m -e PORT=10000 -p 127.0.0.1:8191:10000 payonce-demo
trap 'docker logs payonce-demo; docker rm -f payonce-demo' EXIT
start=$(date +%s)
until curl -sf $url/healthz; do
  [ $(($(date +%s) - start)) -lt 300 ] || { echo "did not start"; exit 1; }
  sleep 1
done
echo "up after $(($(date +%s) - start)) s"
curl -sf -H 'Content-Type: application/json' $url/demo/traffic \
  -d '{"running":true,"rate":10,"duplicate_rate":0.3,"shuffle":true,"crash_rate":0.01}'
sleep 45
curl -sf -H 'Content-Type: application/json' $url/demo/kill -d '{"all":true}'
sleep 1
curl -sf -H 'Content-Type: application/json' $url/demo/traffic \
  -d '{"running":false,"rate":10,"duplicate_rate":0.3,"shuffle":true,"crash_rate":0}'
docker stats --no-stream payonce-demo
for _ in $(seq 60); do
  snap=$(curl -sN -m 5 $url/demo/stream | head -1 | cut -c7- || true)
  echo "$snap" | jq -c '{ok: .audit.ok, missing: .audit.events_missing, events: .counts.events, killed, ms: .audit.took_ms, flying: .in_flight}'
  if echo "$snap" | jq -e '.audit.ok and .audit.events_missing == 0 and .counts.events > 0 and .killed > 0 and .in_flight == 0' >/dev/null; then
    echo "the books balance and everything is posted"
    exit 0
  fi
  sleep 3
done
echo "did not settle"
exit 1
