#!/usr/bin/env bash
# Starts a development server, schedules an event, waits for its delivery and
# shows the result. Needs curl, and nothing else has to be running.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --quiet
address_file=$(mktemp)
RUST_LOG=warn ./target/debug/cron-service dev --port 0 >"$address_file" &
trap 'kill $!; rm -f "$address_file"' EXIT
until [ -s "$address_file" ]; do sleep 0.1; done
url=$(cat "$address_file")

call() { curl --silent --show-error --noproxy '*' -H 'Authorization: Bearer dev' "$@"; echo; }

# GNU date, then BSD date.
time=$(date -u -d '+3 seconds' +%Y-%m-%dT%H:%M:%S 2>/dev/null || date -u -v+3S +%Y-%m-%dT%H:%M:%S)

echo "--- Schedule an event for $time UTC. The first attempt will fail."
call "$url/schedules/hello" -d @- <<JSON
{
  "ScheduleExpression": "at($time)",
  "FlexibleTimeWindow": { "Mode": "OFF" },
  "Target": {
    "Url": "$url/dev/inbox/hello?status=503&times=1",
    "Input": "{\"greeting\":\"hello\"}"
  },
  "ClientToken": "try-it"
}
JSON

echo "--- Wait for its delivery."
until call "$url/schedules/hello" | grep -q '"State":"DELIVERED"'; do sleep 0.2; done
call "$url/schedules/hello"

echo "--- What the target received."
call "$url/dev/inbox"
