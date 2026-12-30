#!/usr/bin/env bash
# Starts a development server, schedules an event, waits for its delivery and
# shows the result. Needs curl, and nothing else has to be running.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --quiet
address_file=$(mktemp)
RUST_LOG=warn ./target/debug/cron-service dev --port 0 >"$address_file" &
trap 'kill $!; rm -f "$address_file"' EXIT
for _ in $(seq 100); do
    [ -s "$address_file" ] && break
    kill -0 $! 2>/dev/null || { echo "The server stopped." >&2; exit 1; }
    sleep 0.1
done
[ -s "$address_file" ] || { echo "The server did not start in time." >&2; exit 1; }
url=$(cat "$address_file")

call() { curl --fail-with-body --max-time 10 --silent --show-error --noproxy '*' -H 'Authorization: Bearer dev' "$@" && echo; }

# Schedules are for whole minutes. The current one has begun, so the event is
# due at once.
time=$(date -u +%Y-%m-%dT%H:%M:00)

echo "--- Schedule an event for $time UTC, which is now. The first attempt will fail."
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
for _ in $(seq 150); do
    schedule=$(call "$url/schedules/hello")
    case $schedule in *'"State":"DELIVERED"'* | *'"State":"FAILED"'*) break ;; esac
    sleep 0.2
done
echo "$schedule"
case $schedule in *'"State":"DELIVERED"'*) ;; *) echo "It was not delivered." >&2; exit 1 ;; esac

echo "--- What the target received."
call "$url/dev/inbox"
