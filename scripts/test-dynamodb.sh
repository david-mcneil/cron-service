#!/usr/bin/env bash
# Runs the tests that need DynamoDB Local, starting it for the duration.
#
# Needs Java and an unpacked copy of DynamoDB Local:
# https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html
#
#   DYNAMODB_LOCAL_DIR=~/dynamodb-local scripts/test-dynamodb.sh
#
# If one is already running, set DYNAMODB_ENDPOINT to its address instead.
set -euo pipefail

cd "$(dirname "$0")/.."

if [ -z "${DYNAMODB_ENDPOINT:-}" ]; then
    dir=${DYNAMODB_LOCAL_DIR:?set it to the directory that holds DynamoDBLocal.jar}
    port=${DYNAMODB_LOCAL_PORT:-8123}
    # It unpacks a native library into the temporary directory.
    java -Djava.io.tmpdir="${TMPDIR:-/tmp}" -Djava.library.path="$dir/DynamoDBLocal_lib" -jar "$dir/DynamoDBLocal.jar" \
        -inMemory -disableTelemetry -port "$port" >/dev/null &
    trap 'kill $!' EXIT
    DYNAMODB_ENDPOINT="http://127.0.0.1:$port"
fi
# These tests create tables and write to them.
case $DYNAMODB_ENDPOINT in
    http://127.0.0.1:* | http://localhost:*) ;;
    *)
        echo "DYNAMODB_ENDPOINT must be on this machine" >&2
        exit 1
        ;;
esac
export DYNAMODB_ENDPOINT
for _ in $(seq 50); do
    curl --silent --output /dev/null "$DYNAMODB_ENDPOINT" && break
    sleep 0.2
done

# DynamoDB Local accepts any credentials, but the SDK insists on having some.
export AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local AWS_REGION=us-east-1
# One at a time. The first call of each server loads the root certificates of the
# system, which is slow in a test build. Several servers that do this at once on a
# small machine can exceed the 2 seconds that a call may take.
cargo test --all-features -p kv-dynamodb -p cron-service -- --ignored --test-threads=1 "$@"
