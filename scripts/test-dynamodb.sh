#!/usr/bin/env bash
# Runs the tests that need DynamoDB Local, starting it for the duration.
#
# Needs Java and an unpacked copy of DynamoDB Local:
# https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html
#
#   DYNAMODB_LOCAL_DIR=~/dynamodb-local scripts/test-dynamodb.sh
set -euo pipefail

dir=${DYNAMODB_LOCAL_DIR:?set it to the directory that holds DynamoDBLocal.jar}
port=${DYNAMODB_LOCAL_PORT:-8123}
cd "$(dirname "$0")/.."

# It unpacks a native library into the temporary directory.
java -Djava.io.tmpdir="${TMPDIR:-/tmp}" -Djava.library.path="$dir/DynamoDBLocal_lib" -jar "$dir/DynamoDBLocal.jar" \
    -inMemory -disableTelemetry -port "$port" >/dev/null &
trap 'kill $!' EXIT

export DYNAMODB_ENDPOINT="http://127.0.0.1:$port"
for _ in $(seq 50); do
    curl --silent --output /dev/null "$DYNAMODB_ENDPOINT" && break
    sleep 0.2
done

# DynamoDB Local accepts any credentials, but the SDK insists on having some.
export AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local AWS_REGION=us-east-1
cargo test --all-features -p kv-dynamodb -p cron-service -- --ignored "$@"
