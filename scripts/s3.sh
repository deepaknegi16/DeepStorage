#!/usr/bin/env bash
#
# Checks the S3-compatible API end to end with boto3, the AWS SDK for Python.
#
#   scripts/s3.sh [s3-endpoint] [native-endpoint] [access-key] [secret-key] [bucket]
#
# Starts nothing: run chunk-service, and data-service with the S3 API on, first:
#
#   java -jar data-service/target/data-service-*.jar --deepstorage.s3.enabled=true \
#        --deepstorage.s3.access-key=testkey --deepstorage.s3.secret-key=testsecret
#
# boto3 is installed into a virtualenv under $TMPDIR the first time, which needs network access.
set -uo pipefail

S3="${1:-http://localhost:9000}"
NATIVE="${2:-http://localhost:8080}"
AK="${3:-testkey}"
SK="${4:-testsecret}"
BUCKET="${5:-deepstorage}"

VENV="${TMPDIR:-/tmp}/deepstorage-s3-venv"
if ! "$VENV/bin/python" -c 'import boto3' 2>/dev/null; then
  echo "Installing boto3 into $VENV ..."
  python3 -m venv "$VENV" && "$VENV/bin/pip" install -q boto3 || { echo "could not install boto3"; exit 2; }
fi
# -I: isolated mode, so nothing from the current directory is imported in place of a real module.
exec "$VENV/bin/python" -I "$(dirname "$0")/s3_check.py" "$S3" "$NATIVE" "$AK" "$SK" "$BUCKET"
