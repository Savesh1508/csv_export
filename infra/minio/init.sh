#!/usr/bin/env bash
# Prepares the local S3 bucket in MinIO. Run by the one-shot
# `minio-init` service of docker-compose.yml after MinIO is healthy; safe to
# run any number of times (every step converges to the same state).
#
#   1. Bucket S3_BUCKET (un-versioned).
#   2. No anonymous access (private).
#   3. Default encryption SSE-S3 (keys from MINIO_KMS_SECRET_KEY).
#   4. Lifecycle: objects under exports/ expire after 2 days, a backstop
#      for the application's own 24-hour cleanup. MinIO does not accept the
#      AbortIncompleteMultipartUpload rule; it deletes unfinished multipart
#      uploads itself after 24 h (api stale_uploads_expiry).
#   5. Application user S3_ACCESS_KEY_ID with the least-privilege policy
#      infra/s3/app-policy.json (the same policy as on AWS). The application
#      never uses the root credentials.
set -euo pipefail

: "${MINIO_ROOT_USER:?MINIO_ROOT_USER is required}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD is required}"
: "${S3_BUCKET:?S3_BUCKET is required}"
: "${S3_ACCESS_KEY_ID:?S3_ACCESS_KEY_ID is required}"
: "${S3_SECRET_ACCESS_KEY:?S3_SECRET_ACCESS_KEY is required}"

POLICY_NAME=csv-export-app
TARGET="local/${S3_BUCKET}"

mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

mc mb --ignore-existing "$TARGET"
mc anonymous set private "$TARGET"
mc encrypt set sse-s3 "$TARGET"
# Import replaces the whole lifecycle configuration of the bucket.
mc ilm rule import "$TARGET" < /init/minio/lifecycle.json

policy="$(< /init/s3/app-policy.json)"
printf '%s' "${policy//BUCKET_NAME/$S3_BUCKET}" > /tmp/app-policy.json
# Creating an existing policy replaces its document.
mc admin policy create local "$POLICY_NAME" /tmp/app-policy.json
# Adding an existing user updates its secret key.
mc admin user add local "$S3_ACCESS_KEY_ID" "$S3_SECRET_ACCESS_KEY"
# Attaching an attached policy is an error, so check first. The image has
# no grep: bash pattern matching on the "PolicyName:" line of the user's
# info (policies are comma-separated there).
user_info="$(mc admin user info local "$S3_ACCESS_KEY_ID")"
attached=""
while IFS= read -r line; do
  if [[ "$line" == PolicyName:* ]]; then
    attached=",${line#PolicyName:},"
    attached="${attached// /}"
  fi
done <<< "$user_info"
if [[ "$attached" != *",${POLICY_NAME},"* ]]; then
  mc admin policy attach local "$POLICY_NAME" --user "$S3_ACCESS_KEY_ID"
fi

echo "Bucket ${S3_BUCKET} is ready (private, SSE-S3, lifecycle, user ${S3_ACCESS_KEY_ID})."
