#!/usr/bin/env bash
# Create one plain, unversioned bucket named by `BUCKET` (idempotent). Used by
# `make backup-bucket` (`lakehouse-backup`, the object-store archive's destination,
# platform#462) and `make volumes-bucket` (`volumes`, the files of Volumes, #92).
# Versioning stays off: the archive sync is append-only and a volume's files are plain
# objects, so a version history would be a second copy of every object. Called by
# `make install` through the `backup-bucket` and `volumes-bucket` targets; safe to
# re-run, and its output is the same on every run — the bucket name, never a credential.
#
#   NAMESPACE=stardelt BUCKET=volumes bash scripts/create-plain-bucket.sh
#
# Why it exists: the volumes gateway (#92) reads and writes objects under this bucket, and a
# call on a fresh install would answer 502 `store_unavailable` without it. The SeaweedFS
# chart's bucket hook only creates the buckets it is told about, so this calls the S3 API with
# the platform identity every other consumer already uses (Secret `stardelt-s3-creds`).
#
# Versioning is deliberately NOT turned on: a volume's files are plain objects, and a version
# history would be a second copy of every upload.
#
# The S3 gateway is cluster-internal, so a local aws CLI cannot reach it: the calls run in a
# one-shot `amazon/aws-cli` pod whose credentials come from the Secret through `secretKeyRef` —
# no value ever reaches this process's argv or stdout.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

NAMESPACE="${NAMESPACE:-stardelt}"
BUCKET="${BUCKET:-}"
if [[ ! "$BUCKET" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]]; then
  echo "create-plain-bucket: set BUCKET to a bucket name (lower-case letters, digits, . and -), for example BUCKET=volumes" >&2
  exit 2
fi
S3_CHECK_IMAGE="${S3_CHECK_IMAGE:-amazon/aws-cli:2.17.0@sha256:643507c10ada7964ca6157b3d799f030b90577643da9955d319a77399ed80d73}"

command -v kubectl >/dev/null 2>&1 || { echo "create-plain-bucket: kubectl not found" >&2; exit 1; }

umask 077
tmp="$(mktemp -d)"
pod="bucket-$$"

cleanup() {
  kubectl -n "$NAMESPACE" delete pod "$pod" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT

kubectl -n "$NAMESPACE" get secret stardelt-s3-creds >/dev/null 2>&1 \
  || { echo "create-plain-bucket: Secret stardelt-s3-creds is missing — run 'make install' or scripts/s3-secrets.sh first" >&2; exit 1; }

cat > "$tmp/pod.yaml" <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $pod
  namespace: $NAMESPACE
  labels:
    app.kubernetes.io/part-of: stardelt
    app.kubernetes.io/name: s3-bucket-init
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext:
    runAsNonRoot: true
    runAsUser: 65534
    runAsGroup: 65534
    seccompProfile: { type: RuntimeDefault }
  containers:
    - name: s3
      image: $S3_CHECK_IMAGE
      securityContext:
        allowPrivilegeEscalation: false
        capabilities: { drop: ["ALL"] }
      command: ["sh", "-ec"]
      args:
        - |
          # The gateway can still be starting when this runs right after an
          # install: wait for it before deciding the bucket is absent.
          s3() { aws --endpoint-url "\$AWS_ENDPOINT_URL" "\$@"; }
          n=0
          until s3 s3api list-buckets >/dev/null 2>&1; do
            n=\$((n + 1))
            if [ "\$n" -ge 30 ]; then echo "object store at \$AWS_ENDPOINT_URL is not reachable" >&2; exit 1; fi
            sleep 2
          done
          if ! s3 s3api head-bucket --bucket "$BUCKET" >/dev/null 2>&1; then
            s3 s3api create-bucket --bucket "$BUCKET" >/dev/null
          fi
          s3 s3api head-bucket --bucket "$BUCKET"
          echo "› bucket $BUCKET: present (no versioning)"
      env:
        - name: HOME
          value: /tmp
        - name: AWS_ACCESS_KEY_ID
          valueFrom: { secretKeyRef: { name: stardelt-s3-creds, key: access-key } }
        - name: AWS_SECRET_ACCESS_KEY
          valueFrom: { secretKeyRef: { name: stardelt-s3-creds, key: secret-key } }
        - name: AWS_ENDPOINT_URL
          valueFrom: { secretKeyRef: { name: stardelt-s3-creds, key: endpoint } }
        - name: AWS_DEFAULT_REGION
          valueFrom: { secretKeyRef: { name: stardelt-s3-creds, key: region } }
YAML

kubectl -n "$NAMESPACE" apply -f "$tmp/pod.yaml" >/dev/null
if ! kubectl -n "$NAMESPACE" wait --for=jsonpath='{.status.phase}'=Succeeded --timeout=180s "pod/$pod" >/dev/null; then
  echo "create-plain-bucket: the S3 pod did not succeed — its output follows" >&2
  kubectl -n "$NAMESPACE" logs "$pod" >&2 || true
  exit 1
fi
kubectl -n "$NAMESPACE" logs "$pod"
