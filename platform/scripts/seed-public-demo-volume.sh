#!/usr/bin/env bash
# Put `sample-orders.csv` into the Volume `landing` of the public demo (stardelt#3121):
# key `playground/landing/sample-orders.csv` in bucket `volumes`. Called by
# `make public-demo YES=1` through step 6b; safe to re-run. Never prints a
# credential. Needs the bucket (`make volumes-bucket`).
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

NAMESPACE="${NAMESPACE:-stardelt}"
S3_CHECK_IMAGE="${S3_CHECK_IMAGE:-amazon/aws-cli:2.17.0@sha256:643507c10ada7964ca6157b3d799f030b90577643da9955d319a77399ed80d73}"

command -v kubectl >/dev/null 2>&1 || { echo "seed-public-demo-volume: kubectl not found" >&2; exit 1; }

umask 077
tmp="$(mktemp -d)"
pod="seed-volume-$$"

cleanup() {
  kubectl -n "$NAMESPACE" delete pod "$pod" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT

kubectl -n "$NAMESPACE" get secret stardelt-s3-creds >/dev/null 2>&1 \
  || { echo "seed-public-demo-volume: Secret stardelt-s3-creds is missing — run 'make install' or scripts/s3-secrets.sh first" >&2; exit 1; }

cat > "$tmp/pod.yaml" <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $pod
  namespace: $NAMESPACE
  labels: { app.kubernetes.io/part-of: stardelt }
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
          s3() { aws --endpoint-url "\$AWS_ENDPOINT_URL" "\$@"; }
          s3 s3api head-bucket --bucket volumes >/dev/null 2>&1 || { echo "bucket volumes does not exist: run make volumes-bucket" >&2; exit 1; }
          printf '%s\n' 'order_id,order_date,customer,country,amount_eur' \
            '1001,2026-11-02,Acme GmbH,DE,129.90' \
            '1002,2026-11-02,Nordlicht AB,SE,84.50' \
            '1003,2026-11-03,Bergmann & Sohn,AT,310.00' \
            '1004,2026-11-04,Acme GmbH,DE,57.25' \
            '1005,2026-11-05,Lumiere SARL,FR,199.99' > /tmp/sample-orders.csv
          s3 s3 cp /tmp/sample-orders.csv s3://volumes/playground/landing/sample-orders.csv >/dev/null
          size="\$(s3 s3api head-object --bucket volumes --key playground/landing/sample-orders.csv --query ContentLength --output text)"
          echo "› volume landing: sample-orders.csv present (\$size bytes)"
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
  echo "seed-public-demo-volume: the S3 pod did not succeed — its output follows" >&2
  kubectl -n "$NAMESPACE" logs "$pod" >&2 || true
  exit 1
fi
kubectl -n "$NAMESPACE" logs "$pod"
