#!/usr/bin/env bash
# Rotate the Airflow JWT secret, rolling both consumers together (stardelt/stardelt#3572).
#
# Airflow 3 signs the task-supervisor token with AIRFLOW__API_AUTH__JWT_SECRET in the scheduler
# and verifies it in the api-server; both read the key at container start. Patching the Secret
# alone changes nothing, and restarting one Deployment alone splits the pair — on
# 2026-12-14T04:00Z the api-server had been restarted after a manual rotation while the
# scheduler kept the old key, and every task pod died with
# `Invalid auth token: Signature verification failed`. `make step-app-secrets` cannot rotate it
# either: `ensure_secret` keeps an existing Secret (the install contract). This script patches
# the Secret in place, rolls both deployments, and ends with the verifier's PASS.
#
#   NS=stardelt bash scripts/rotate-airflow-jwt.sh
#
# Environment:
#   NS      namespace, default stardelt
#
# Manual by design: never run it from the install, from CI or on a schedule. A rotation kills
# every task pod in flight. The value is never printed, logged or written to a file — the
# verifier compares sha256 prefixes only.
#
# Exit 0 = rotated and verified; non-zero = failed, with the verifier naming the stale
# Deployment.
set -euo pipefail

NS="${NS:-${NAMESPACE:-stardelt}}"

command -v kubectl >/dev/null 2>&1 || { echo "rotate-airflow-jwt: kubectl not found" >&2; exit 1; }
command -v openssl >/dev/null 2>&1 || { echo "rotate-airflow-jwt: openssl not found" >&2; exit 1; }

# The shape `rand()` generates in scripts/app-secrets.sh: 32 random bytes as hex.
key="$(openssl rand -hex 32)"

# One write, the labels kept: deleting and recreating the Secret would drop them, and a
# `secretKeyRef` names the object, not a version.
kubectl -n "$NS" patch secret airflow-jwt-secret --type=merge \
  -p "{\"data\":{\"jwt-secret\":\"$(printf %s "$key" | base64 -w0)\"}}"
unset key

# Both consumers together: the scheduler signs, the api-server verifies.
kubectl -n "$NS" rollout restart deploy/airflow-api-server deploy/airflow-scheduler
kubectl -n "$NS" rollout status deploy/airflow-api-server --timeout=180s
kubectl -n "$NS" rollout status deploy/airflow-scheduler --timeout=180s

# `rollout status` calls a Deployment rolled out once every desired replica is the new one, but
# the pod it replaced can still be `Running` while it drains (the api-server's grace period is
# 30 s). The verifier reads every Running pod, so without this wait the check fails on the pod
# that is already going away: measured 2026-12-14 on the lab, `make rotate-airflow-jwt` FAILed
# on the old `pod/airflow-api-server-…` twice in a row and the same check passed a minute later.
for component in api-server scheduler; do
  for _ in $(seq 1 120); do
    draining="$(kubectl -n "$NS" get pods -l component="$component",release=airflow,tier=airflow \
      --field-selector=status.phase=Running \
      -o go-template='{{range .items}}{{if .metadata.deletionTimestamp}}{{.metadata.name}}{{"\n"}}{{end}}{{end}}')"
    if [ -z "$draining" ]; then
      break
    fi
    sleep 1
  done
done

NS="$NS" bash "$(dirname "$0")/verify-airflow-jwt.sh"
echo "rotated airflow-jwt-secret; api-server and scheduler agree"
