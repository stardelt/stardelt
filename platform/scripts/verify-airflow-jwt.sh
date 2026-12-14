#!/usr/bin/env bash
# Prove both Airflow JWT consumers hold the Secret's current key (stardelt/stardelt#3572).
#
# Airflow 3 mints the task-supervisor token from AIRFLOW__API_AUTH__JWT_SECRET in the
# scheduler and verifies it in the api-server. Both read the key into their process
# environment at container start, so a rotation only takes effect when both Deployments are
# replaced together. On 2026-12-14T04:00Z the Secret had been rotated and only the api-server
# restarted; the scheduler kept the old key and every task pod died on its first supervisor
# call with `Invalid auth token: Signature verification failed`.
#
#   NS=stardelt bash scripts/verify-airflow-jwt.sh
#
# Environment:
#   NS      namespace, default stardelt
#
# Read-only: nothing is created, patched or deleted. The key is hashed inside the pod, and only
# a sha256 prefix is compared and printed — never the value.
#
# Only api-server and scheduler are checked: the chart's `jwtSecretName` wires the key into
# those two Deployments (helm-values/airflow.yaml:76), and the dag-processor and triggerer pods
# carry no AIRFLOW__API_AUTH__JWT_SECRET at all (measured: 0 bytes).
#
# Exit 0 = PASS, 1 = FAIL (a running consumer holds a different key), 3 = UNVERIFIED (could not
# see the subject: no kubectl, no Secret, no running pod).
set -euo pipefail

NS="${NS:-${NAMESPACE:-stardelt}}"

unverified() { echo "UNVERIFIED ($*)"; exit 3; }
fail() { echo "FAIL $*"; exit 1; }

command -v kubectl >/dev/null 2>&1 || unverified "kubectl not found"

# The expected value once, hashed on the way: the Secret's data is base64 in JSON, the sha256
# prefix is what every consumer is compared against.
if ! expected="$(kubectl -n "$NS" get secret airflow-jwt-secret \
  -o go-template='{{index .data "jwt-secret" | base64decode}}' | sha256sum | cut -c1-16)"; then
  unverified "cannot read Secret airflow-jwt-secret in $NS"
fi
[ -n "$expected" ] || unverified "Secret airflow-jwt-secret has no jwt-secret key"

# Every `Running` pod of each consumer, not `kubectl exec deploy/…`: during a rollout an old
# pod can still answer, and `-c` is explicit because the scheduler pod has a second container
# (`scheduler-log-groomer`) with no JWT variable, which hashes the empty string.
for spec in airflow-api-server:api-server:api-server airflow-scheduler:scheduler:scheduler; do
  deployment="${spec%%:*}"
  rest="${spec#*:}"
  container="${rest%%:*}"
  component="${rest#*:}"

  pods="$(kubectl -n "$NS" get pods -l component="$component",release=airflow,tier=airflow \
    --field-selector=status.phase=Running -o name)"
  [ -n "$pods" ] || fail "airflow-jwt: no running $component pod"

  while IFS= read -r pod; do
    [ -n "$pod" ] || continue
    # shellcheck disable=SC2016  # the pod's shell expands the variable, not this one
    if ! got="$(kubectl -n "$NS" exec "$pod" -c "$container" -- \
      sh -c 'printf %s "$AIRFLOW__API_AUTH__JWT_SECRET" | sha256sum | cut -c1-16')"; then
      fail "airflow-jwt: cannot read the key from $pod -c $container"
    fi
    if [ -z "$got" ] || [ "$got" != "$expected" ]; then
      fail "airflow-jwt: $pod holds $got, Secret holds $expected — kubectl -n $NS rollout restart deploy/$deployment"
    fi
  done <<< "$pods"
done

echo "PASS airflow-jwt: api-server and scheduler both hold $expected"
