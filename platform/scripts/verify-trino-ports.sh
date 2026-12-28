#!/usr/bin/env bash
# Trino's coordinator and worker ports are for admitted callers only
# (stardelt/stardelt#4129, slice 1 of #3098).
#
#   NS=stardelt bash scripts/verify-trino-ports.sh
#
# Creates two one-shot busybox probes and deletes them again: an unlabelled pod
# (must reach neither the coordinator on 8080/8443 nor a worker on 8080) and a
# pod labelled as Nova (must reach the coordinator on 8443). Needs a CNI that
# enforces NetworkPolicy.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
IMAGE="busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
plain=trino-port-probe
admitted=trino-port-probe-nova
problems=0
command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }
for policy in trino-coordinator-ingress trino-worker-ingress; do
  kubectl get networkpolicy "$policy" -n "$NS" >/dev/null 2>&1 || {
    echo "UNVERIFIED (NetworkPolicy $policy is not installed — run make trino)"; exit 3; }
done
for service in trino trino-worker; do
  kubectl get service "$service" -n "$NS" >/dev/null 2>&1 || {
    echo "UNVERIFIED (Service $service is not installed — run make trino)"; exit 3; }
done
cleanup() { kubectl -n "$NS" delete pod "$plain" "$admitted" --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
# Each probe carries the restricted Pod Security floor (platform#1656); the
# admitted probe is labelled as Nova so trino-coordinator-ingress admits it.
kubectl -n "$NS" run "$plain" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$plain" --image "$IMAGE" \
    --command 'sleep 300')" >/dev/null
kubectl -n "$NS" run "$admitted" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$admitted" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/name=nova)" >/dev/null
kubectl -n "$NS" wait --for=condition=Ready pod/"$plain" pod/"$admitted" --timeout=120s >/dev/null

must_fail() {  # pod, host, port, label
  if kubectl -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✗ $4: $2:$3 answered from an unlabelled pod"; problems=$((problems + 1))
  else
    echo "✓ $4: $2:$3 is closed"
  fi
}
must_pass() {  # pod, host, port, label
  if kubectl -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✓ $4: $2:$3 answers"
  else
    echo "✗ $4: $2:$3 does not answer — an admitted caller was cut off"; problems=$((problems + 1))
  fi
}

must_fail "$plain" trino 8080 "unlabelled pod -> coordinator HTTP"
must_fail "$plain" trino 8443 "unlabelled pod -> coordinator HTTPS"
must_fail "$plain" trino-worker 8080 "unlabelled pod -> worker"
must_pass "$admitted" trino 8443 "Nova-labelled pod -> coordinator HTTPS"
# The FAIL branch exits first on purpose: a trailing unconditional `exit` makes
# ShellCheck (0.9 SC2317, 0.11 SC2329) call the trap-only `cleanup` unreachable.
[ "$problems" -eq 0 ] || { echo "FAIL ($problems problem(s))"; exit 1; }
echo "PASS (4 of 4)"
