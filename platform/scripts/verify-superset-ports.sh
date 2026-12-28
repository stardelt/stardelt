#!/usr/bin/env bash
# Superset's web and Redis ports are for admitted callers only
# (stardelt/stardelt#4130, slice 2 of #3098).
#
#   NS=stardelt bash scripts/verify-superset-ports.sh
#
# Creates three one-shot busybox probes and deletes them again: an unlabelled pod
# (must reach neither Superset web on 8088 nor its Redis on 6379), a pod labelled
# as Nova (must reach Superset web on 8088) and a pod labelled as Superset (must
# reach Redis on 6379). Needs a CNI that enforces NetworkPolicy.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
IMAGE="busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
plain=superset-port-probe
nova_probe=superset-port-probe-nova
superset_probe=superset-port-probe-superset
problems=0
command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }
for policy in superset-ingress superset-redis-ingress; do
  kubectl get networkpolicy "$policy" -n "$NS" >/dev/null 2>&1 || {
    echo "UNVERIFIED (NetworkPolicy $policy is not installed — run make step-superset)"; exit 3; }
done
for service in superset superset-redis-master; do
  kubectl get service "$service" -n "$NS" >/dev/null 2>&1 || {
    echo "UNVERIFIED (Service $service is not installed — run make step-superset)"; exit 3; }
done
cleanup() { kubectl -n "$NS" delete pod "$plain" "$nova_probe" "$superset_probe" --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
# Each probe carries the restricted Pod Security floor (platform#1656); the
# admitted probes carry the labels the policies select on.
kubectl -n "$NS" run "$plain" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$plain" --image "$IMAGE" \
    --command 'sleep 300')" >/dev/null
kubectl -n "$NS" run "$nova_probe" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$nova_probe" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/name=nova)" >/dev/null
kubectl -n "$NS" run "$superset_probe" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$superset_probe" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/name=superset)" >/dev/null
kubectl -n "$NS" wait --for=condition=Ready pod/"$plain" pod/"$nova_probe" pod/"$superset_probe" --timeout=120s >/dev/null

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

must_fail "$plain" superset 8088 "unlabelled pod -> Superset web"
must_fail "$plain" superset-redis-master 6379 "unlabelled pod -> Superset Redis"
must_pass "$nova_probe" superset 8088 "Nova-labelled pod -> Superset web"
must_pass "$superset_probe" superset-redis-master 6379 "Superset-labelled pod -> Superset Redis"
# The FAIL branch exits first on purpose: a trailing unconditional `exit` makes
# ShellCheck (0.9 SC2317, 0.11 SC2329) call the trap-only `cleanup` unreachable.
[ "$problems" -eq 0 ] || { echo "FAIL ($problems problem(s))"; exit 1; }
echo "PASS (4 of 4)"
