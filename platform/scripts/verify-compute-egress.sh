#!/usr/bin/env bash
# The compute namespace's default policy admits only its allowed peers (#1112 slice 8).
#
#   NS=stardelt bash scripts/verify-compute-egress.sh
#
# Creates one busybox probe in stardelt-compute and deletes it again: it must reach
# neither the platform PostgreSQL nor OpenBao, and must reach Lakekeeper and the
# Kubernetes API. Needs a CNI that enforces NetworkPolicy.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
COMPUTE="$NS-compute"
IMAGE="busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
probe=compute-egress-probe
problems=0
command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }
kubectl get networkpolicy compute-default -n "$COMPUTE" >/dev/null 2>&1 || {
  echo "UNVERIFIED (NetworkPolicy compute-default is not installed — run make install-spark or the operator)"; exit 3; }
cleanup() { kubectl -n "$COMPUTE" delete pod "$probe" --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
kubectl -n "$COMPUTE" run "$probe" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$probe" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/part-of=stardelt \
    --label stardelt.io/component=stream)" >/dev/null
kubectl -n "$COMPUTE" wait --for=condition=Ready pod/"$probe" --timeout=120s >/dev/null

must_fail() {  # host, port, label
  local i
  for i in $(seq 1 15); do
    if kubectl -n "$COMPUTE" exec "$probe" -- timeout 3 nc -z -w 2 "$1" "$2" >/dev/null 2>&1; then
      if [ "$i" -lt 15 ]; then sleep 2; fi
    else
      echo "✓ $3: $1:$2 is closed"
      return 0
    fi
  done
  echo "✗ $3: $1:$2 answered from the compute namespace"; problems=$((problems + 1))
}
must_pass() {  # host, port, label
  if kubectl -n "$COMPUTE" exec "$probe" -- timeout 3 nc -z -w 2 "$1" "$2" >/dev/null 2>&1; then
    echo "✓ $3: $1:$2 answers"
  else
    echo "✗ $3: $1:$2 does not answer — a legitimate peer was cut off"; problems=$((problems + 1))
  fi
}

must_fail "nova-pg-rw.$NS.svc" 5432 "platform PostgreSQL"
must_fail "openbao.$NS.svc" 8200 "OpenBao"
must_pass "lakekeeper.$NS.svc" 8181 "Lakekeeper"
must_pass "kubernetes.default.svc.cluster.local" 443 "Kubernetes API"
# The FAIL branch exits first on purpose: a trailing unconditional `exit` makes
# ShellCheck (0.9 SC2317, 0.11 SC2329) call the trap-only `cleanup` unreachable.
[ "$problems" -eq 0 ] || { echo "FAIL ($problems problem(s))"; exit 1; }
echo "PASS (compute namespace reaches only its allowed peers)"
