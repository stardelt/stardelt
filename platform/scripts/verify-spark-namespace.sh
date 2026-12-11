#!/usr/bin/env bash
# No Spark driver Role is left in the platform namespace (#1112 slice 7).
#
# Every Spark driver and executor runs in `stardelt-compute`; the platform-namespace
# copies (`spark-batch-driver`, `spark-stream-driver`, `spark-cluster-driver` and its
# per-group `spark-cluster-driver-<group>` bindings, `spark-confmap-janitor`,
# `spark-executor`, `airflow-spark-submitter`, the four `<policy>-<namespace>` bindings)
# were removed. A driver runs a group's or a pipeline's own code, so a Role that lets it
# `delete pods` in the platform namespace lets it stop Nova, Keycloak, Trino or Lakekeeper.
# This script proves the hole is closed, read-only:
#
#   NS=stardelt bash scripts/verify-spark-namespace.sh
#
# Exit 0 = PASS, 1 = FAIL, 3 = UNVERIFIED (no kubectl, or the compute namespace is missing).
# A platform-namespace leftover is a FAIL, never UNVERIFIED: the hole is either closed
# or it is not (#3085 ruling on the #3475 risk reviews).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
COMPUTE="${NS}-compute"

command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }
kubectl get namespace "$COMPUTE" >/dev/null 2>&1 || { echo "UNVERIFIED (namespace $COMPUTE is missing)"; exit 3; }

failures=0

# No driver, executor, janitor or submitter identity may remain in the platform namespace:
# `grep -c` exits 1 on zero matches, so the `|| true` keeps the script alive under
# `set -euo pipefail` (D4, #507). `spark-operator-*` (the upstream Spark operator's own
# identities) never matches: the pattern names the driver/executor/janitor/submitter
# identities only, and every one of them runs in the compute namespace since slice 7.
for kind in sa role rolebinding; do
  left="$(kubectl -n "$NS" get "$kind" -o name 2>/dev/null | grep -cE 'spark-(batch-driver|stream-driver|cluster-driver|executor|confmap-janitor)|airflow-spark-submitter' || true)"
  if [ "$left" != "0" ]; then
    echo "✗ $left spark ${kind}(s) remain in namespace $NS:"
    kubectl -n "$NS" get "$kind" -o name 2>/dev/null | grep -E 'spark-(batch-driver|stream-driver|cluster-driver|executor|confmap-janitor)|airflow-spark-submitter' || true
    failures=$((failures + 1))
  else
    echo "✓ no spark driver/executor/janitor/submitter ${kind} remains in namespace $NS"
  fi
done

# The four platform-namespace guard bindings must be gone (the compute-namespace copies
# carry the `-compute` suffix and are asserted below).
left="$(kubectl get validatingadmissionpolicybinding -o name 2>/dev/null | grep -cE "spark-(batch|stream)-(executor-pods|configmaps)-${NS}\$" || true)"
if [ "$left" != "0" ]; then
  echo "✗ $left platform-namespace spark guard binding(s) remain:"
  kubectl get validatingadmissionpolicybinding -o name 2>/dev/null | grep -E "spark-(batch|stream)-(executor-pods|configmaps)-${NS}\$" || true
  failures=$((failures + 1))
else
  echo "✓ no platform-namespace spark guard binding remains"
fi

# The four compute-namespace guard bindings must exist: the guards moved, they were not
# just deleted.
for binding in "spark-stream-executor-pods-${COMPUTE}" "spark-stream-configmaps-${COMPUTE}" "spark-batch-executor-pods-${COMPUTE}" "spark-batch-configmaps-${COMPUTE}"; do
  if kubectl get validatingadmissionpolicybinding "$binding" >/dev/null 2>&1; then
    echo "✓ guard binding $binding exists"
  else
    echo "✗ guard binding $binding is missing"
    failures=$((failures + 1))
  fi
done

# Every compute-namespace driver, executor, janitor and submitter identity must be
# refused `delete pods` and `deletecollection pods` in the platform namespace. An empty
# compute namespace is a FAIL, not UNVERIFIED: the gate proves the runtime lives in
# compute, and silence would skip that proof on a fresh install (#3085 ruling).
identities="$(kubectl -n "$COMPUTE" get sa -o jsonpath='{range .items[*].metadata.name}{@}{"\n"}{end}' 2>/dev/null | grep -E '^(spark-|airflow-)' || true)"
if [ -z "$identities" ]; then
  echo "✗ no spark/airflow ServiceAccount in namespace $COMPUTE: nothing proves the runtime moved"
  failures=$((failures + 1))
else
  while IFS= read -r sa; do
    [ -n "$sa" ] || continue
    for verb in "delete pods" "deletecollection pods"; do
      # `kubectl auth can-i` exits 1 on "no": the `|| true` keeps the answer readable
      # under `set -euo pipefail` (D4, #507).
      answer="$(kubectl auth can-i $verb -n "$NS" --as="system:serviceaccount:${COMPUTE}:${sa}" 2>/dev/null || true)"
      if [ "$answer" = "no" ]; then
        echo "✓ ${sa} cannot $verb in $NS"
      else
        echo "✗ ${sa} can-i $verb in $NS: $answer"
        failures=$((failures + 1))
      fi
    done
  done <<< "$identities"
fi

if [ "$failures" -ne 0 ]; then
  exit 1
fi
echo "verify-spark-namespace: PASS (no platform-namespace Spark driver remains)"
