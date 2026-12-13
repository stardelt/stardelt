#!/usr/bin/env bash
# No Spark driver Role is left in the platform namespace (#1112 slice 7).
#
# Every Spark driver and executor runs in `stardelt-compute`; the platform-namespace
# copies (`spark-batch-driver`, `spark-stream-driver`, `spark-confmap-janitor`,
# `spark-executor`, `airflow-spark-submitter`, the four `<policy>-<namespace>` bindings)
# were removed. A driver runs a group's or a pipeline's own code, so a Role that lets it
# `delete pods` in the platform namespace lets it stop Nova, Keycloak, Trino or Lakekeeper.
# This script proves the hole is closed, read-only:
#
#   NS=stardelt bash scripts/verify-spark-namespace.sh
#
# Exit 0 = PASS, 1 = FAIL, 3 = UNVERIFIED (no kubectl, or the compute namespace is missing).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
COMPUTE="${NS}-compute"

command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }
kubectl get namespace "$COMPUTE" >/dev/null 2>&1 || { echo "UNVERIFIED (namespace $COMPUTE is missing)"; exit 3; }

failures=0

# No driver ServiceAccount may remain in the platform namespace: `grep -c` exits 1 on zero
# matches, so the `|| true` keeps the script alive under `set -euo pipefail` (D4, #507).
left="$(kubectl -n "$NS" get sa -o name | grep -c 'spark-.*driver' || true)"
if [ "$left" != "0" ]; then
  echo "✗ $left spark driver ServiceAccount(s) remain in namespace $NS"
  failures=$((failures + 1))
else
  echo "✓ no spark driver ServiceAccount remains in namespace $NS"
fi

# Every compute-namespace driver must be refused `delete pods` in the platform namespace.
drivers="$(kubectl -n "$COMPUTE" get sa -o jsonpath='{range .items[*].metadata.name}{@}{"\n"}{end}' 2>/dev/null | grep '^spark-.*driver' || true)"
if [ -z "$drivers" ]; then
  echo "UNVERIFIED (no spark driver ServiceAccount in namespace $COMPUTE)"
  exit 3
fi
while IFS= read -r sa; do
  [ -n "$sa" ] || continue
  answer="$(kubectl auth can-i delete pods -n "$NS" --as="system:serviceaccount:${COMPUTE}:${sa}")"
  if [ "$answer" = "no" ]; then
    echo "✓ ${sa} cannot delete pods in $NS"
  else
    echo "✗ ${sa} can-i delete pods in $NS: $answer"
    failures=$((failures + 1))
  fi
done <<< "$drivers"

if [ "$failures" -ne 0 ]; then
  exit 1
fi
echo "verify-spark-namespace: PASS (no platform-namespace Spark driver remains)"
