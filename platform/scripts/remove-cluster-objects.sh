#!/usr/bin/env bash
# Remove the cluster-scoped objects the platform's install paths create, which no namespaced
# uninstall deletes (stardelt/stardelt#2510). `make uninstall` calls this; run it by hand with
# DRY_RUN=1 to see what it would remove.
#
#   NAMESPACE=stardelt bash scripts/remove-cluster-objects.sh
#   NAMESPACE=stardelt DRY_RUN=1 bash scripts/remove-cluster-objects.sh
#
# The names are the operator's (operator/crates/stardelt-operator/src/spark.rs and nova.rs) and
# the manifests' (manifests/spark-*.yaml, manifests/nova-deployment.yaml). The bindings exist in
# two shapes: the manifests write `<guard>`, the operator writes `<guard>-<namespace>`; both are
# removed. Deletion is idempotent: an object that is not there is reported `absent`.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

NAMESPACE="${NAMESPACE:-stardelt}"
DRY_RUN="${DRY_RUN:-0}"

command -v kubectl >/dev/null 2>&1 || { echo "remove-cluster-objects: kubectl not found" >&2; exit 1; }

POLICIES=(
  spark-connect-executor-pods
  spark-connect-configmaps
  spark-stream-executor-pods
  spark-stream-configmaps
  spark-batch-executor-pods
  spark-batch-configmaps
  spark-cluster-executor-pods
  spark-cluster-configmaps
)

remove() {
  local kind=$1 name=$2
  if [ "$DRY_RUN" != "0" ]; then
    if kubectl get "$kind" "$name" -o name >/dev/null 2>&1; then
      echo "would delete $kind/$name"
    else
      echo "absent $kind/$name"
    fi
    return
  fi
  local out
  out="$(kubectl delete "$kind" "$name" --ignore-not-found -o name)" \
    || { echo "remove-cluster-objects: could not delete $kind/$name" >&2; exit 1; }
  if [ -n "$out" ]; then echo "deleted $out"; else echo "absent $kind/$name"; fi
}

# Bindings first: a policy with a binding left behind is a dangling reference.
for p in "${POLICIES[@]}"; do remove validatingadmissionpolicybinding "$p-$NAMESPACE"; done
for p in "${POLICIES[@]}"; do remove validatingadmissionpolicybinding "$p"; done
for p in "${POLICIES[@]}"; do remove validatingadmissionpolicy "$p"; done

# Nova's token reviewer (stardelt/stardelt#2489): one pair per namespace.
remove clusterrolebinding "nova-agent-token-reviewer-$NAMESPACE"
remove clusterrole "nova-agent-token-reviewer-$NAMESPACE"

echo "remove-cluster-objects: done (namespace $NAMESPACE)"
