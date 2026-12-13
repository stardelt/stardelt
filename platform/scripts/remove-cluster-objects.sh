#!/usr/bin/env bash
# Remove the cluster-scoped objects the platform's install paths create, which no namespaced
# uninstall deletes (stardelt/stardelt#2510). `make uninstall` calls this; run it by hand with
# DRY_RUN=1 to see what it would remove.
#
#   NAMESPACE=stardelt bash scripts/remove-cluster-objects.sh
#   NAMESPACE=stardelt DRY_RUN=1 bash scripts/remove-cluster-objects.sh
#
# The names are the operator's (operator/crates/stardelt-operator/src/spark.rs and nova.rs) and
# the manifests' (manifests/spark-*.yaml, manifests/nova-deployment.yaml, including its Nova pod-label
# policies). The bindings exist in
# two shapes: the manifests write `<guard>`, the operator writes `<guard>-<namespace>`; both are
# removed. A guard policy is cluster-scoped and shared: it is kept while a PlatformInstance in
# another namespace still uses it (stardelt/stardelt#2685). Deletion is idempotent: an object
# that is not there is reported `absent`.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

NAMESPACE="${NAMESPACE:-stardelt}"
DRY_RUN="${DRY_RUN:-0}"

command -v kubectl >/dev/null 2>&1 || { echo "remove-cluster-objects: kubectl not found" >&2; exit 1; }

POLICIES=(
  # The shared Spark Connect server's two, gone since stardelt/stardelt#1829: kept here so an
  # upgrade from an older install removes them.
  spark-connect-executor-pods
  spark-connect-configmaps
  spark-stream-executor-pods
  spark-stream-configmaps
  spark-batch-executor-pods
  spark-batch-configmaps
  spark-cluster-executor-pods
  spark-cluster-configmaps
  nova-pod-label-pods
  nova-pod-label-replicasets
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

# The namespaced objects the Spark manifests create. They are not shared, so they always go;
# like remove(), DRY_RUN only reports them.
remove_ns() {
  local kind=$1 name=$2
  if [ "$DRY_RUN" != "0" ]; then
    if kubectl -n "$NAMESPACE" get "$kind" "$name" -o name >/dev/null 2>&1; then
      echo "would delete $kind/$name"
    else
      echo "absent $kind/$name"
    fi
    return
  fi
  kubectl -n "$NAMESPACE" delete "$kind" "$name" --ignore-not-found >/dev/null 2>&1 || true
}

# A shared guard policy belongs to every PlatformInstance on the cluster. Keep it while one in
# another namespace still uses it (stardelt/stardelt#2559 deliberately does the same on deletion).
other_instances() {
  kubectl get platforminstances.stardelt.io -A \
    -o jsonpath='{range .items[*]}{.spec.namespace}{"\n"}{end}' 2>/dev/null \
    | awk -v ns="$NAMESPACE" 'NF && $0 != ns { print }' | paste -sd, - || true
}
OTHERS="$(other_instances)"

# Bindings first: a policy with a binding left behind is a dangling reference. This namespace's
# bindings always go; a shared policy and its manifest-shaped binding stay while OTHERS uses them.
for p in "${POLICIES[@]}"; do remove validatingadmissionpolicybinding "$p-$NAMESPACE"; done
# The compute namespace's bindings (#1112 slice 4, manifests/spark-compute-guards.yaml).
for p in "${POLICIES[@]}"; do remove validatingadmissionpolicybinding "$p-$NAMESPACE-compute"; done
if [ -n "$OTHERS" ]; then
  for p in "${POLICIES[@]}"; do
    echo "kept validatingadmissionpolicy/$p (PlatformInstance in $OTHERS uses it)"
    echo "kept validatingadmissionpolicybinding/$p (PlatformInstance in $OTHERS uses it)"
  done
else
  for p in "${POLICIES[@]}"; do remove validatingadmissionpolicybinding "$p"; done
  for p in "${POLICIES[@]}"; do remove validatingadmissionpolicy "$p"; done
fi

# The Spark driver identities and their RBAC (stardelt/stardelt#2685): namespaced, not shared.
for sa in spark-stream-driver spark-batch-driver airflow-spark-submitter; do
  remove_ns serviceaccount "$sa"
  remove_ns role "$sa"
  remove_ns rolebinding "$sa"
done
remove namespace "$NAMESPACE-compute"

# Nova's token reviewer (stardelt/stardelt#2489): one pair per namespace.
remove clusterrolebinding "nova-agent-token-reviewer-$NAMESPACE"
remove clusterrole "nova-agent-token-reviewer-$NAMESPACE"

echo "remove-cluster-objects: done (namespace $NAMESPACE)"
