#!/usr/bin/env bash
# The make path's half of #1112 slice 7 (#3085): delete the Spark identities, guard bindings
# and the ConfigMap janitor that an install before slice 7 left in the platform namespace.
# The operator path deletes the same objects on every Lakehouse reconcile
# (operator/crates/stardelt-operator/src/provision.rs, `ensure_spark`). A make-path install
# has no Lakehouse and so no reconcile: `make install-spark` runs this script instead.
#
#   NAMESPACE=stardelt bash scripts/spark-platform-namespace-cleanup.sh
#   DRY_RUN=1 NAMESPACE=stardelt bash scripts/spark-platform-namespace-cleanup.sh   # print only
#
# Exit 0 = done (or nothing to do), 2 = refused: a Spark driver or Connect server still runs
# in the platform namespace and needs these Roles until the operator moves it to
# `<namespace>-compute`.
set -euo pipefail
NAMESPACE="${NAMESPACE:-stardelt}"
DRY_RUN="${DRY_RUN:-0}"

run() {
  if [ "$DRY_RUN" = 1 ]; then
    echo "would run: kubectl $*"
  else
    kubectl "$@"
  fi
}

drivers="$(kubectl -n "$NAMESPACE" get pods -l 'spark-role in (driver,connect-server)' -o name)"
if [ -n "$drivers" ]; then
  echo "spark-platform-namespace-cleanup: Spark drivers still run in $NAMESPACE; upgrade the operator first so they move to $NAMESPACE-compute:" >&2
  printf '%s\n' "$drivers" >&2
  exit 2
fi

# The shared identities, and every per-group `spark-cluster-driver-<group>` (#1100).
names=(spark-batch-driver spark-stream-driver spark-cluster-driver spark-confmap-janitor spark-executor airflow-spark-submitter)
mapfile -t groups < <(kubectl -n "$NAMESPACE" get serviceaccount,rolebinding -o name \
  | sed -n 's#^[a-z.]*/\(spark-cluster-driver-[a-z0-9-]*\)$#\1#p' | sort -u)
for kind in serviceaccount role rolebinding; do
  run -n "$NAMESPACE" delete "$kind" "${names[@]}" "${groups[@]}" --ignore-not-found
done

# The ConfigMap janitor's workload and scripts in the platform namespace (it runs in the
# compute namespace since slice 7).
run -n "$NAMESPACE" delete cronjob spark-confmap-janitor --ignore-not-found
run -n "$NAMESPACE" delete configmap spark-confmap-janitor spark-confmap-janitor-script --ignore-not-found

# The guard bindings of the platform namespace: the unsuffixed pre-#3085 ones and the
# `<policy>-<namespace>` ones. The `-compute` copies stay.
bindings=()
for policy in spark-batch-executor-pods spark-batch-configmaps spark-stream-executor-pods \
  spark-stream-configmaps spark-cluster-executor-pods spark-cluster-configmaps; do
  bindings+=("$policy" "$policy-$NAMESPACE")
done
run delete validatingadmissionpolicybinding "${bindings[@]}" --ignore-not-found
echo "spark-platform-namespace-cleanup: no Spark driver identity is left in $NAMESPACE"
