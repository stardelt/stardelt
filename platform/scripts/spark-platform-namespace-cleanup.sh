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
# `<namespace>-compute`, 3 = the admissionregistration API could not be listed, so whether a
# guard binding exists is unknown. A failed driver list or object list is not one of these:
# it propagates kubectl's own status and `install-spark` stops there.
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

drivers="$(kubectl -n "$NAMESPACE" get pods -l 'spark-role in (driver,connect-server)' \
  --field-selector=status.phase!=Succeeded,status.phase!=Failed -o name)"
if [ -n "$drivers" ]; then
  echo "spark-platform-namespace-cleanup: Spark drivers still run in $NAMESPACE; upgrade the operator first so they move to $NAMESPACE-compute:" >&2
  printf '%s\n' "$drivers" >&2
  exit 2
fi

# The shared identities, and every per-group `spark-cluster-driver-<group>` (#1100). All
# three kinds are listed in one `kubectl get` held in a variable, so a failed or partial list
# aborts the cleanup: a process substitution hides its status and would read as "nothing to
# delete". `role` is listed as well as `serviceaccount,rolebinding`: a group's Role can
# outlive its ServiceAccount and RoleBinding, and the gate rejects every `spark-*` role.
# The prefix class carries digits (`rolebinding.rbac.authorization.k8s.io/…`); without them
# an inert per-group RoleBinding whose ServiceAccount is gone survives while this script
# reports success — `verify-spark-namespace.sh` names such a binding, not hides it.
# The group suffix carries `.`: `cluster_driver_name_ok` (`operator/src/spark.rs`) admits
# dot-separated labels, so `spark-cluster-driver-team.data` is a leftover like any other.
names=(spark-batch-driver spark-stream-driver spark-cluster-driver spark-confmap-janitor spark-executor airflow-spark-submitter)
leftovers="$(kubectl -n "$NAMESPACE" get serviceaccount,role,rolebinding -o name)"
mapfile -t groups < <(printf '%s\n' "$leftovers" \
  | sed -n 's#^[a-z0-9.]*/\(spark-cluster-driver-[a-z0-9.-]*\)$#\1#p' | sort -u)
for kind in serviceaccount role rolebinding; do
  run -n "$NAMESPACE" delete "$kind" "${names[@]}" "${groups[@]}" --ignore-not-found
done

# The ConfigMap janitor's workload and scripts in the platform namespace (it runs in the
# compute namespace since slice 7).
run -n "$NAMESPACE" delete cronjob spark-confmap-janitor --ignore-not-found
run -n "$NAMESPACE" delete configmap spark-confmap-janitor spark-confmap-janitor-script --ignore-not-found

# The guard bindings of the platform namespace: the unsuffixed pre-#3085 ones and the
# `<policy>-<namespace>` ones. The `-compute` copies stay. The unsuffixed names are deleted
# unconditionally, exactly as the operator twin does (`ensure_spark`): they are the
# single-instance shape that predates #3085 (one cluster holds one of each name) and
# `verify-spark-namespace.sh` names any of them left behind. `remove-cluster-objects.sh`
# keeps them only on a full uninstall while another PlatformInstance exists.
# ValidatingAdmissionPolicy is
# admissionregistration.k8s.io/v1, Kubernetes 1.30+, and `install-spark` also installs on
# an older cluster without the guards (`Makefile`): there the type does not exist, and
# `--ignore-not-found` does not cover that error (kubectl exits 1 on "the server doesn't
# have a resource type"), so this step runs only where the API is served. A discovery call
# that fails is an error, never "not served": skipping could leave a binding behind.
if ! api="$(kubectl api-resources --api-group=admissionregistration.k8s.io -o name)"; then
  echo "spark-platform-namespace-cleanup: cannot list the admissionregistration API resources" >&2
  exit 3
fi
if grep -qx validatingadmissionpolicybindings.admissionregistration.k8s.io <<<"$api"; then
  bindings=()
  for policy in spark-batch-executor-pods spark-batch-configmaps spark-stream-executor-pods \
    spark-stream-configmaps spark-cluster-executor-pods spark-cluster-configmaps; do
    bindings+=("$policy" "$policy-$NAMESPACE")
  done
  run delete validatingadmissionpolicybinding "${bindings[@]}" --ignore-not-found
fi
if [ "$DRY_RUN" = 1 ]; then
  echo "spark-platform-namespace-cleanup: dry run — nothing was deleted"
else
  echo "spark-platform-namespace-cleanup: the pre-slice-7 Spark identities, janitor and platform-namespace guard bindings are gone from $NAMESPACE"
fi
