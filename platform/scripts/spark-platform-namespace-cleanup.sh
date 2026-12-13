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

# A driver pod carries `spark-role`; a group `SparkConnect` server carries
# `sparkoperator.k8s.io/connect-name` (the label `verify-spark-janitor.sh` reads) and is not
# guaranteed to carry `spark-role`, so both selectors are read. Either kind needs its
# ServiceAccount and Role until the operator moves it to `<namespace>-compute`. Completed and
# failed pods are excluded: a finished driver no longer needs a Role, and a leftover pod object
# must not block every later install.
drivers="$(kubectl -n "$NAMESPACE" get pods -l 'spark-role in (driver,connect-server)' \
  --field-selector=status.phase!=Succeeded,status.phase!=Failed -o name)"
connect_servers="$(kubectl -n "$NAMESPACE" get pods -l 'sparkoperator.k8s.io/connect-name' \
  --field-selector=status.phase!=Succeeded,status.phase!=Failed -o name)"
live="$(printf '%s\n%s\n' "$drivers" "$connect_servers" | sed '/^$/d' | sort -u)"
if [ -n "$live" ]; then
  echo "spark-platform-namespace-cleanup: Spark drivers still run in $NAMESPACE; upgrade the operator first so they move to $NAMESPACE-compute:" >&2
  printf '%s\n' "$live" >&2
  exit 2
fi

# The guard bindings of the platform namespace: the unsuffixed pre-#3085 ones and the
# `<policy>-<namespace>` ones. The `-compute` copies stay. The unsuffixed names are deleted
# unconditionally, exactly as the operator twin does (`ensure_spark`): they are the
# single-instance shape that predates #3085 (one cluster holds one of each name) and
# `verify-spark-namespace.sh` names any of them left behind. `remove-cluster-objects.sh`
# keeps them only on a full uninstall while another PlatformInstance exists.
# ValidatingAdmissionPolicy is admissionregistration.k8s.io/v1, Kubernetes 1.30+, and
# `install-spark` also installs on an older cluster without the guards (`Makefile`): there
# the type does not exist, and `--ignore-not-found` does not cover that error (kubectl exits
# 1 on "the server doesn't have a resource type"), so this step runs only where the API is
# served. A discovery call that fails is an error, never "not served": skipping could leave a
# binding behind. It runs before the first delete, so a failure leaves the cluster untouched.
if ! api="$(kubectl api-resources --api-group=admissionregistration.k8s.io -o name)"; then
  echo "spark-platform-namespace-cleanup: cannot list the admissionregistration API resources" >&2
  exit 3
fi
guards=0
if grep -qx validatingadmissionpolicybindings.admissionregistration.k8s.io <<<"$api"; then
  guards=1
fi

# The shared identities, every per-group `spark-cluster-driver-<group>` (#1100), and every
# other name the release gate rejects. All three kinds are listed in one `kubectl get` held in
# a variable, so a failed or partial list aborts the cleanup: a process substitution hides its
# status and would read as "nothing to delete". `role` is listed as well as
# `serviceaccount,rolebinding`: a group's Role can outlive its ServiceAccount and RoleBinding.
# The delete set is the gate's, not an allowlist: `verify-spark-namespace.sh` FAILs on any
# `spark-*` (or `airflow-spark-submitter`) sa, role and rolebinding except the Spark
# operator's two, so a leftover this script did not know by name (an old
# `spark-connect-driver`, a renamed driver) would survive while the script reported success
# and the gate stayed red. The two operator identities are the only exclusions, by exact
# name — a prefix exclusion would hide a renamed driver, the same rule as the gate. The
# match is anchored at the object name, not anywhere in it. The prefix class carries digits
# (`rolebinding.rbac.authorization.k8s.io/…`) and the group suffix carries `.`:
# `cluster_driver_name_ok` (`operator/src/spark.rs`) admits dot-separated labels, so
# `spark-cluster-driver-team.data` is a leftover like any other. The name list is built
# before the first delete so an empty or failed list never reads as "nothing to delete".
names=(spark-batch-driver spark-stream-driver spark-cluster-driver spark-confmap-janitor spark-executor airflow-spark-submitter)
leftovers="$(kubectl -n "$NAMESPACE" get serviceaccount,role,rolebinding -o name)"
mapfile -t delete_names < <(
  {
    printf '%s\n' "${names[@]}"
    printf '%s\n' "$leftovers" \
      | sed -n -E 's#^[a-z0-9.]*/(spark-.*|airflow-spark-submitter)$#\1#p' \
      | grep -vxE 'spark-operator-controller|spark-operator-webhook'
  } | sed '/^$/d' | sort -u
)
for kind in serviceaccount role rolebinding; do
  run -n "$NAMESPACE" delete "$kind" "${delete_names[@]}" --ignore-not-found
done

# The ConfigMap janitor's workload and scripts in the platform namespace (it runs in the
# compute namespace since slice 7).
run -n "$NAMESPACE" delete cronjob spark-confmap-janitor --ignore-not-found
run -n "$NAMESPACE" delete configmap spark-confmap-janitor spark-confmap-janitor-script --ignore-not-found

if [ "$guards" = 1 ]; then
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
