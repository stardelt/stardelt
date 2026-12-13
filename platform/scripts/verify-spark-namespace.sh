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
# Exit 0 = PASS, 1 = FAIL, 3 = UNVERIFIED (no kubectl, the compute namespace is missing,
# or a list the gate needs failed).
# A platform-namespace leftover is a FAIL, never UNVERIFIED: the hole is either closed
# or it is not (#3085 ruling on the #3475 risk reviews). A list that fails is never read
# as "nothing remains": a failed `kubectl get` must not quietly satisfy a check.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
COMPUTE="${NS}-compute"

failures=0

# A failed API call is UNVERIFIED unless a leftover was already proven: a proven
# `pods: delete` hole always wins over "nothing was checked" (#3502 re-review Medium).
# `verify-release.sh` maps exit 1 to FAIL and exit 3 to UNVERIFIED, so this ordering
# keeps a real finding visible when a later list fails.
unverified() {
  if [ "$failures" -gt 0 ]; then
    echo "✗ $1 — $failures leftover(s) were already proven, so this is a FAIL"
    exit 1
  fi
  echo "$1"
  exit 3
}

command -v kubectl >/dev/null 2>&1 || unverified "UNVERIFIED (kubectl not found)"
kubectl get namespace "$COMPUTE" >/dev/null 2>&1 || unverified "UNVERIFIED (namespace $COMPUTE is missing)"

err="$(mktemp)"
trap 'rm -f "$err"' EXIT

# List one kind, or exit 3 when the API call itself fails. `grep -c` exits 1 on zero
# matches, so the `|| true` after it keeps the script alive under `set -euo pipefail`
# (D4, #507) — but only around the count, never around the kubectl call.
# Every `spark-*` identity fails, not an allowlist of the five known names: a leftover
# from an older install, or one renamed driver, is the same `delete pods` hole (#3085
# ruling; #3502 risk review High). The upstream Spark operator's own identities
# (`spark-operator-controller` and `spark-operator-webhook`, installed into this namespace
# by `make install-spark-operator`) are the only exclusions, enumerated by exact object name:
# a name-prefix exclusion would hide a renamed driver such as `spark-operator-driver`
# (#3502 re-review Low). They run the operator, not a group's code.
# Per-group `spark-cluster-driver-<group>` leftovers are also caught. Today only the
# operator's reconcile removes them, for the clusters it reconciles; #3520 adds the same
# deletion to `make install-spark`. An inert binding to a deleted shared Role is still a
# leftover the gate names rather than hides.
for kind in sa role rolebinding; do
  if ! names="$(kubectl -n "$NS" get "$kind" -o name 2>"$err")"; then
    unverified "UNVERIFIED (cannot list $kind in $NS): $(tail -n 1 "$err")"
  fi
  matching="$(printf '%s\n' "$names" | grep -E 'spark-|airflow-spark-submitter' | grep -vE '/(spark-operator-controller|spark-operator-webhook)$' || true)"
  if [ -n "$matching" ]; then
    echo "✗ $(printf '%s\n' "$matching" | grep -c . || true) spark ${kind}(s) remain in namespace $NS:"
    printf '%s\n' "$matching"
    failures=$((failures + 1))
  else
    echo "✓ no spark driver/executor/janitor/submitter ${kind} remains in namespace $NS"
  fi
done

# The admission guards need ValidatingAdmissionPolicy (admissionregistration.k8s.io/v1,
# Kubernetes 1.30+). `make install-spark` skips them on an older cluster, so this gate
# must skip them too instead of turning a supported install into a permanent UNVERIFIED
# (#3502 risk review Low). A failed discovery call is UNVERIFIED, never "not served":
# collapsing the two would let a forbidden or broken API call skip five checks and still
# exit 0 (#3502 re-review Medium).
if ! api="$(kubectl api-resources --api-group=admissionregistration.k8s.io -o name 2>"$err")"; then
  unverified "UNVERIFIED (cannot list API resources): $(tail -n 1 "$err")"
fi
guards=0
if printf '%s\n' "$api" | grep -qx 'validatingadmissionpolicies.admissionregistration.k8s.io'; then
  guards=1
else
  echo "note: ValidatingAdmissionPolicy API is not served — the five guard checks are skipped"
fi

if [ "$guards" = "1" ]; then
  # Every platform-namespace spark guard binding must be gone: the suffixed ones for this
  # instance (`spark-{batch,stream,cluster}-{executor-pods,configmaps}-${NS}`, the cluster
  # pair included, which the cleanup deletes too) and the four unsuffixed pre-#3085 bindings
  # (`spark-{batch,stream}-{executor-pods,configmaps}`), which the operator cleanup and #3520
  # now delete. The policy prefixes are enumerated, not `spark-.*-${NS}`: a second
  # PlatformInstance in `foo-${NS}` owns `spark-stream-executor-pods-foo-${NS}`, which a
  # wildcard would FAIL here for the wrong instance (#3502 re-review Low). An allowlist of
  # the batch/stream pair printed "none remains" over real leftovers (#3502 re-review
  # Mediums). The compute-namespace copies carry the `-${COMPUTE}` suffix, so they match
  # neither pattern and are asserted separately below.
  if ! bindings="$(kubectl get validatingadmissionpolicybinding -o name 2>"$err")"; then
    unverified "UNVERIFIED (cannot list validatingadmissionpolicybinding): $(tail -n 1 "$err")"
  fi
  pattern="/(spark-(batch|stream|cluster)-(executor-pods|configmaps))-${NS}\$|/(spark-(batch|stream)-(executor-pods|configmaps))\$"
  left="$(printf '%s\n' "$bindings" | grep -cE "$pattern" || true)"
  if [ "$left" != "0" ]; then
    echo "✗ $left platform-namespace spark guard binding(s) remain:"
    printf '%s\n' "$bindings" | grep -E "$pattern" || true
    failures=$((failures + 1))
  else
    echo "✓ no platform-namespace spark guard binding remains"
  fi

  # The four compute-namespace guard bindings must exist: the guards moved, they were not
  # just deleted. `--ignore-not-found` separates "absent" (a FAIL) from "the API call
  # failed" (UNVERIFIED with the server message, never a silent missing binding).
  for binding in "spark-stream-executor-pods-${COMPUTE}" "spark-stream-configmaps-${COMPUTE}" "spark-batch-executor-pods-${COMPUTE}" "spark-batch-configmaps-${COMPUTE}"; do
    if ! found="$(kubectl get validatingadmissionpolicybinding "$binding" --ignore-not-found -o name 2>"$err")"; then
      unverified "UNVERIFIED (cannot read guard binding $binding): $(tail -n 1 "$err")"
    fi
    if [ -n "$found" ]; then
      echo "✓ guard binding $binding exists"
    else
      echo "✗ guard binding $binding is missing"
      failures=$((failures + 1))
    fi
  done
fi

# Every compute-namespace driver, executor, janitor and submitter identity must be
# refused `delete pods` and `deletecollection pods` in the platform namespace. An empty
# compute namespace is a FAIL, not UNVERIFIED: the gate proves the runtime lives in
# compute, and silence would skip that proof on a fresh install (#3085 ruling). A failed
# list is UNVERIFIED, not an empty namespace.
if ! sa_names="$(kubectl -n "$COMPUTE" get sa -o name 2>"$err")"; then
  unverified "UNVERIFIED (cannot list ServiceAccounts in $COMPUTE): $(tail -n 1 "$err")"
fi
identities="$(printf '%s\n' "$sa_names" | sed 's#^serviceaccount/##' | grep -E '^(spark-|airflow-)' || true)"
if [ -z "$identities" ]; then
  echo "✗ no spark/airflow ServiceAccount in namespace $COMPUTE: nothing proves the runtime moved"
  failures=$((failures + 1))
else
  while IFS= read -r sa; do
    [ -n "$sa" ] || continue
    for verb in delete deletecollection; do
      # `kubectl auth can-i` exits 1 on "no": the `|| true` keeps the answer readable
      # under `set -euo pipefail` (D4, #507). An API error leaves the answer empty, and
      # an empty answer stays a FAIL below rather than passing.
      answer="$(kubectl auth can-i "$verb" pods -n "$NS" --as="system:serviceaccount:${COMPUTE}:${sa}" 2>"$err" || true)"
      if [ "$answer" = "no" ]; then
        echo "✓ ${sa} cannot ${verb} pods in $NS"
      else
        detail="$(tail -n 1 "$err")"
        echo "✗ ${sa} can-i ${verb} pods in $NS: ${answer:-no answer}${detail:+ ($detail)}"
        failures=$((failures + 1))
      fi
    done
  done <<< "$identities"
fi

if [ "$failures" -ne 0 ]; then
  exit 1
fi
echo "verify-spark-namespace: PASS (no platform-namespace Spark driver remains)"
