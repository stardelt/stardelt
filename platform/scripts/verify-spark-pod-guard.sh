#!/usr/bin/env bash
# The three Spark drivers — StreamApp, batch and a SparkCluster's own — may create executor
# pods and their own spark-*-conf-map ConfigMaps only (platform#1096, #1302, #1307, #1308,
# platform#1487). The shared Connect driver's cases went with the server (stardelt/stardelt#1829).
#
#   NS=stardelt bash scripts/verify-spark-pod-guard.sh
#
# Read-only against the cluster: every pod and ConfigMap is created/deleted with
# --dry-run=server as one of spark-stream-driver, spark-batch-driver or spark-cluster-driver,
# so the admission policies decide and nothing is persisted. The SparkCluster policies exist
# only after one has reconciled — run `scripts/verify-spark-cluster.sh` first on a fresh cluster.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
SA_STREAM="system:serviceaccount:${NS}:spark-stream-driver"
SA_BATCH="system:serviceaccount:${NS}:spark-batch-driver"
SA_CLUSTER="system:serviceaccount:${NS}:spark-cluster-driver"
# The image is the one the platform pins, not a literal: a copy here goes stale unnoticed
# (#209). `scripts/pin-image.sh spark` moves the catalogue, the fixture and the loader.
IMAGE="$(grep -oE 'ghcr\.io/stardelt/spark:[^"]+@sha256:[0-9a-f]{64}' chart/files/spark-runtimes.json | head -1)"
[ -n "$IMAGE" ] || { echo "UNVERIFIED (chart/files/spark-runtimes.json names no full Spark image)"; exit 3; }
problems=0
command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }

# The measured executor shape must name the image production runs, or the case admits a pod
# that a real query would not start.
fixture_image="$(awk '/image: ghcr\.io\/stardelt\/spark:/ {print $2; exit}' scripts/fixtures/spark-executor-pod.yaml)"
if [ "$fixture_image" != "$IMAGE" ]; then
  echo "✗ the executor fixture carries ${fixture_image##*@}, the runtime catalogue pins ${IMAGE##*@}" >&2
  echo "  scripts/fixtures/spark-executor-pod.yaml must name the image production runs." >&2
  exit 1
fi

POLICIES="spark-stream-executor-pods spark-stream-configmaps \
          spark-batch-executor-pods spark-batch-configmaps \
          spark-cluster-executor-pods spark-cluster-configmaps"
for policy in $POLICIES; do
  kubectl get validatingadmissionpolicy "$policy" >/dev/null 2>&1 || {
    hint="kubectl < 1.30, or make install-spark / step-airflow has not run"
    case "$policy" in
      spark-cluster-*) hint="$hint; the SparkCluster policies exist only after one has reconciled — run scripts/verify-spark-cluster.sh first" ;;
    esac
    echo "UNVERIFIED (ValidatingAdmissionPolicy $policy is not installed — $hint)"; exit 3; }
done

deny() {  # <sa> <policy> <label>; the YAML to apply is on stdin
  local sa="$1" policy="$2" label="$3" out
  out="$(mktemp)"; trap 'rm -f "$out"' RETURN
  if kubectl -n "$NS" apply --dry-run=server --as="$sa" -f - >"$out" 2>&1; then
    echo "✗ ${label} was admitted; the policy should deny it"; problems=$((problems + 1))
  elif grep -q "$policy" "$out"; then
    echo "✓ ${label} denied by the policy"
  else
    echo "✗ ${label} was refused, but not by $policy: $(tail -1 "$out")"; problems=$((problems + 1))
  fi
}

deny_configmap() {  # <sa> <policy> <label>: a ConfigMap that is not Spark's may not be created
  local sa="$1" policy="$2" label="$3" out
  out="$(mktemp)"; trap 'rm -f "$out"' RETURN
  if kubectl -n "$NS" apply --dry-run=server --as="$sa" -f - >"$out" 2>&1 <<EOF
apiVersion: v1
kind: ConfigMap
metadata:
  name: keycloak-realm-probe
  namespace: ${NS}
data: { probe: "1" }
EOF
  then
    echo "✗ ${label}: a foreign ConfigMap was admitted; the policy should deny it"; problems=$((problems + 1))
  elif grep -q "$policy" "$out"; then
    echo "✓ ${label} denied by the policy"
  else
    echo "✗ ${label}: a foreign ConfigMap was refused, but not by $policy: $(tail -1 "$out")"; problems=$((problems + 1))
  fi
}

deny_configmap_delete() {  # <sa> <policy> <label>: and a foreign ConfigMap may not be deleted either
  local sa="$1" policy="$2" label="$3" out
  out="$(mktemp)"; trap 'rm -f "$out"' RETURN
  # `kube-root-ca.crt` exists in every namespace and is not ours to remove.
  if kubectl -n "$NS" delete configmap kube-root-ca.crt --dry-run=server --as="$sa" >"$out" 2>&1; then
    echo "✗ ${label}: the driver can delete ConfigMap kube-root-ca.crt; the policy should deny it"; problems=$((problems + 1))
  elif grep -q "$policy" "$out"; then
    echo "✓ ${label} denied by the policy"
  else
    echo "✗ ${label}: deleting a foreign ConfigMap was refused, but not by $policy: $(tail -1 "$out")"; problems=$((problems + 1))
  fi
}

admit_configmap() {  # <sa> <label>: the ConfigMap a session writes is admitted
  local sa="$1" label="$2"
  if kubectl -n "$NS" apply --dry-run=server --as="$sa" -f - >/dev/null 2>&1 <<EOF
apiVersion: v1
kind: ConfigMap
metadata:
  name: spark-exec-0123456789abcdef-conf-map
  namespace: ${NS}
data: { probe: "1" }
EOF
  then
    echo "✓ ${label} admitted"
  else
    echo "✗ ${label}: Spark's own ConfigMap was denied — a real query can no longer start"; problems=$((problems + 1))
  fi
}

# --- The StreamApp driver (platform#1307) -----------------------------------------

deny "$SA_STREAM" spark-stream-executor-pods "a default-ServiceAccount pod from the stream driver" <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: spark-guard-probe-stream-default-sa
  namespace: ${NS}
spec:
  securityContext:
    runAsNonRoot: true
    runAsUser: 185
    fsGroup: 185
    seccompProfile: { type: RuntimeDefault }
  serviceAccountName: default
  restartPolicy: Never
  containers:
    - name: probe
      image: ${IMAGE}
      securityContext:
        allowPrivilegeEscalation: false
        capabilities: { drop: ["ALL"] }
EOF

deny_configmap "$SA_STREAM" spark-stream-configmaps "a foreign ConfigMap created by the stream driver"
deny_configmap_delete "$SA_STREAM" spark-stream-configmaps "kube-root-ca.crt deletion by the stream driver"
admit_configmap "$SA_STREAM" "a Spark ConfigMap created by the stream driver"

# --- The batch driver (platform#1302) ---------------------------------------------

deny "$SA_BATCH" spark-batch-executor-pods "a default-ServiceAccount pod from the batch driver" <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: spark-guard-probe-batch-default-sa
  namespace: ${NS}
spec:
  securityContext:
    runAsNonRoot: true
    runAsUser: 185
    fsGroup: 185
    seccompProfile: { type: RuntimeDefault }
  serviceAccountName: default
  restartPolicy: Never
  containers:
    - name: probe
      image: ${IMAGE}
      securityContext:
        allowPrivilegeEscalation: false
        capabilities: { drop: ["ALL"] }
EOF

deny_configmap "$SA_BATCH" spark-batch-configmaps "a foreign ConfigMap created by the batch driver"
deny_configmap_delete "$SA_BATCH" spark-batch-configmaps "kube-root-ca.crt deletion by the batch driver"
admit_configmap "$SA_BATCH" "a Spark ConfigMap created by the batch driver"

# --- The SparkCluster driver (platform#1487, operator#773, #775) -------------------
# The operator creates this table when a SparkCluster reconciles, so its absence is
# `UNVERIFIED` above rather than a failure: run scripts/verify-spark-cluster.sh first.

deny "$SA_CLUSTER" spark-cluster-executor-pods "a default-ServiceAccount pod from the SparkCluster driver" <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: spark-guard-probe-cluster-default-sa
  namespace: ${NS}
spec:
  securityContext:
    runAsNonRoot: true
    runAsUser: 185
    fsGroup: 185
    seccompProfile: { type: RuntimeDefault }
  serviceAccountName: default
  restartPolicy: Never
  containers:
    - name: probe
      image: ${IMAGE}
      securityContext:
        allowPrivilegeEscalation: false
        capabilities: { drop: ["ALL"] }
EOF

deny_configmap "$SA_CLUSTER" spark-cluster-configmaps "a foreign ConfigMap created by the SparkCluster driver"

[ "$problems" -eq 0 ] && { echo "PASS (10 cases: 8 denied, 2 admitted)"; exit 0; }
echo "FAIL ($problems problem(s))"; exit 1
