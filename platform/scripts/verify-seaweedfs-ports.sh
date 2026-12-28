#!/usr/bin/env bash
# The object store's internal ports and S3 gateway are for admitted pods only
# (platform#1100, stardelt/stardelt#4148).
#
#   NS=stardelt bash scripts/verify-seaweedfs-ports.sh
#
# Creates four one-shot busybox probes and deletes them again: a plain pod (must
# reach neither the filer/master/volume ports nor the S3 gateway's 8333), a pod
# labelled as Nova (must reach the S3 gateway), a pod labelled as SeaweedFS (must
# reach the filer) and a pod labelled as the chart's bucket hook (platform#1244),
# which must reach the master and the filer on both their HTTP and their gRPC
# ports. Needs a CNI that enforces NetworkPolicy.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
IMAGE="busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
plain=seaweedfs-port-probe
caller=seaweedfs-port-probe-caller
peer=seaweedfs-port-probe-peer
hook=seaweedfs-port-probe-hook
problems=0
command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }
for policy in seaweedfs-internal seaweedfs-s3-ingress; do
  kubectl get networkpolicy "$policy" -n "$NS" >/dev/null 2>&1 || {
    echo "UNVERIFIED (NetworkPolicy $policy is not installed — run make step-storage)"; exit 3; }
done
cleanup() { kubectl -n "$NS" delete pod "$plain" "$caller" "$peer" "$hook" --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
# Each probe carries the restricted Pod Security floor (platform#1656) and the labels the
# NetworkPolicies select on; a complete Pod document replaces the one `kubectl run` generates.
kubectl -n "$NS" run "$plain" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$plain" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/part-of=stardelt)" >/dev/null
kubectl -n "$NS" run "$caller" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$caller" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/part-of=stardelt \
    --label app.kubernetes.io/name=nova)" >/dev/null
kubectl -n "$NS" run "$peer" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$peer" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/part-of=stardelt \
    --label app.kubernetes.io/name=seaweedfs --label app.kubernetes.io/component=filer)" >/dev/null
kubectl -n "$NS" run "$hook" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$hook" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/part-of=stardelt \
    --label job-name=seaweedfs-bucket-hook)" >/dev/null
kubectl -n "$NS" wait --for=condition=Ready pod/"$plain" pod/"$caller" pod/"$peer" pod/"$hook" --timeout=120s >/dev/null

must_fail() {  # pod, host, port, label
  if kubectl -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✗ $4: $2:$3 answered from a pod the policy does not admit"; problems=$((problems + 1))
  else
    echo "✓ $4: $2:$3 is closed"
  fi
}
must_pass() {  # pod, host, port, label
  if kubectl -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✓ $4: $2:$3 answers"
  else
    echo "✗ $4: $2:$3 does not answer — a legitimate client was cut off"; problems=$((problems + 1))
  fi
}

must_fail "$plain" seaweedfs-filer 8888 "filer"
must_fail "$plain" seaweedfs-master 9333 "master"
must_fail "$plain" seaweedfs-volume 8080 "volume"
must_fail "$plain" seaweedfs-s3 8333 "S3 gateway (unlabelled pod)"
must_pass "$caller" seaweedfs-s3 8333 "Nova-labelled pod -> S3 gateway"
must_pass "$peer" seaweedfs-filer 8888 "SeaweedFS pod -> filer"
must_pass "$hook" seaweedfs-master 9333 "the chart's bucket hook -> master"
must_pass "$hook" seaweedfs-master 19333 "the chart's bucket hook -> master gRPC"
must_pass "$hook" seaweedfs-filer 8888 "the chart's bucket hook -> filer"
must_pass "$hook" seaweedfs-filer 18888 "the chart's bucket hook -> filer gRPC"
# The FAIL branch exits first on purpose: a trailing unconditional `exit` makes
# ShellCheck (0.9 SC2317, 0.11 SC2329) call the trap-only `cleanup` unreachable.
[ "$problems" -eq 0 ] || { echo "FAIL ($problems problem(s))"; exit 1; }
echo "PASS (10 of 10)"
