#!/usr/bin/env bash
# Airflow's and OpenBao's ports are for admitted callers only
# (stardelt/stardelt#4146, slice 3 of #3098).
#
#   NS=stardelt bash scripts/verify-airflow-openbao-ports.sh
#
# Creates six one-shot busybox probes and deletes them again: an unlabelled pod
# (must reach none of airflow-api-server:8080, airflow-statsd:9102,
# airflow-triggerer:8794, openbao:8200, openbao:8201), a pod labelled as Nova
# and one as External Secrets (must reach the admitted ports), a pod labelled as
# the Airflow api-server (must reach its own service and the triggerer), a pod
# labelled as Prometheus (must reach the statsd exporter and OpenBao), and a pod
# labelled as OpenBao's server (must reach the cluster port). Needs a CNI that
# enforces NetworkPolicy.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
IMAGE="busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
plain=airflow-openbao-port-probe
nova_probe=airflow-openbao-port-probe-nova
airflow_probe=airflow-openbao-port-probe-airflow
prometheus_probe=airflow-openbao-port-probe-prometheus
external_probe=airflow-openbao-port-probe-external-secrets
openbao_probe=airflow-openbao-port-probe-openbao
problems=0
command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }
for policy in airflow-api-server-ingress airflow-statsd-ingress airflow-triggerer-ingress openbao-ingress; do
  kubectl get networkpolicy "$policy" -n "$NS" >/dev/null 2>&1 || {
    echo "UNVERIFIED (NetworkPolicy $policy is not installed — run make step-airflow and make openbao)"; exit 3; }
done
for service in airflow-api-server airflow-statsd airflow-triggerer openbao; do
  kubectl get service "$service" -n "$NS" >/dev/null 2>&1 || {
    echo "UNVERIFIED (Service $service is not installed — run make step-airflow and make openbao)"; exit 3; }
done
cleanup() { kubectl -n "$NS" delete pod "$plain" "$nova_probe" "$airflow_probe" "$prometheus_probe" "$external_probe" "$openbao_probe" --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
# Each probe carries the restricted Pod Security floor (platform#1656); the
# admitted probes carry the labels the policies select on.
kubectl -n "$NS" run "$plain" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$plain" --image "$IMAGE" \
    --command 'sleep 300')" >/dev/null
kubectl -n "$NS" run "$nova_probe" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$nova_probe" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/name=nova)" >/dev/null
kubectl -n "$NS" run "$airflow_probe" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$airflow_probe" --image "$IMAGE" \
    --command 'sleep 300' --label tier=airflow --label component=api-server)" >/dev/null
kubectl -n "$NS" run "$prometheus_probe" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$prometheus_probe" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/name=prometheus)" >/dev/null
kubectl -n "$NS" run "$external_probe" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$external_probe" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/name=external-secrets)" >/dev/null
kubectl -n "$NS" run "$openbao_probe" --image="$IMAGE" --restart=Never \
  --overrides="$(python3 scripts/probe-pod-spec.py --name "$openbao_probe" --image "$IMAGE" \
    --command 'sleep 300' --label app.kubernetes.io/name=openbao --label component=server)" >/dev/null
kubectl -n "$NS" wait --for=condition=Ready pod/"$plain" pod/"$nova_probe" pod/"$airflow_probe" pod/"$prometheus_probe" pod/"$external_probe" pod/"$openbao_probe" --timeout=120s >/dev/null

must_fail() {  # pod, host, port, label
  if kubectl -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✗ $4: $2:$3 answered from an unlabelled pod"; problems=$((problems + 1))
  else
    echo "✓ $4: $2:$3 is closed"
  fi
}
must_pass() {  # pod, host, port, label
  if kubectl -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✓ $4: $2:$3 answers"
  else
    echo "✗ $4: $2:$3 does not answer — an admitted caller was cut off"; problems=$((problems + 1))
  fi
}

must_fail "$plain" airflow-api-server 8080 "unlabelled pod -> Airflow API server"
must_fail "$plain" airflow-statsd 9102 "unlabelled pod -> Airflow statsd exporter"
must_fail "$plain" airflow-triggerer 8794 "unlabelled pod -> Airflow triggerer"
must_fail "$plain" openbao 8200 "unlabelled pod -> OpenBao API"
must_fail "$plain" openbao 8201 "unlabelled pod -> OpenBao cluster port"
must_pass "$nova_probe" airflow-api-server 8080 "Nova-labelled pod -> Airflow API server"
must_pass "$nova_probe" openbao 8200 "Nova-labelled pod -> OpenBao API"
must_pass "$airflow_probe" airflow-api-server 8080 "Airflow api-server pod -> Airflow API server"
must_pass "$airflow_probe" airflow-triggerer 8794 "Airflow api-server pod -> Airflow triggerer"
must_pass "$prometheus_probe" airflow-statsd 9102 "Prometheus-labelled pod -> Airflow statsd exporter"
must_pass "$prometheus_probe" openbao 8200 "Prometheus-labelled pod -> OpenBao API"
must_pass "$external_probe" openbao 8200 "External Secrets-labelled pod -> OpenBao API"
must_pass "$openbao_probe" openbao 8201 "OpenBao server pod -> OpenBao cluster port"
# The FAIL branch exits first on purpose: a trailing unconditional `exit` makes
# ShellCheck (0.9 SC2317, 0.11 SC2329) call the trap-only `cleanup` unreachable.
[ "$problems" -eq 0 ] || { echo "FAIL ($problems problem(s))"; exit 1; }
echo "PASS (13 of 13)"
