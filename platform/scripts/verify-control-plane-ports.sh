#!/usr/bin/env bash
# The control plane's ports answer only admitted callers (stardelt/stardelt#4207,
# slice 6 of #3098).
#
#   NS=stardelt bash scripts/verify-control-plane-ports.sh
#
# For every installed control-plane Service, creates one-shot busybox probes and
# deletes them again: an unlabelled pod (must reach neither the metrics ports nor
# barman-cloud's gRPC port), a pod labelled as Prometheus (must reach the
# metrics ports), and a pod labelled as a CNPG instance pod (must reach
# barman-cloud:9090). The webhook Services (cnpg, external-secrets, Spark
# Operator) must answer an unlabelled pod on their webhook port — that port-only
# rule is deliberate. Absent Services and absent target pods are skipped; with
# none installed, or with a required NetworkPolicy missing, the check reports
# UNVERIFIED. Needs a CNI that enforces NetworkPolicy.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
IMAGE="busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
plain=control-plane-port-probe
prometheus_probe=control-plane-port-probe-prometheus
cnpg_caller_probe=control-plane-port-probe-cnpg
problems=0
checks=0
command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }

services=(cnpg-webhook-service external-secrets-webhook spark-operator-webhook-svc spark-operator-metrics stardelt-operator-metrics reloader-reloader barman-cloud)
declare -A service_policy=(
  [cnpg-webhook-service]=cnpg-operator-ingress
  [external-secrets-webhook]=external-secrets-ingress
  [spark-operator-webhook-svc]=spark-operator-ingress
  [spark-operator-metrics]=spark-operator-ingress
  [stardelt-operator-metrics]=stardelt-operator-ingress
  [reloader-reloader]=reloader-ingress
  [barman-cloud]=barman-cloud-ingress
)
declare -A present=()
for svc in "${services[@]}"; do
  if kubectl -n "$NS" get service "$svc" >/dev/null 2>&1; then
    present[$svc]=1
  fi
done
cnpg_ip="$(kubectl -n "$NS" get pods -l app.kubernetes.io/name=cloudnative-pg \
  -o jsonpath='{.items[0].status.podIP}' 2>/dev/null || true)"
# Strimzi has no Service, so its pods are the only presence signal.
strimzi_pods="$(kubectl -n "$NS" get pods -l name=strimzi-cluster-operator \
  -o name 2>/dev/null || true)"
if [ "${#present[@]}" -eq 0 ] && [ -z "$cnpg_ip" ] && [ -z "$strimzi_pods" ]; then
  echo "UNVERIFIED (no control-plane Service from ${services[*]} is installed)"
  exit 3
fi

declare -A checked_policy=()
missing=()
require_policy() {  # policy name
  local policy="$1"
  if [ -n "${checked_policy[$policy]:-}" ]; then return; fi
  checked_policy[$policy]=1
  if ! kubectl -n "$NS" get networkpolicy "$policy" >/dev/null 2>&1; then
    missing+=("$policy")
  fi
}
for svc in "${services[@]}"; do
  if [ -n "${present[$svc]:-}" ]; then
    require_policy "${service_policy[$svc]}"
  fi
done
if [ -n "$cnpg_ip" ]; then require_policy cnpg-operator-ingress; fi
if [ -n "$strimzi_pods" ]; then require_policy strimzi-operator-ingress; fi
if [ "${#missing[@]}" -gt 0 ]; then
  echo "UNVERIFIED (NetworkPolicy missing: ${missing[*]})"
  exit 3
fi

created=()
create_probe() {  # name label
  local name="$1" label="$2"
  kubectl -n "$NS" run "$name" --image="$IMAGE" --restart=Never \
    --overrides="$(python3 scripts/probe-pod-spec.py --name "$name" --image "$IMAGE" \
      --command 'sleep 300' --label "$label")" >/dev/null
  created+=("$name")
}
cleanup() { kubectl -n "$NS" delete pod "${created[@]}" --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
# Each probe carries the restricted Pod Security floor (platform#1656); the
# admitted probes carry the labels the policies select on.
create_probe "$plain" app.kubernetes.io/part-of=stardelt
create_probe "$prometheus_probe" app.kubernetes.io/name=prometheus
create_probe "$cnpg_caller_probe" app.kubernetes.io/managed-by=cloudnative-pg
wait_pods=()
for pod in "${created[@]}"; do wait_pods+=("pod/$pod"); done
kubectl -n "$NS" wait --for=condition=Ready "${wait_pods[@]}" --timeout=120s >/dev/null

must_fail() {  # pod, host, port, label
  checks=$((checks + 1))
  if kubectl -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✗ $4: $2:$3 answered from an unlabelled pod"; problems=$((problems + 1))
  else
    echo "✓ $4: $2:$3 is closed"
  fi
}
must_pass() {  # pod, host, port, label
  checks=$((checks + 1))
  if kubectl -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✓ $4: $2:$3 answers"
  else
    echo "✗ $4: $2:$3 does not answer — an admitted caller was cut off"; problems=$((problems + 1))
  fi
}

# Metrics ports: closed to an unlabelled pod, open to a Prometheus-labelled pod.
if [ -n "$cnpg_ip" ]; then
  must_fail "$plain" "$cnpg_ip" 8080 "unlabelled pod -> cnpg-cloudnative-pg:8080"
  must_pass "$prometheus_probe" "$cnpg_ip" 8080 "Prometheus-labelled pod -> cnpg-cloudnative-pg:8080"
fi
if [ -n "${present[stardelt-operator-metrics]:-}" ]; then
  must_fail "$plain" stardelt-operator-metrics 8082 "unlabelled pod -> stardelt-operator-metrics:8082"
  must_pass "$prometheus_probe" stardelt-operator-metrics 8082 "Prometheus-labelled pod -> stardelt-operator-metrics:8082"
fi
if [ -n "${present[reloader-reloader]:-}" ]; then
  must_fail "$plain" reloader-reloader 9090 "unlabelled pod -> reloader-reloader:9090"
  must_pass "$prometheus_probe" reloader-reloader 9090 "Prometheus-labelled pod -> reloader-reloader:9090"
fi
if [ -n "${present[spark-operator-metrics]:-}" ]; then
  must_fail "$plain" spark-operator-metrics 8080 "unlabelled pod -> spark-operator-metrics:8080"
  must_pass "$prometheus_probe" spark-operator-metrics 8080 "Prometheus-labelled pod -> spark-operator-metrics:8080"
fi
# barman-cloud's gRPC server: only CNPG instance pods reach it.
if [ -n "${present[barman-cloud]:-}" ]; then
  must_fail "$plain" barman-cloud 9090 "unlabelled pod -> barman-cloud:9090"
  must_pass "$cnpg_caller_probe" barman-cloud 9090 "app.kubernetes.io/managed-by=cloudnative-pg pod -> barman-cloud:9090"
fi
# Webhooks: the port-only rule is deliberate, so an unlabelled pod must reach them.
if [ -n "${present[cnpg-webhook-service]:-}" ]; then
  must_pass "$plain" cnpg-webhook-service 443 "unlabelled pod -> cnpg-webhook-service:443"
fi
if [ -n "${present[external-secrets-webhook]:-}" ]; then
  must_pass "$plain" external-secrets-webhook 443 "unlabelled pod -> external-secrets-webhook:443"
fi
if [ -n "${present[spark-operator-webhook-svc]:-}" ]; then
  must_pass "$plain" spark-operator-webhook-svc 9443 "unlabelled pod -> spark-operator-webhook-svc:9443"
fi
# A cluster with only Strimzi (no Service, no CNPG pod) reaches here with no probe.
if [ "$checks" -eq 0 ]; then
  echo "UNVERIFIED (no control-plane port check ran)"
  exit 3
fi
# The FAIL branch exits first on purpose: a trailing unconditional `exit` makes
# ShellCheck (0.9 SC2317, 0.11 SC2329) call the trap-only `cleanup` unreachable.
[ "$problems" -eq 0 ] || { echo "FAIL ($problems problem(s))"; exit 1; }
echo "PASS ($checks of $checks)"
