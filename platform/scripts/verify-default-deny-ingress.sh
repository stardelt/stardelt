#!/usr/bin/env bash
# The namespace-wide default-deny ingress policy blocks unadmitted callers and
# the named allow policies still admit every allowed path
# (stardelt/stardelt#4208, slice 7 of #3098).
#
#   NS=stardelt CTX=stardelt-dev bash scripts/verify-default-deny-ingress.sh
#
# Requires the live NetworkPolicy `default-deny-ingress`; without it the check
# reports UNVERIFIED. Creates one-shot busybox probes and deletes them again:
# an unlabelled pod (must reach none of the present allow-policy targets, must
# still reach the deliberately port-only ports), a pod labelled as Prometheus
# (must reach nova:8081, keycloak:9000, hub:8081 and openfga:2112), a pod
# labelled as Nova (must reach hub:8081, trino:8080, superset:8088 and
# lakekeeper:8181), and a pod labelled as a JupyterHub single-user notebook
# (app=jupyterhub, release=jupyterhub, component=singleuser-server, as the
# `singleuser` policy selects all three; must reach nova:8080 and trino:8443).
# Absent Services are skipped. When the
# ingress-nginx namespace has a running pod, the four allow policies that name
# its namespace must still do. Needs a CNI that enforces NetworkPolicy.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
CTX="${CTX:-${CONTEXT:-}}"
IMAGE="busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
plain=default-deny-probe
prometheus_probe=default-deny-probe-prometheus
nova_probe=default-deny-probe-nova
singleuser_probe=default-deny-probe-singleuser
problems=0
checks=0
command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }
kube() {
  if [ -n "$CTX" ]; then
    kubectl --context "$CTX" "$@"
  else
    kubectl "$@"
  fi
}

if ! kube -n "$NS" get networkpolicy default-deny-ingress -o json >/dev/null 2>&1; then
  echo "UNVERIFIED (default-deny-ingress not installed)"
  exit 3
fi

services=(nova hub trino trino-worker superset keycloak lakekeeper lakekeeper-opa openfga openbao seaweedfs-s3 airflow-api-server airflow-triggerer stardelt-operator-metrics reloader-reloader spark-operator-metrics barman-cloud proxy-public kafka-kafka-bootstrap cnpg-webhook-service external-secrets-webhook spark-operator-webhook-svc)
declare -A present=()
for svc in "${services[@]}"; do
  if kube -n "$NS" get service "$svc" >/dev/null 2>&1; then
    present[$svc]=1
  fi
done
if [ "${#present[@]}" -eq 0 ]; then
  echo "UNVERIFIED (no target Service from ${services[*]} is installed)"
  exit 3
fi

created=()
create_probe() {  # name label...
  local name="$1" label
  shift
  local labels=()
  for label in "$@"; do labels+=(--label "$label"); done
  kube -n "$NS" run "$name" --image="$IMAGE" --restart=Never \
    --overrides="$(python3 scripts/probe-pod-spec.py --name "$name" --image "$IMAGE" \
      --command 'sleep 300' "${labels[@]}")" >/dev/null
  created+=("$name")
}
cleanup() { kube -n "$NS" delete pod "${created[@]}" --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
# Each probe carries the restricted Pod Security floor (platform#1656); the
# admitted probes carry the labels the policies select on.
create_probe "$plain" app.kubernetes.io/part-of=stardelt
create_probe "$prometheus_probe" app.kubernetes.io/name=prometheus
create_probe "$nova_probe" app.kubernetes.io/name=nova
create_probe "$singleuser_probe" app=jupyterhub release=jupyterhub component=singleuser-server
wait_pods=()
for pod in "${created[@]}"; do wait_pods+=("pod/$pod"); done
kube -n "$NS" wait --for=condition=Ready "${wait_pods[@]}" --timeout=120s >/dev/null

must_fail() {  # pod, host, port, label
  checks=$((checks + 1))
  if kube -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✗ $4: $2:$3 answered from an unlabelled pod"; problems=$((problems + 1))
  else
    echo "✓ $4: $2:$3 is closed"
  fi
}
must_pass() {  # pod, host, port, label
  checks=$((checks + 1))
  if kube -n "$NS" exec "$1" -- timeout 3 nc -z -w 2 "$2" "$3" >/dev/null 2>&1; then
    echo "✓ $4: $2:$3 answers"
  else
    echo "✗ $4: $2:$3 does not answer — an admitted caller was cut off"; problems=$((problems + 1))
  fi
}

# An unlabelled pod reaches none of the present target Services that have an
# admitting allow policy.
denied_targets=(
  nova:8080
  nova:8081
  hub:8081
  trino:8080
  trino:8443
  trino-worker:8080
  superset:8088
  keycloak:9000
  lakekeeper:8181
  lakekeeper:9000
  lakekeeper-opa:8282
  openfga:8080
  openfga:8081
  openbao:8200
  seaweedfs-s3:8333
  airflow-api-server:8080
  airflow-triggerer:8794
  stardelt-operator-metrics:8082
  reloader-reloader:9090
  spark-operator-metrics:8080
  barman-cloud:9090
)
for target in "${denied_targets[@]}"; do
  service="${target%%:*}"
  port="${target##*:}"
  [ -n "${present[$service]:-}" ] || continue
  must_fail "$plain" "$service" "$port" "unlabelled pod -> $service:$port"
done

# The deliberately port-only ports still admit every source.
port_only_targets=(
  keycloak:8080
  proxy-public:80
  kafka-kafka-bootstrap:9092
  cnpg-webhook-service:443
  external-secrets-webhook:443
  spark-operator-webhook-svc:9443
)
for target in "${port_only_targets[@]}"; do
  service="${target%%:*}"
  port="${target##*:}"
  [ -n "${present[$service]:-}" ] || continue
  must_pass "$plain" "$service" "$port" "unlabelled pod -> $service:$port (port-only)"
done

# The allowed paths stay admitted through their existing policies.
must_pass_if_present() {  # pod, target, label
  local pod="$1" target="$2" label="$3"
  local service="${target%%:*}" port="${target##*:}"
  [ -n "${present[$service]:-}" ] || return 0
  must_pass "$pod" "$service" "$port" "$label"
}

for target in nova:8081 keycloak:9000 hub:8081 openfga:2112; do
  must_pass_if_present "$prometheus_probe" "$target" \
    "app.kubernetes.io/name=prometheus pod -> $target"
done
for target in hub:8081 trino:8080 superset:8088 lakekeeper:8181; do
  must_pass_if_present "$nova_probe" "$target" \
    "app.kubernetes.io/name=nova pod -> $target"
done
for target in nova:8080 trino:8443; do
  must_pass_if_present "$singleuser_probe" "$target" \
    "singleuser-server pod -> $target"
done

# When the ingress controller runs in its own namespace, the four allow
# policies that name it must still do, or the default deny would cut public
# routes off. `proxy` and `keycloak-ingress` admit it only through their
# port-only rule and `lakekeeper-ingress` is internal.
nginx_pods="$(kube -n ingress-nginx get pods --field-selector=status.phase=Running -o name 2>/dev/null || true)"
if [ -n "$nginx_pods" ]; then
  for policy in nova-ingress trino-coordinator-ingress superset-ingress airflow-api-server-ingress; do
    checks=$((checks + 1))
    json="$(kube -n "$NS" get networkpolicy "$policy" -o json 2>/dev/null || true)"
    if printf '%s\n' "$json" | grep -Eq 'kubernetes\.io/metadata\.name"?[[:space:]]*:[[:space:]]*"?ingress-nginx'; then
      echo "✓ $policy admits the ingress-nginx namespace"
    else
      echo "✗ $policy lost the ingress-nginx namespace peer (kubernetes.io/metadata.name: ingress-nginx)"
      problems=$((problems + 1))
    fi
  done
fi

if [ "$checks" -eq 0 ]; then
  echo "UNVERIFIED (no default-deny port check ran)"
  exit 3
fi
# The FAIL branch exits first on purpose: a trailing unconditional `exit` makes
# ShellCheck (0.9 SC2317, 0.11 SC2329) call the trap-only `cleanup` unreachable.
[ "$problems" -eq 0 ] || { echo "FAIL ($problems problem(s))"; exit 1; }
echo "PASS ($checks of $checks)"
