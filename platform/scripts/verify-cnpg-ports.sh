#!/usr/bin/env bash
# The CloudNative-PG Postgres clusters' ports are for admitted callers only
# (stardelt/stardelt#4147, slice 4 of #3098).
#
#   NS=stardelt bash scripts/verify-cnpg-ports.sh
#
# For every CNPG Cluster of the six that is installed in the namespace, creates
# one-shot busybox probes and deletes them again: an unlabelled pod (must reach
# neither <cluster>-rw:5432 nor the instance manager's 9187), a pod labelled as
# Prometheus (must reach 9187), and a pod labelled as the cluster's owning
# service (must reach <cluster>-rw:5432). Clusters that are not installed are
# skipped; with none installed the check reports UNVERIFIED. Needs a CNI that
# enforces NetworkPolicy.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
IMAGE="busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
plain=cnpg-port-probe
prometheus_probe=cnpg-port-probe-prometheus
problems=0
checks=0
command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }

clusters=(lakekeeper-pg openfga-pg keycloak-pg nova-pg superset-pg airflow-pg)
declare -A caller_label=(
  [lakekeeper-pg]="app.kubernetes.io/name=lakekeeper"
  [openfga-pg]="app.kubernetes.io/name=openfga"
  [keycloak-pg]="app.kubernetes.io/name=keycloak"
  [nova-pg]="app.kubernetes.io/name=nova"
  [superset-pg]="app.kubernetes.io/name=superset"
  [airflow-pg]="tier=airflow"
)
present=()
for cluster in "${clusters[@]}"; do
  kubectl -n "$NS" get cluster.postgresql.cnpg.io "$cluster" >/dev/null 2>&1 || continue
  if ! kubectl -n "$NS" get networkpolicy "${cluster}-ingress" >/dev/null 2>&1; then
    echo "✗ NetworkPolicy ${cluster}-ingress is missing for Cluster $cluster"
    problems=$((problems + 1))
    continue
  fi
  if ! kubectl -n "$NS" get service "${cluster}-rw" >/dev/null 2>&1; then
    echo "✗ Service ${cluster}-rw is missing for Cluster $cluster"
    problems=$((problems + 1))
    continue
  fi
  present+=("$cluster")
done
if [ "${#present[@]}" -eq 0 ]; then
  if [ "$problems" -gt 0 ]; then echo "FAIL ($problems problem(s))"; exit 1; fi
  echo "UNVERIFIED (no CNPG Cluster from ${clusters[*]} is installed — run make step-cnpg-cluster)"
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
for cluster in "${present[@]}"; do
  create_probe "cnpg-port-probe-${cluster%-pg}" "${caller_label[$cluster]}"
done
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

for cluster in "${present[@]}"; do
  service="${cluster}-rw"
  metrics_ip="$(kubectl -n "$NS" get pods -l "cnpg.io/cluster=$cluster" \
    -o jsonpath='{.items[0].status.podIP}' 2>/dev/null || true)"
  must_fail "$plain" "$service" 5432 "unlabelled pod -> $service"
  must_pass "cnpg-port-probe-${cluster%-pg}" "$service" 5432 "${caller_label[$cluster]} pod -> $service"
  if [ -n "$metrics_ip" ]; then
    must_fail "$plain" "$metrics_ip" 9187 "unlabelled pod -> $cluster metrics"
    must_pass "$prometheus_probe" "$metrics_ip" 9187 "Prometheus-labelled pod -> $cluster metrics"
  else
    echo "✗ $cluster: no pod IP for the metrics exporter (9187)"; problems=$((problems + 1)); checks=$((checks + 2))
  fi
done
# The FAIL branch exits first on purpose: a trailing unconditional `exit` makes
# ShellCheck (0.9 SC2317, 0.11 SC2329) call the trap-only `cleanup` unreachable.
[ "$problems" -eq 0 ] || { echo "FAIL ($problems problem(s))"; exit 1; }
echo "PASS ($checks of $checks)"
