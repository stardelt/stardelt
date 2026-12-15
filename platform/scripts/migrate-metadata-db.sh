#!/usr/bin/env bash
# Move Superset and Airflow metadata databases from the Bitnami StatefulSets
# (`superset-postgresql` / `airflow-postgresql`) into the CloudNative-PG
# Clusters `superset-pg` / `airflow-pg` (stardelt/stardelt#3275 slice b).
#
# This is a one-time, manual cutover runbook. It is NEVER called by `make
# install`, `make upgrade`, `make step-*`, the umbrella chart or a CronJob.
# Run it after the slice (a) CNPG Clusters are Ready, with the Superset and
# Airflow app pods scaled to 0, and BEFORE rolling out the slice (c) values
# that point the apps at the new Clusters.
#
# Environment:
#   NAMESPACE  default stardelt
#   APP        superset | airflow | all (default all)
#   CONFIRM    must be yes, otherwise exit 2 with usage
#
# The dump archive lives only in the scratch pod's emptyDir and is deleted with
# the pod. Old StatefulSets, Services, PVCs and app Secrets are never touched.
# Exit status: 0 when every selected app moved and the table counts match.
set -euo pipefail

NAMESPACE="${NAMESPACE:-stardelt}"
APP="${APP:-all}"
CONFIRM="${CONFIRM:-}"
IMAGE="ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28"

ok()   { printf '✓ %s\n' "$*"; }
info() { printf '› %s\n' "$*"; }
err()  { printf '✗ %s\n' "$*" >&2; }

usage() {
  cat >&2 <<EOF
usage: NAMESPACE=${NAMESPACE} APP=superset|airflow|all CONFIRM=yes $0
  One-time manual cutover — never called by install.
  Scale the Superset and Airflow app pods to 0, then re-run with CONFIRM=yes.
EOF
}

case "$APP" in
  superset | airflow | all) ;;
  *)
    usage
    exit 2
    ;;
esac

if [ "$CONFIRM" != "yes" ]; then
  usage
  exit 2
fi

command -v kubectl >/dev/null 2>&1 || { err "kubectl not found"; exit 1; }
command -v jq >/dev/null 2>&1 || { err "jq is required"; exit 1; }

scratch_pod=""
temp_secret=""

delete_and_wait() {
  local kind="$1" name="$2"
  kubectl -n "$NAMESPACE" delete "$kind" "$name" --ignore-not-found --wait=false >/dev/null 2>&1 || return 1
  kubectl -n "$NAMESPACE" wait --for=delete "$kind/$name" --timeout=60s >/dev/null 2>&1 || return 1
}

cleanup() {
  local rc=0
  if [ -n "$scratch_pod" ]; then
    if delete_and_wait pod "$scratch_pod"; then
      scratch_pod=""
    else
      rc=1
    fi
  fi
  if [ -n "$temp_secret" ]; then
    if delete_and_wait secret "$temp_secret"; then
      temp_secret=""
    else
      rc=1
    fi
  fi
  return "$rc"
}

trap 'rc=$?; if ! cleanup; then err "cleanup left scratch objects behind — delete migrate-metadata-* manually"; rc=1; fi; exit "$rc"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

preflight() {
  local app="$1" old_pod="${1}-postgresql-0"
  info "[$app] preflight"

  if ! kubectl -n "$NAMESPACE" get cluster "${app}-pg" -o name >/dev/null 2>&1; then
    err "[$app] missing Cluster ${app}-pg in namespace $NAMESPACE"
    return 1
  fi
  if ! kubectl -n "$NAMESPACE" wait --for=condition=Ready "cluster/${app}-pg" --timeout=120s >/dev/null 2>&1; then
    err "[$app] Cluster ${app}-pg is not Ready"
    return 1
  fi
  if ! kubectl -n "$NAMESPACE" get pod "$old_pod" -o name >/dev/null 2>&1; then
    err "[$app] missing old pod ${old_pod} in namespace $NAMESPACE"
    return 1
  fi
  if ! kubectl -n "$NAMESPACE" get pvc "data-${app}-postgresql-0" -o name >/dev/null 2>&1; then
    err "[$app] missing old PVC data-${app}-postgresql-0 in namespace $NAMESPACE"
    return 1
  fi
  if ! kubectl -n "$NAMESPACE" get secret "${app}-pg-app" -o name >/dev/null 2>&1; then
    err "[$app] missing Secret ${app}-pg-app in namespace $NAMESPACE"
    return 1
  fi
  if kubectl -n "$NAMESPACE" get pod "migrate-metadata-${app}" -o name >/dev/null 2>&1; then
    err "[$app] leftover scratch pod migrate-metadata-${app} exists — delete it and re-run"
    return 1
  fi
  if kubectl -n "$NAMESPACE" get secret "migrate-metadata-${app}-creds" -o name >/dev/null 2>&1; then
    err "[$app] leftover temporary Secret migrate-metadata-${app}-creds exists — delete it and re-run"
    return 1
  fi

  # The apps and the 5-minute group-role CronJobs must be quiesced before the
  # snapshot: a write after pg_dump would stay only on the old StatefulSet and
  # be lost when the apps switch over.
  local cronjob_json
  if ! cronjob_json="$(kubectl -n "$NAMESPACE" get cronjob "${app}-group-roles" -o json)"; then
    err "[$app] could not read CronJob ${app}-group-roles in namespace $NAMESPACE"
    return 1
  fi
  if [ "$(printf '%s' "$cronjob_json" | jq -r '.spec.suspend // false')" != "true" ]; then
    err "[$app] CronJob ${app}-group-roles is not suspended — suspend the Superset/Airflow metadata writers first (see docs/metadata-db.md)"
    return 1
  fi

  local pods_json running
  if ! pods_json="$(kubectl -n "$NAMESPACE" get pods -o json)"; then
    err "[$app] could not list pods in namespace $NAMESPACE"
    return 1
  fi
  if [ "$app" = airflow ]; then
    if ! running="$(printf '%s' "$pods_json" | jq -r '[.items[] | select(((.status.phase // "") == "Running" or (.status.phase // "") == "Pending") and (((.metadata.labels.release // "") == "airflow") or ((.metadata.labels["app.kubernetes.io/name"] // "") == "airflow-group-roles"))) | .metadata.name] | join(", ")')"; then
      err "[$app] could not read the pod list"
      return 1
    fi
  else
    if ! running="$(printf '%s' "$pods_json" | jq -r '[.items[] | select(((.status.phase // "") == "Running" or (.status.phase // "") == "Pending") and (((.metadata.labels["app.kubernetes.io/name"] // "") == "superset") or ((.metadata.labels["app.kubernetes.io/name"] // "") == "superset-group-roles"))) | .metadata.name] | join(", ")')"; then
      err "[$app] could not read the pod list"
      return 1
    fi
  fi
  if [ -n "$running" ]; then
    err "[$app] app pods are still running ($running) — scale the Superset and Airflow app pods to 0, suspend the group-role CronJobs, then re-run with CONFIRM=yes"
    return 1
  fi
  ok "[$app] preflight"
}

count_tables() {
  local app="$1" which="$2" out
  local sql="select count(*) from information_schema.tables where table_schema not in ('pg_catalog','information_schema')"
  local cmd="PGPASSWORD=\"\$PGPASSWORD_${which}\" psql -h \"\$PGHOST_${which}\" -p \"\$PGPORT_${which}\" -U \"\$PGUSER_${which}\" -d \"\$PGDATABASE_${which}\" -tAc \"$sql\""
  if ! out="$(kubectl -n "$NAMESPACE" exec "$scratch_pod" -c migrate -- bash -ec "$cmd")"; then
    err "[$app] psql failed counting tables on the ${which} database"
    return 1
  fi
  out="$(printf '%s' "$out" | tr -d '[:space:]')"
  case "$out" in
    '' | *[!0-9]*)
      err "[$app] could not read the ${which} table count ('$out')"
      return 1
      ;;
  esac
  printf '%s\n' "$out"
}

run_app() {
  local app="$1"
  local old_service="${app}-postgresql"
  local old_pod="${app}-postgresql-0"
  local old_db old_user old_pw_secret old_pw_key
  case "$app" in
    superset)
      old_db=superset
      old_user=superset
      old_pw_secret=superset-env
      old_pw_key=DB_PASS
      ;;
    airflow)
      old_db=postgres
      old_user=postgres
      old_pw_secret=airflow-postgresql
      old_pw_key=postgres-password
      ;;
  esac

  local secret_json old_secret_json
  if ! secret_json="$(kubectl -n "$NAMESPACE" get secret "${app}-pg-app" -o json)"; then
    err "[$app] could not read Secret ${app}-pg-app"
    return 1
  fi
  if ! old_secret_json="$(kubectl -n "$NAMESPACE" get secret "$old_pw_secret" -o json)"; then
    err "[$app] missing old password Secret ${old_pw_secret}"
    return 1
  fi

  local host port user db config
  if ! config="$(printf '%s' "$secret_json" | jq -r '[.data.host, .data.port, .data.username, .data.dbname] | map((. // "") | @base64d) | @tsv')"; then
    err "[$app] could not parse Secret ${app}-pg-app"
    return 1
  fi
  IFS=$'\t' read -r host port user db <<<"$config"
  if [ -z "$host" ] || [ -z "$port" ] || [ -z "$user" ] || [ -z "$db" ]; then
    err "[$app] Secret ${app}-pg-app lacks host/port/username/dbname"
    return 1
  fi

  # Temporary Secret holding the two passwords for env refs; the values are
  # copied through stdin/base64 and never appear in an argv, spec or log.
  # Server-side apply: client-side would copy the Secret data into the
  # kubectl.kubernetes.io/last-applied-configuration annotation (#1655/#544).
  temp_secret="migrate-metadata-${app}-creds"
  if ! { printf '%s\n%s\n' "$old_secret_json" "$secret_json" \
    | jq -s --arg name "$temp_secret" --arg ns "$NAMESPACE" --arg old "$old_pw_key" \
      '{
        apiVersion: "v1", kind: "Secret", type: "Opaque",
        metadata: { name: $name, namespace: $ns, labels: { "app.kubernetes.io/part-of": "stardelt" } },
        data: { old: .[0].data[$old], new: .[1].data.password }
      }' \
    | kubectl -n "$NAMESPACE" apply --server-side --field-manager=stardelt-scripts -f - >/dev/null; }; then
    err "[$app] could not create temporary credentials Secret $temp_secret"
    return 1
  fi

  scratch_pod="migrate-metadata-${app}"
  local pod_spec
  if ! pod_spec="$(jq -n \
    --arg name "$scratch_pod" --arg ns "$NAMESPACE" --arg image "$IMAGE" \
    --arg creds "$temp_secret" \
    --arg old_host "$old_service" --arg old_port "5432" \
    --arg old_user "$old_user" --arg old_db "$old_db" \
    --arg new_host "$host" --arg new_port "$port" \
    --arg new_user "$user" --arg new_db "$db" \
    '{
      apiVersion: "v1", kind: "Pod",
      metadata: { name: $name, namespace: $ns, labels: { "app.kubernetes.io/part-of": "stardelt" } },
      spec: {
        restartPolicy: "Never",
        automountServiceAccountToken: false,
        securityContext: {
          runAsNonRoot: true, runAsUser: 999, runAsGroup: 999, fsGroup: 999,
          seccompProfile: { type: "RuntimeDefault" }
        },
        containers: [{
          name: "migrate",
          image: $image,
          command: ["sleep", "3600"],
          env: [
            { name: "PGPASSWORD_OLD", valueFrom: { secretKeyRef: { name: $creds, key: "old" } } },
            { name: "PGPASSWORD_NEW", valueFrom: { secretKeyRef: { name: $creds, key: "new" } } },
            { name: "PGHOST_OLD", value: $old_host },
            { name: "PGPORT_OLD", value: $old_port },
            { name: "PGUSER_OLD", value: $old_user },
            { name: "PGDATABASE_OLD", value: $old_db },
            { name: "PGHOST_NEW", value: $new_host },
            { name: "PGPORT_NEW", value: $new_port },
            { name: "PGUSER_NEW", value: $new_user },
            { name: "PGDATABASE_NEW", value: $new_db }
          ],
          securityContext: {
            allowPrivilegeEscalation: false, readOnlyRootFilesystem: true,
            capabilities: { drop: ["ALL"] }
          },
          resources: { requests: { cpu: "50m", memory: "64Mi" }, limits: { cpu: "500m", memory: "512Mi" } },
          volumeMounts: [{ name: "tmp", mountPath: "/tmp" }]
        }],
        volumes: [{ name: "tmp", emptyDir: {} }]
      }
    }')"; then
    err "[$app] could not build the scratch pod spec"
    return 1
  fi

  info "[$app] scratch pod $scratch_pod"
  if ! printf '%s' "$pod_spec" | kubectl -n "$NAMESPACE" apply -f - >/dev/null; then
    err "[$app] could not create scratch pod $scratch_pod"
    return 1
  fi
  if ! kubectl -n "$NAMESPACE" wait --for=condition=Ready "pod/${scratch_pod}" --timeout=120s >/dev/null 2>&1; then
    err "[$app] scratch pod $scratch_pod did not become Ready"
    return 1
  fi

  info "[$app] checking target ${app}-pg is empty"
  local new_before old_tables new_tables
  if ! new_before="$(count_tables "$app" NEW)"; then
    return 1
  fi
  if [ "$new_before" -ne 0 ]; then
    err "${app}: target ${app}-pg is not empty (${new_before} tables) — drop and recreate database ${db} on cluster ${app}-pg, then re-run"
    return 1
  fi
  if ! old_tables="$(count_tables "$app" OLD)"; then
    return 1
  fi
  if [ "$old_tables" -le 0 ]; then
    err "[$app] old database has no tables"
    return 1
  fi

  local dump_cmd restore_cmd
  dump_cmd="PGPASSWORD=\"\$PGPASSWORD_OLD\" pg_dump --format=custom --no-owner --no-privileges -h \"\$PGHOST_OLD\" -p \"\$PGPORT_OLD\" -U \"\$PGUSER_OLD\" -d \"\$PGDATABASE_OLD\" -f /tmp/${app}.dump"
  info "[$app] pg_dump ${old_pod} -> /tmp/${app}.dump"
  if ! kubectl -n "$NAMESPACE" exec "$scratch_pod" -c migrate -- bash -ec "$dump_cmd" >/dev/null; then
    err "[$app] pg_dump of the old database failed"
    return 1
  fi

  restore_cmd="PGPASSWORD=\"\$PGPASSWORD_NEW\" pg_restore --no-owner --no-privileges --exit-on-error --single-transaction -h \"\$PGHOST_NEW\" -p \"\$PGPORT_NEW\" -U \"\$PGUSER_NEW\" --dbname \"\$PGDATABASE_NEW\" /tmp/${app}.dump"
  info "[$app] pg_restore -> ${app}-pg-rw/${db}"
  if ! kubectl -n "$NAMESPACE" exec "$scratch_pod" -c migrate -- bash -ec "$restore_cmd" >/dev/null; then
    err "[$app] pg_restore into ${app}-pg failed"
    return 1
  fi

  if ! new_tables="$(count_tables "$app" NEW)"; then
    return 1
  fi
  if [ "$new_tables" -le 0 ] || [ "$new_tables" -ne "$old_tables" ]; then
    err "[$app] table count mismatch after restore: old=${old_tables}, new=${new_tables}"
    return 1
  fi

  if ! cleanup; then
    err "[$app] could not delete the scratch pod or the temporary credentials Secret"
    return 1
  fi
  ok "${app}: moved ${new_tables} tables (${old_pod} -> ${app}-pg-rw)"
  SUMMARY="${SUMMARY:+$SUMMARY, }${app}=${new_tables} tables"
  return 0
}

apps=(superset airflow)
[ "$APP" = all ] || apps=("$APP")

for app in "${apps[@]}"; do
  if ! preflight "$app"; then
    exit 1
  fi
done

SUMMARY=""
for app in "${apps[@]}"; do
  if ! run_app "$app"; then
    if ! cleanup; then
      err "cleanup left scratch objects behind — delete migrate-metadata-* manually"
    fi
    exit 1
  fi
done

echo "migrate-metadata-db: PASS (${SUMMARY})"
for app in "${apps[@]}"; do
  echo "old PVC data-${app}-postgresql-0 kept for 7 days; delete it in a later #3275 slice after a verified backup"
done
exit 0
