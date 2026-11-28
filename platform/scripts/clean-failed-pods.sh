#!/usr/bin/env bash
# Delete the pod objects an eviction or a crash leaves behind (stardelt/stardelt#2446).
#
# Kubernetes never removes an Evicted pod; a node-pressure storm therefore leaves one corpse per
# pod (measured 2026-11-28: 45 in the dev namespace, 24 Evicted, the oldest 13 h old). Nothing in
# platform/ deleted them, and a Failed pod beside a Running one has already misled a check (#978).
# This deletes every pod in phase Failed older than MIN_AGE_MINUTES (default 60; younger than
# that a controller may still be replacing it) and prints each name first.
#
#   cd platform && bash scripts/clean-failed-pods.sh --dry-run   # list, delete nothing
#   cd platform && bash scripts/clean-failed-pods.sh             # delete
#   cd platform && NAMESPACE=mycluster MIN_AGE_MINUTES=120 bash scripts/clean-failed-pods.sh
#
# Exit 0 = done (including nothing to do), 1 = a delete failed, 3 = could not see the pods.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

NS="${NS:-${NAMESPACE:-stardelt}}"
MIN_AGE_MINUTES="${MIN_AGE_MINUTES:-60}"
DRY_RUN=0
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=1 ;;
    *) echo "clean-failed-pods: unknown argument: $arg" >&2; exit 2 ;;
  esac
done

command -v kubectl >/dev/null 2>&1 || { echo "clean-failed-pods: UNVERIFIED (kubectl not found)"; exit 3; }
command -v jq >/dev/null 2>&1 || { echo "clean-failed-pods: UNVERIFIED (jq not found)"; exit 3; }

if ! pods="$(kubectl -n "$NS" get pods -o json 2>&1)"; then
  echo "clean-failed-pods: UNVERIFIED (cannot list pods in $NS: $pods)"
  exit 3
fi

if ! rows="$(printf '%s' "$pods" | jq -r --argjson age "$((MIN_AGE_MINUTES * 60))" '
  (now - $age) as $cutoff
  | .items[]
  | select(.status.phase == "Failed")
  | (.metadata.creationTimestamp | fromdateiso8601) as $created
  | select($cutoff > $created)
  | "\(.metadata.name)\t\(.status.reason // (try .status.containerStatuses[0].state.terminated.reason catch "-"))\t\((((now - (.metadata.creationTimestamp | fromdateiso8601)) / 3600) * 10 | floor) / 10)h"
')"; then
  echo "clean-failed-pods: UNVERIFIED (cannot read the pod list)"
  exit 3
fi

count="$(printf '%s' "$rows" | grep -c . || true)"
if [ "$count" -eq 0 ]; then
  echo "clean-failed-pods: nothing to delete (no Failed pod older than ${MIN_AGE_MINUTES}m in $NS)"
  exit 0
fi

printf '%s\n' "$rows" | while IFS=$'\t' read -r name reason age; do
  printf '  %-58s %-12s %s\n' "$name" "$reason" "$age"
done

if [ "$DRY_RUN" = "1" ]; then
  echo "clean-failed-pods: would delete $count pod(s) older than ${MIN_AGE_MINUTES}m in $NS"
  exit 0
fi

mapfile -t names < <(printf '%s\n' "$rows" | cut -f1)
# --wait=false: a corpse's deletion is not worth blocking on (the runtime may have lost it).
if ! kubectl -n "$NS" delete pod --wait=false --ignore-not-found "${names[@]}" >/dev/null; then
  echo "clean-failed-pods: FAIL (kubectl delete failed; rerun with --dry-run for the list)"
  exit 1
fi
echo "clean-failed-pods: deleted $count pod(s) older than ${MIN_AGE_MINUTES}m in $NS"
