#!/usr/bin/env bash
# The two leftovers no other gate row reads (stardelt/stardelt#2446).
#
#  1. A pod in phase Failed older than MAX_AGE_MINUTES (default 60) — the corpse an eviction
#     leaves. verify-restarts reads restart-prone Deployments only, so an Evicted StatefulSet pod
#     (the four CNPG instances on 2026-11-28) or a check's own leaked pod is invisible to it.
#  2. Every CloudNativePG Cluster healthy: `status.phase: Cluster in healthy state` and
#     Ready=True. On 2026-11-28 four clusters sat on `Cluster cannot proceed to reconciliation`
#     for 11 h and no gate row said so.
#
#   cd platform && bash scripts/verify-pod-leftovers.sh
#   cd platform && MAX_AGE_MINUTES=10 bash scripts/verify-pod-leftovers.sh
#
# Read-only: it creates, patches and deletes nothing. Exit 0 = PASS, 1 = FAIL,
# 3 = UNVERIFIED (could not see a subject).
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

NS="${NS:-${NAMESPACE:-stardelt}}"
MAX_AGE_MINUTES="${MAX_AGE_MINUTES:-60}"

command -v kubectl >/dev/null 2>&1 || { echo "UNVERIFIED (kubectl not found)"; exit 3; }
command -v jq >/dev/null 2>&1 || { echo "UNVERIFIED (jq not found)"; exit 3; }

if ! pods="$(kubectl -n "$NS" get pods -o json 2>&1)"; then
  echo "UNVERIFIED (cannot list pods in $NS: $pods)"
  exit 3
fi
if ! clusters="$(kubectl -n "$NS" get clusters.postgresql.cnpg.io -o json 2>&1)"; then
  echo "UNVERIFIED (cannot list CNPG clusters in $NS: $clusters)"
  exit 3
fi

failed="$(printf '%s' "$pods" | jq -r --argjson age "$((MAX_AGE_MINUTES * 60))" '
  (now - $age) as $cutoff
  | [.items[] | select(.status.phase == "Failed")
     | (.metadata.creationTimestamp | fromdateiso8601) as $created
     | select($cutoff > $created)]
  | sort_by(.metadata.creationTimestamp)
  | .[]
  | "✗ pod \(.metadata.name) Failed (\(.status.reason // "-")) since \(.metadata.creationTimestamp)"')"
bad_clusters="$(printf '%s' "$clusters" | jq -r '
  .items[]
  | . as $c
  | ([.status.conditions[]? | select(.type == "Ready")][0].status // "-") as $ready
  | select(.status.phase != "Cluster in healthy state" or $ready != "True")
  | "✗ cluster \(.metadata.name): \(.status.phase // "no phase") (Ready=\($ready))"')"
total_clusters="$(printf '%s' "$clusters" | jq -r '.items | length')"

failed_count="$(printf '%s' "$failed" | grep -c '^✗' || true)"
bad_cluster_count="$(printf '%s' "$bad_clusters" | grep -c '^✗' || true)"

[ -n "$failed" ] && printf '%s\n' "$failed"
[ -n "$bad_clusters" ] && printf '%s\n' "$bad_clusters"

problems=$((failed_count + bad_cluster_count))
if [ "$problems" -gt 0 ]; then
  echo "FAIL ($failed_count pod(s) in phase Failed older than ${MAX_AGE_MINUTES}m; $bad_cluster_count of $total_clusters CNPG cluster(s) not healthy)"
  [ "$failed_count" -gt 0 ] && echo "     a leftover pod is removed by: make clean-failed-pods"
  exit 1
fi
echo "PASS (no pod older than ${MAX_AGE_MINUTES}m is in phase Failed; $total_clusters CNPG cluster(s) healthy)"
