#!/usr/bin/env bash
# The two leftovers no other gate row reads (stardelt/stardelt#2446).
#
#  1. A pod in phase Failed older than MAX_AGE_MINUTES (default 60) — the corpse an eviction
#     leaves. verify-restarts reads restart-prone Deployments only, so an Evicted StatefulSet pod
#     (the four CNPG instances on 2026-11-28) or a check's own leaked pod is invisible to it.
#     A Failed pod of a CronJob's Job is not counted once that CronJob's
#     `status.lastSuccessfulTime` is later than the pod's start: the Job history keeps the
#     corpse after the job recovered (stardelt/stardelt#2601); it is printed as a `·` line.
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
# A Failed pod of a CronJob's Job is superseded when that CronJob has succeeded since the pod
# started (stardelt/stardelt#2601): the Job history keeps the corpse, the gate does not count it.
if ! jobs="$(kubectl -n "$NS" get jobs -o json 2>&1)"; then
  echo "UNVERIFIED (cannot list Jobs in $NS: $jobs)"
  exit 3
fi
if ! cronjobs="$(kubectl -n "$NS" get cronjobs -o json 2>&1)"; then
  echo "UNVERIFIED (cannot list CronJobs in $NS: $cronjobs)"
  exit 3
fi

leftovers="$(printf '%s\n%s\n%s\n' "$pods" "$jobs" "$cronjobs" | jq -rs --argjson age "$((MAX_AGE_MINUTES * 60))" '
  (now - $age) as $cutoff
  | (.[1].items | map({key: .metadata.name,
                       value: ([.metadata.ownerReferences[]? | select(.kind == "CronJob") | .name][0])})
     | from_entries) as $cron_of
  | (.[2].items | map({key: .metadata.name, value: .status.lastSuccessfulTime}) | from_entries) as $last_ok
  | [.[0].items[] | select(.status.phase == "Failed")
     | (.metadata.creationTimestamp | fromdateiso8601) as $created
     | select($cutoff > $created)]
  | sort_by(.metadata.creationTimestamp)
  | .[]
  | ([.metadata.ownerReferences[]? | select(.kind == "Job") | .name][0]) as $job
  | (if $job then $cron_of[$job] else null end) as $cron
  | (if $cron then $last_ok[$cron] else null end) as $ok
  | (.status.startTime // .metadata.creationTimestamp) as $started
  | if $ok != null and ($ok | fromdateiso8601) > ($started | fromdateiso8601)
    then "· pod \(.metadata.name) Failed, superseded: CronJob \($cron) succeeded at \($ok)"
    else "✗ pod \(.metadata.name) Failed (\(.status.reason // "-")) since \(.metadata.creationTimestamp)"
    end')"
failed="$(printf '%s\n' "$leftovers" | grep '^✗' || true)"
superseded="$(printf '%s\n' "$leftovers" | grep '^·' || true)"
bad_clusters="$(printf '%s' "$clusters" | jq -r '
  .items[]
  | . as $c
  | ([.status.conditions[]? | select(.type == "Ready")][0].status // "-") as $ready
  | select(.status.phase != "Cluster in healthy state" or $ready != "True")
  | "✗ cluster \(.metadata.name): \(.status.phase // "no phase") (Ready=\($ready))"')"
total_clusters="$(printf '%s' "$clusters" | jq -r '.items | length')"

failed_count="$(printf '%s' "$failed" | grep -c '^✗' || true)"
bad_cluster_count="$(printf '%s' "$bad_clusters" | grep -c '^✗' || true)"

[ -n "$superseded" ] && printf '%s\n' "$superseded"
[ -n "$failed" ] && printf '%s\n' "$failed"
[ -n "$bad_clusters" ] && printf '%s\n' "$bad_clusters"

problems=$((failed_count + bad_cluster_count))
if [ "$problems" -gt 0 ]; then
  echo "FAIL ($failed_count pod(s) in phase Failed older than ${MAX_AGE_MINUTES}m; $bad_cluster_count of $total_clusters CNPG cluster(s) not healthy)"
  [ "$failed_count" -gt 0 ] && echo "     a leftover pod is removed by: make clean-failed-pods"
  exit 1
fi
echo "PASS (no pod older than ${MAX_AGE_MINUTES}m is in phase Failed; $total_clusters CNPG cluster(s) healthy)"
