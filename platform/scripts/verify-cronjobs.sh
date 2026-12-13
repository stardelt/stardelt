#!/usr/bin/env bash
# Prove every CronJob's newest Job is healthy: for each CronJob the newest Job it owns,
# found by ownerReference, either succeeded, is running, is waiting, or the CronJob is
# suspended. The janitor and ddns failed every scheduled run for most of an hour and
# nothing said so (platform#1584, platform#1580); their Jobs and the CronJob's status
# carried the failure, no existing verifier read them.
#
#   NS=stardelt bash scripts/verify-cronjobs.sh
#   NS=stardelt bash scripts/verify-cronjobs.sh --max-age
#
# Read-only: it creates, patches and deletes nothing. Exit 0 = PASS, 1 = FAIL,
# 3 = UNVERIFIED (could not see the subject).
#
# The newest Job is the signal, not the CronJob's `lastScheduleTime` (that advances on
# a failing run) and not `lastSuccessfulTime` (`successfulJobsHistoryLimit: 1` prunes
# the old success). `--max-age` (`make verify-cron-schedule`) also ages that Job against
# the CronJob's own `spec.schedule` plus a 900-second grace, so a scheduler that stops
# creating Jobs after a success is a failure too (platform#216).
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

NS="${NS:-${NAMESPACE:-stardelt}}"
# The janitor's CronJob lives in the compute namespace since #1112 slice 7 (the platform
# copy is a pre-slice-7 leftover the upgrade deletes), so its schedule health is judged
# there too; a cluster without the Compute tier contributes no CronJobs.
COMPUTE="${NS}-compute"
MAX_AGE="${MAX_AGE:-}"
for arg in "$@"; do
  case "$arg" in
    --max-age) MAX_AGE=1 ;;
    *) echo "verify-cronjobs: unknown argument: $arg" >&2; exit 2 ;;
  esac
done
export MAX_AGE

command -v kubectl >/dev/null 2>&1 || { echo "verify-cronjobs: UNVERIFIED (kubectl not found)"; exit 3; }
command -v python3 >/dev/null 2>&1 || { echo "UNVERIFIED (python3 not found)"; exit 3; }

if ! kubectl get namespace "$NS" >/dev/null 2>&1; then
  echo "UNVERIFIED (namespace $NS does not exist)"
  exit 3
fi

# Never report PASS from a run that could not see both lists.
if ! cronjobs="$(kubectl -n "$NS" get cronjobs -o json 2>&1)"; then
  echo "UNVERIFIED (cannot list cronjobs in $NS: $cronjobs)"
  exit 3
fi
if ! jobs_json="$(kubectl -n "$NS" get jobs -o json 2>&1)"; then
  echo "UNVERIFIED (cannot list jobs in $NS: $jobs_json)"
  exit 3
fi
# A cluster without the Compute tier (#1112 slice 7) has no `<ns>-compute` namespace; there
# the platform lists are the whole subject. A namespace that exists but cannot be listed is
# still UNVERIFIED, never "nothing there".
compute_cronjobs='{"items":[]}'
compute_jobs='{"items":[]}'
# Only a NotFound answer means "the Compute tier is not installed". Every other failure
# (forbidden, timeout, connection refused) is UNVERIFIED: collapsing it into the empty
# default would report PASS having never read the janitor's Jobs, which is the health signal
# this check exists for (the same rule as `verify-spark-namespace.sh`'s discovery call).
if ! probe="$(kubectl get namespace "$COMPUTE" -o name 2>&1)"; then
  if ! printf '%s' "$probe" | grep -q 'NotFound'; then
    echo "UNVERIFIED (cannot read namespace $COMPUTE: $probe)"
    exit 3
  fi
else
  if ! compute_cronjobs="$(kubectl -n "$COMPUTE" get cronjobs -o json 2>&1)"; then
    echo "UNVERIFIED (cannot list cronjobs in $COMPUTE: $compute_cronjobs)"
    exit 3
  fi
  if ! compute_jobs="$(kubectl -n "$COMPUTE" get jobs -o json 2>&1)"; then
    echo "UNVERIFIED (cannot list jobs in $COMPUTE: $compute_jobs)"
    exit 3
  fi
fi

if ! report="$({ printf '%s\0%s\0%s\0%s' "$cronjobs" "$jobs_json" "$compute_cronjobs" "$compute_jobs"; } | python3 -c '
import json, os, sys, datetime

raw = sys.stdin.buffer.read()
cronjobs_raw, _, rest = raw.partition(b"\0")
jobs_raw, _, rest = rest.partition(b"\0")
compute_cronjobs_raw, _, compute_jobs_raw = rest.partition(b"\0")
ns = sys.argv[1] if len(sys.argv) > 1 else "stardelt"
MAX_AGE = bool(os.environ.get("MAX_AGE"))

GRACE_SECONDS = 900


def expected_gap_seconds(schedule):
    """Seconds between two firings for the schedule shapes this platform ships.

    */N * * * *  -> N*60     (the maint-* crons, ddns, the janitor)
    <m> * * * *  -> 3600     (hourly)
    <m> <h> * * * -> 86400   (the daily backups, demo-reset)
    Anything else is unsupported and not aged.
    """
    fields = (schedule or "").split()
    if len(fields) != 5:
        return None
    minute, hour, dom, mon, dow = fields
    if dom != "*" or mon != "*" or dow != "*":
        return None
    if minute.startswith("*/") and minute[2:].isdigit() and int(minute[2:]) > 0 and hour == "*":
        return int(minute[2:]) * 60
    if minute.isdigit() and hour == "*":
        return 3600
    if minute.isdigit() and hour.isdigit():
        return 86400
    return None


def timestamp(raw_ts):
    """RFC3339 from the API server as an aware datetime, or None."""
    if not raw_ts:
        return None
    try:
        return datetime.datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
    except ValueError:
        return None


now = datetime.datetime.now(datetime.timezone.utc)


def items(raw):
    return (json.loads(raw or b"{}").get("items") or [])


cronjobs = items(cronjobs_raw) + items(compute_cronjobs_raw)
jobs = items(jobs_raw) + items(compute_jobs_raw)

# A Job belongs to its CronJob through ownerReferences; the name prefix is not a match
# (a manual Job named demo-reset-verify also starts with demo-reset-), and the same CronJob
# name can exist in both the platform and the compute namespace, so the key carries both.
owned = {}
for job in jobs:
    meta = job.get("metadata") or {}
    for ref in (meta.get("ownerReferences") or []):
        if ref.get("kind") == "CronJob" and ref.get("name"):
            owned.setdefault((meta.get("namespace"), ref["name"]), []).append(job)

problems = 0
count = 0
lines = []


def row(mark, name, rest):
    return "%s %-16s  %s" % (mark, name, rest)


for cronjob in sorted(cronjobs, key=lambda i: ((i.get("metadata") or {}).get("name") or "",
                                               (i.get("metadata") or {}).get("namespace") or "")):
    meta = cronjob.get("metadata") or {}
    name = meta.get("name") or "?"
    cfg_ns = meta.get("namespace") or ns
    count += 1
    if (cronjob.get("spec") or {}).get("suspend") is True:
        lines.append(row("–", name, "suspended"))
        continue
    owned_jobs = owned.get((meta.get("namespace"), name)) or []
    if not owned_jobs:
        lines.append(row("–", name, "no Job yet"))
        continue
    newest = max(owned_jobs, key=lambda j: (j.get("metadata") or {}).get("creationTimestamp") or "")
    job_name = (newest.get("metadata") or {}).get("name") or "?"
    job_ns = (newest.get("metadata") or {}).get("namespace") or cfg_ns
    status = newest.get("status") or {}
    active = status.get("active") or 0
    succeeded = status.get("succeeded") or 0
    failed = status.get("failed") or 0
    if active > 0:
        lines.append(row("…", name, "%s is running" % job_name))
    elif succeeded > 0:
        lines.append(row("✓", name, "%s succeeded" % job_name))
    elif failed > 0:
        lines.append(row("✗", name, "%s failed (%d attempt(s))" % (job_name, failed)))
        lines.append("            hint: kubectl -n %s logs job/%s --tail=20" % (job_ns, job_name))
        problems += 1
    else:
        lines.append(row("…", name, "%s is waiting" % job_name))

    if MAX_AGE:
        spec = cronjob.get("spec") or {}
        schedule = spec.get("schedule") or "?"
        gap = expected_gap_seconds(spec.get("schedule"))
        if gap is None:
            lines.append(row("?", name, "schedule %s not aged (unsupported shape)" % schedule))
            continue
        created = timestamp((cronjob.get("metadata") or {}).get("creationTimestamp"))
        if created is None:
            continue
        # A CronJob younger than one interval plus the grace has not had its first real chance.
        if (now - created).total_seconds() <= gap + GRACE_SECONDS:
            continue
        job_created_raw = (newest.get("metadata") or {}).get("creationTimestamp")
        job_created = timestamp(job_created_raw)
        if job_created is not None and (now - job_created).total_seconds() > gap + GRACE_SECONDS:
            lines.append(row("✗", name, "no Job since %s (the schedule fires every %d min)"
                             % (job_created_raw, gap // 60)))
            problems += 1

for line in lines:
    print(line)
print("__meta__ %d|%d" % (problems, count))
' "$NS")"; then
  echo "UNVERIFIED (cannot evaluate the cluster state: $report)"
  exit 3
fi

meta="$(printf '%s\n' "$report" | grep '^__meta__ ' || true)"
printf '%s\n' "$report" | grep -v '^__meta__ ' || true
if [ -z "$meta" ]; then
  echo "UNVERIFIED (cannot evaluate the cluster state)"
  exit 3
fi
IFS='|' read -r problems count <<< "${meta#__meta__ }"

if [ "$problems" -gt 0 ]; then
  if [ -n "$MAX_AGE" ]; then
    echo "FAIL ($problems CronJob(s) with a failed newest Job or no Job within its schedule)"
  else
    echo "FAIL ($problems CronJob(s) with a failed newest Job)"
  fi
  exit 1
fi

if [ -n "$MAX_AGE" ]; then
  echo "PASS ($count CronJobs: every newest Job succeeded, is running, or is suspended, and none is older than its schedule)"
else
  echo "PASS ($count CronJobs: every newest Job succeeded, is running, or is suspended)"
fi
