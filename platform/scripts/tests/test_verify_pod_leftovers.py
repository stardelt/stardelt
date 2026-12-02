"""Unit tests for scripts/verify-pod-leftovers.sh (stardelt/stardelt#2446).

Standard library only, like the other tests here: `python3 -m unittest discover -s scripts/tests -v`
runs them in CI. `kubectl` is replaced by a shell shim first on `PATH`; it answers `pods` from
`FAKE_PODS` and `clusters.postgresql.cnpg.io` from `FAKE_CLUSTERS`, so no cluster is touched and a
leftover corpse and an unhealthy CNPG cluster are both proven without one.
"""
import json
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "verify-pod-leftovers.sh"

SHIM = """#!/usr/bin/env bash
set -euo pipefail
# Fake kubectl: records every call, then answers the two lists from the fixtures.
printf '%s\\n' "$*" >> "$FAKE_CALLS"
args=()
while [ "$#" -gt 0 ]; do
  case "$1" in
    -n | --namespace) shift 2 ;;
    -o | --output) shift 2 ;;
    *) args+=("$1"); shift ;;
  esac
done
verb="${args[0]-}"
resource="${args[1]-}"
case "$verb" in
  get) ;;
  *) echo "fake kubectl: unsupported verb: $verb" >&2; exit 2 ;;
esac
case "$resource" in
  pods) cat "$FAKE_PODS" ;;
  clusters.postgresql.cnpg.io) cat "$FAKE_CLUSTERS" ;;
  jobs) cat "$FAKE_JOBS" ;;
  cronjobs) cat "$FAKE_CRONJOBS" ;;
  *) echo "fake kubectl: unexpected resource: $resource" >&2; exit 2 ;;
esac
"""


def seconds_ago(seconds):
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def pod(name, phase="Running", reason=None):
    status = {"phase": phase}
    if reason:
        status["reason"] = reason
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": "stardelt",
                     "creationTimestamp": seconds_ago(3 * 3600)},
        "status": status,
    }


def old_evicted_pod(name="nova-6df9c8d5b-old"):
    return pod(name, phase="Failed", reason="Evicted")


def young_evicted_pod(name="nova-6df9c8d5b-new"):
    item = pod(name, phase="Failed", reason="Evicted")
    item["metadata"]["creationTimestamp"] = seconds_ago(5 * 60)
    return item


def cluster(name, phase="Cluster in healthy state", ready="True"):
    return {
        "apiVersion": "postgresql.cnpg.io/v1",
        "kind": "Cluster",
        "metadata": {"name": name, "namespace": "stardelt"},
        "status": {"phase": phase, "conditions": [{"type": "Ready", "status": ready}]},
    }


def cron_pod(name, job):
    """A Failed pod of a CronJob's Job, three hours old, as access-sync left on 2026-12-01."""
    item = pod(name, phase="Failed", reason="Error")
    item["metadata"]["ownerReferences"] = [{"kind": "Job", "name": job}]
    item["status"]["startTime"] = item["metadata"]["creationTimestamp"]
    return item


def job(name, cronjob):
    return {"apiVersion": "batch/v1", "kind": "Job",
            "metadata": {"name": name, "namespace": "stardelt",
                         "ownerReferences": [{"kind": "CronJob", "name": cronjob}]}}


def cronjob(name, last_successful_seconds_ago=None):
    status = {}
    if last_successful_seconds_ago is not None:
        status["lastSuccessfulTime"] = seconds_ago(last_successful_seconds_ago)
    return {"apiVersion": "batch/v1", "kind": "CronJob",
            "metadata": {"name": name, "namespace": "stardelt"}, "status": status}


class VerifyPodLeftovers(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shim = self.dir / "kubectl"
        shim.write_text(SHIM)
        shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
        self.calls = self.dir / "calls"
        self.pods = self.dir / "pods.json"
        self.clusters = self.dir / "clusters.json"
        self.jobs = self.dir / "jobs.json"
        self.cronjobs = self.dir / "cronjobs.json"

    def run_script(self, pods, clusters, jobs=(), cronjobs=(), **extra):
        self.pods.write_text(json.dumps({"apiVersion": "v1", "kind": "List", "items": pods}))
        self.jobs.write_text(json.dumps({"apiVersion": "v1", "kind": "List", "items": list(jobs)}))
        self.cronjobs.write_text(json.dumps({"apiVersion": "v1", "kind": "List",
                                             "items": list(cronjobs)}))
        self.clusters.write_text(json.dumps({"apiVersion": "v1", "kind": "List",
                                             "items": clusters}))
        env = dict(
            os.environ,
            PATH="%s:%s" % (self.dir, os.environ["PATH"]),
            NAMESPACE="stardelt",
            FAKE_CALLS=str(self.calls),
            FAKE_PODS=str(self.pods),
            FAKE_CLUSTERS=str(self.clusters),
            FAKE_JOBS=str(self.jobs),
            FAKE_CRONJOBS=str(self.cronjobs),
        )
        env.update(extra)
        return subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True,
                              timeout=60)

    def test_a_failed_pod_three_hours_old_fails_and_names_it(self):
        done = self.run_script([old_evicted_pod()], [])
        self.assertEqual((done.returncode, done.stderr), (1, ""))
        line = [ln for ln in done.stdout.splitlines() if ln.startswith("✗ pod")][0]
        self.assertIn("nova-6df9c8d5b-old", line)
        self.assertIn("Evicted", line)
        self.assertIn("FAIL (1 pod(s)", done.stdout)
        self.assertIn("make clean-failed-pods", done.stdout)

    def test_a_failed_pod_five_minutes_old_is_green(self):
        done = self.run_script([young_evicted_pod()], [])
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        self.assertIn("PASS (no pod older than 60m", done.stdout)
        self.assertNotIn("✗", done.stdout)

    def test_a_running_pod_and_an_unhealthy_cluster_fail_and_name_the_cluster(self):
        done = self.run_script(
            [pod("nova-6df9c8d5b-a")],
            [cluster("nova-pg", phase="Cluster cannot proceed to reconciliation", ready="False")],
        )
        self.assertEqual(done.returncode, 1)
        line = [ln for ln in done.stdout.splitlines() if ln.startswith("✗ cluster")][0]
        self.assertIn("nova-pg", line)
        self.assertIn("Cluster cannot proceed to reconciliation", line)
        self.assertIn("FAIL (0 pod(s)", done.stdout)

    def test_four_healthy_clusters_and_no_failed_pod_pass(self):
        done = self.run_script(
            [pod("nova-6df9c8d5b-a")],
            [cluster("nova-pg"), cluster("lakekeeper-pg"), cluster("trino-pg"),
             cluster("superset-pg")],
        )
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        self.assertIn("PASS (no pod older than 60m is in phase Failed; 4 CNPG cluster(s) healthy)",
                      done.stdout)
        self.assertNotIn("✗", done.stdout)

    def test_a_failed_cronjob_pod_superseded_by_a_later_success_passes(self):
        done = self.run_script(
            [cron_pod("access-sync-29935496-dfxhj", "access-sync-29935496")],
            [cluster("nova-pg")],
            jobs=[job("access-sync-29935496", "access-sync")],
            cronjobs=[cronjob("access-sync", last_successful_seconds_ago=60)],
        )
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        line = [ln for ln in done.stdout.splitlines() if ln.startswith("· pod")][0]
        self.assertIn("access-sync-29935496-dfxhj", line)
        self.assertIn("superseded: CronJob access-sync succeeded at", line)
        self.assertIn("PASS (no pod older than 60m", done.stdout)
        self.assertNotIn("✗", done.stdout)

    def test_a_failed_cronjob_pod_with_no_later_success_fails(self):
        done = self.run_script(
            [cron_pod("access-sync-29935496-dfxhj", "access-sync-29935496")],
            [cluster("nova-pg")],
            jobs=[job("access-sync-29935496", "access-sync")],
            # The last success is four hours old: before the pod started three hours ago.
            cronjobs=[cronjob("access-sync", last_successful_seconds_ago=4 * 3600)],
        )
        self.assertEqual((done.returncode, done.stderr), (1, ""))
        line = [ln for ln in done.stdout.splitlines() if ln.startswith("✗ pod")][0]
        self.assertIn("access-sync-29935496-dfxhj", line)
        self.assertIn("FAIL (1 pod(s)", done.stdout)
        self.assertNotIn("· pod", done.stdout)

    def test_lists_larger_than_one_argument_still_work(self):
        # The lab's Job list is 340 kB; one argv string is capped at 128 KiB (MAX_ARG_STRLEN),
        # so the lists must reach jq on stdin, never through --argjson (stardelt/stardelt#2601).
        padding = {"note": "x" * 2000}
        many = [dict(job("filler-%d" % i, "filler"), spec=padding) for i in range(200)]
        many.append(job("access-sync-29935496", "access-sync"))
        done = self.run_script(
            [cron_pod("access-sync-29935496-dfxhj", "access-sync-29935496")],
            [cluster("nova-pg")],
            jobs=many,
            cronjobs=[cronjob("access-sync", last_successful_seconds_ago=60)],
        )
        self.assertGreater(self.jobs.stat().st_size, 131072)
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        self.assertIn("superseded: CronJob access-sync", done.stdout)


if __name__ == "__main__":
    unittest.main()
