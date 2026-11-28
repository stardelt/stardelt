"""Unit tests for scripts/clean-failed-pods.sh (stardelt/stardelt#2446).

Standard library only, like the other tests here: `python3 -m unittest discover -s scripts/tests -v`
runs them in CI. `kubectl` is replaced by a shell shim first on `PATH`; it answers `get pods` from
`FAKE_PODS` and records every call (including `delete`) in `FAKE_CALLS`, so the delete case is proven
without a cluster.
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
SCRIPT = REPO / "scripts" / "clean-failed-pods.sh"

SHIM = """#!/usr/bin/env bash
set -euo pipefail
# Fake kubectl: records every call, answers `get pods` from the fixture, approves `delete`.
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
  delete) exit 0 ;;
  *) echo "fake kubectl: unsupported verb: $verb" >&2; exit 2 ;;
esac
case "$resource" in
  pods) cat "$FAKE_PODS" ;;
  *) echo "fake kubectl: unexpected resource: $resource" >&2; exit 2 ;;
esac
"""


def seconds_ago(seconds):
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def pod(name, phase="Failed", reason=None, age_seconds=3 * 3600):
    status = {"phase": phase}
    if reason:
        status["reason"] = reason
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": "stardelt",
                     "creationTimestamp": seconds_ago(age_seconds)},
        "status": status,
    }


class CleanFailedPods(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shim = self.dir / "kubectl"
        shim.write_text(SHIM)
        shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
        self.calls = self.dir / "calls"
        self.pods = self.dir / "pods.json"

    def run_script(self, pods, *args, **extra):
        self.pods.write_text(json.dumps({"apiVersion": "v1", "kind": "List", "items": pods}))
        env = dict(
            os.environ,
            PATH="%s:%s" % (self.dir, os.environ["PATH"]),
            NAMESPACE="stardelt",
            FAKE_CALLS=str(self.calls),
            FAKE_PODS=str(self.pods),
        )
        env.update(extra)
        return subprocess.run(["bash", str(SCRIPT), *args], env=env, capture_output=True,
                              text=True, timeout=60)

    def recorded(self):
        return [line for line in self.calls.read_text().splitlines() if line.strip()]

    def test_dry_run_prints_every_name_and_deletes_nothing(self):
        done = self.run_script(
            [pod("nova-old", reason="Evicted"), pod("verify-spark-old", reason="Evicted")],
            "--dry-run",
        )
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        self.assertIn("nova-old", done.stdout)
        self.assertIn("verify-spark-old", done.stdout)
        self.assertIn("would delete 2 pod(s)", done.stdout)
        for call in self.recorded():
            self.assertNotIn("delete", call.split())

    def test_a_real_run_deletes_only_the_old_pod(self):
        done = self.run_script(
            [pod("nova-old", reason="Evicted"),
             pod("nova-young", reason="Evicted", age_seconds=5 * 60)],
        )
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        self.assertIn("deleted 1 pod(s)", done.stdout)
        deletes = [call.split() for call in self.recorded() if "delete" in call.split()]
        self.assertEqual(len(deletes), 1, self.recorded())
        arguments = deletes[0]
        self.assertIn("nova-old", arguments)
        self.assertNotIn("nova-young", arguments)

    def test_no_failed_pod_is_nothing_to_delete(self):
        done = self.run_script([pod("nova-a", phase="Running")])
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        self.assertIn("nothing to delete", done.stdout)
        for call in self.recorded():
            self.assertNotIn("delete", call.split())


if __name__ == "__main__":
    unittest.main()
