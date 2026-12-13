"""The make path deletes the platform-namespace Spark leftovers of #1112 slice 7 (#3085).

The operator deletes them on every Lakehouse reconcile (`provision.rs::ensure_spark`); a make-path
install has no Lakehouse, so `make install-spark` runs `scripts/spark-platform-namespace-cleanup.sh`.
These tests run the script against a `kubectl` shim first on `PATH` that records every call.
"""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "spark-platform-namespace-cleanup.sh"

SHIM = """#!/usr/bin/env bash
echo "$*" >> "$KUBECTL_LOG"
case "$*" in
  *"get pods"*) printf '%s' "$SHIM_DRIVERS" ;;
  *"get serviceaccount,rolebinding"*) printf '%s\\n' \\
      serviceaccount/spark-cluster-driver-demo \\
      rolebinding.rbac.authorization.k8s.io/spark-cluster-driver-demo \\
      serviceaccount/spark-operator-controller ;;
esac
"""


def run(drivers="", dry_run="0"):
    with tempfile.TemporaryDirectory() as tmp:
        shim = Path(tmp) / "kubectl"
        shim.write_text(SHIM)
        shim.chmod(0o755)
        log = Path(tmp) / "log"
        log.touch()
        env = dict(os.environ, PATH=f"{tmp}:{os.environ['PATH']}", KUBECTL_LOG=str(log),
                   SHIM_DRIVERS=drivers, NAMESPACE="stardelt", DRY_RUN=dry_run)
        done = subprocess.run(["bash", str(SCRIPT)], capture_output=True, text=True, env=env)
        return done, log.read_text().splitlines()


class Cleanup(unittest.TestCase):
    def test_it_deletes_every_leftover_identity_including_a_group_driver(self):
        done, calls = run()
        self.assertEqual(done.returncode, 0, done.stderr)
        for kind in ("serviceaccount", "role", "rolebinding"):
            line = next(c for c in calls if c.startswith(f"-n stardelt delete {kind} "))
            for name in ("spark-batch-driver", "spark-stream-driver", "spark-cluster-driver",
                         "spark-confmap-janitor", "spark-executor", "airflow-spark-submitter",
                         "spark-cluster-driver-demo"):
                self.assertIn(f" {name} ", f" {line} ", f"{kind} {name} is not deleted: {line}")
            self.assertNotIn("spark-operator", line, "the Spark operator's own identity stays")
            self.assertTrue(line.endswith("--ignore-not-found"), line)

    def test_it_deletes_the_janitor_workload_and_the_platform_guard_bindings(self):
        done, calls = run()
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("-n stardelt delete cronjob spark-confmap-janitor --ignore-not-found", calls)
        binding = next(c for c in calls if c.startswith("delete validatingadmissionpolicybinding "))
        for name in ("spark-batch-executor-pods-stardelt", "spark-stream-configmaps-stardelt",
                     "spark-cluster-executor-pods-stardelt", "spark-batch-configmaps"):
            self.assertIn(f" {name} ", f" {binding} ")
        self.assertNotIn("-compute", binding, "the compute namespace's guard bindings stay")

    def test_it_refuses_while_a_driver_still_runs_in_the_platform_namespace(self):
        done, calls = run(drivers="pod/spc-demo-server\n")
        self.assertEqual(done.returncode, 2)
        self.assertIn("upgrade the operator first", done.stderr)
        self.assertFalse([c for c in calls if " delete " in f" {c} "], calls)

    def test_a_dry_run_deletes_nothing(self):
        done, calls = run(dry_run="1")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("would run: kubectl -n stardelt delete serviceaccount", done.stdout)
        self.assertFalse([c for c in calls if " delete " in f" {c} "], calls)


if __name__ == "__main__":
    unittest.main()
