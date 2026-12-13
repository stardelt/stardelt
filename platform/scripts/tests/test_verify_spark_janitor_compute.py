"""The janitor verifier reads the compute namespace (stardelt#3520, #1112 slice 7).

The janitor's CronJob and the maps it judges live in `<ns>-compute` since slice 7; the
platform-namespace copy is a pre-slice-7 leftover that `make install-spark` deletes. Before
this, `NS=stardelt bash scripts/verify-spark-janitor.sh` on a cleaned install said
UNVERIFIED (no running SparkCluster driver) — reading the platform namespace — so the
release check silently stopped proving the rule. A kubectl shim answers the cluster calls
and records them; the log is the real keep fixture, so the verdict is the judge's own.
"""

import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "verify-spark-janitor.sh"
FIXTURES = REPO_ROOT / "scripts" / "tests" / "fixtures"

CRONJOB = (
    '{"apiVersion":"batch/v1","kind":"CronJob",'
    '"metadata":{"name":"spark-confmap-janitor","namespace":"stardelt-compute"},'
    '"spec":{"jobTemplate":{"spec":{"template":{"spec":{"containers":[{"name":"janitor"}]}}}}}}'
)

SHIM = """#!/usr/bin/env bash
set -euo pipefail
printf '%s\\n' "$*" >> "$FAKE_CALLS"
case "$*" in
  *"get pods"*) printf 'spc-demo-server\\n' ;;
  *"get configmap"*) printf 'spark-exec-0f1e2d3c4b5a6978-conf-map\\n' ;;
  *"get cronjob"*) printf '%s\\n' "$FAKE_CRONJOB" ;;
  *" apply -f "*) ;;
  *"wait --for=condition=complete"*) ;;
  *" logs "*) cat "$FAKE_JANITOR_LOG" ;;
  *" delete job "*) ;;
  *) echo "fake kubectl: unexpected: $*" >&2; exit 2 ;;
esac
"""


class JanitorReadsCompute(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.shim = self.dir / "kubectl"
        self.shim.write_text(SHIM)
        self.shim.chmod(self.shim.stat().st_mode | stat.S_IXUSR)
        self.calls = self.dir / "calls"

    def run_script(self):
        env = dict(
            os.environ,
            PATH=f"{self.dir}:{os.environ['PATH']}",
            NAMESPACE="stardelt",
            TMPDIR=str(self.dir),
            FAKE_CALLS=str(self.calls),
            FAKE_CRONJOB=CRONJOB,
            FAKE_JANITOR_LOG=str(FIXTURES / "janitor-keep.log"),
        )
        return subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True,
                              text=True, timeout=120)

    def test_it_judges_the_janitor_and_the_maps_in_compute(self):
        done = self.run_script()
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("verify-spark-janitor: PASS (4 of 4)", done.stdout)
        calls = [line for line in self.calls.read_text().splitlines() if line.strip()]
        self.assertTrue(calls, "the shim saw no kubectl call")
        for call in calls:
            self.assertTrue(call.startswith("-n stardelt-compute "),
                            f"a call left the compute namespace: {call}")
        self.assertTrue(any("get cronjob spark-confmap-janitor" in c for c in calls), calls)
        self.assertTrue(any("get pods -l sparkoperator.k8s.io/connect-name" in c for c in calls),
                        calls)
        self.assertTrue(any("get configmap" in c for c in calls), calls)
        self.assertTrue(any(" logs job/janitor-verify-" in c for c in calls), calls)


if __name__ == "__main__":
    unittest.main()
