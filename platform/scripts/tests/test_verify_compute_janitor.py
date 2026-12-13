"""`verify-compute.sh` reads the janitor ConfigMap in the compute namespace (#3520).

The janitor's CronJob, its script ConfigMap and its ServiceAccount live in `<ns>-compute`
since #1112 slice 7; `make install-spark` creates the ConfigMap there and the upgrade
deletes the pre-slice-7 platform-namespace copy. Reading `$NS` made check 1b fail the
install it had just cleaned. The shim answers only that read, so the test pins the
namespace without pretending the rest of the check ran.
"""

import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "verify-compute.sh"

SHIM = """#!/usr/bin/env bash
set -euo pipefail
printf '%s\\n' "$*" >> "$FAKE_CALLS"
case "$*" in
  *"get configmap spark-confmap-janitor-script"*) printf '#!/usr/bin/env bash\\n' ;;
  *"get namespace "*) ;;
  *"get crd "*"-o json"*) printf '{}' ;;
  *"get crd "*) ;;
  *) echo "fake kubectl: unexpected: $*" >&2; exit 2 ;;
esac
"""


class VerifyComputeJanitor(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shim = self.dir / "kubectl"
        shim.write_text(SHIM)
        shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
        self.calls = self.dir / "calls"

    def test_the_script_configmap_is_read_in_compute(self):
        env = dict(os.environ, PATH=f"{self.dir}:{os.environ['PATH']}",
                   NAMESPACE="stardelt", FAKE_CALLS=str(self.calls))
        done = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True,
                              text=True, timeout=120)
        self.assertIn("✓ janitor", done.stdout, done.stdout + done.stderr)
        calls = [line for line in self.calls.read_text().splitlines() if line.strip()]
        self.assertTrue(
            any(c.startswith("-n stardelt-compute get configmap spark-confmap-janitor-script")
                for c in calls), calls)
        self.assertFalse(
            [c for c in calls
             if c.startswith("-n stardelt get configmap spark-confmap-janitor")],
            "the platform-namespace copy is the leftover the upgrade deletes")


if __name__ == "__main__":
    unittest.main()
