"""An OpenBao that does not answer is not a missing `jwt/` mount (stardelt/stardelt#2523).

The CronJob died at 2026-11-29T03:50:57Z during a cluster blip: `kubectl exec` could not reach
the pod, `json_get` printed a JSONDecodeError for the empty body, and the script told the
operator to re-run `openbao-bootstrap.sh`. This test runs the script with a fake `kubectl` on
PATH, so it needs no cluster: one case answers nothing, the other answers an empty auth list.
"""

import os
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1]


def fake_kubectl(directory: Path, exec_behaviour: str) -> None:
    """A `kubectl` that answers the root-token read and then behaves as `exec_behaviour`."""
    path = directory / "kubectl"
    path.write_text(
        "#!/usr/bin/env bash\n"
        'for arg in "$@"; do\n'
        '  [ "$arg" = exec ] && { ' + exec_behaviour + " }\n"
        "done\n"
        "printf 'cm9vdC10b2tlbg=='  # base64 'root-token' for get secret\n"
    )
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


class OpenbaoConnectionsUnreachableTest(unittest.TestCase):
    def run_script(self, exec_behaviour: str) -> subprocess.CompletedProcess:
        with tempfile.TemporaryDirectory() as tmp:
            fake_kubectl(Path(tmp), exec_behaviour)
            return subprocess.run(
                ["bash", str(SCRIPTS / "openbao-connections.sh")],
                capture_output=True,
                text=True,
                env={**os.environ, "PATH": tmp + os.pathsep + os.environ["PATH"], "NAMESPACE": "stardelt"},
            )

    def test_an_unreachable_store_is_not_reported_as_a_missing_mount(self):
        done = self.run_script('echo "error: unable to upgrade connection" >&2; exit 1;')
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("did not answer", done.stderr)
        self.assertNotIn("the jwt/ auth method is missing", done.stderr)

    def test_an_answer_without_the_mount_keeps_the_bootstrap_remedy(self):
        done = self.run_script('echo "{}"; exit 0;')
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("the jwt/ auth method is missing: run scripts/openbao-bootstrap.sh first", done.stderr)


if __name__ == "__main__":
    unittest.main()
