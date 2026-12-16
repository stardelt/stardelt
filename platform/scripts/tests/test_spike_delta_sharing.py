"""Static and behavioural contract tests for the Delta Sharing spike (#3688).

The measurements themselves are made on the lab by `make spike-delta-sharing`. These
tests cover what CI can prove without a cluster: the Makefile target, script syntax, the
R1-R6 writers, the scratch-namespace refusal list and ownership label check, refusal of
an existing unlabelled scratch namespace without a delete call, and redaction of the
bearer token and SeaweedFS secret key. Standard library only, like the other tests here.
"""
import os
import shlex
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[2]
MAKEFILE = PLATFORM / "Makefile"
SCRIPT = PLATFORM / "scripts" / "spike-delta-sharing.sh"
REDACTOR_MARKER = 'cat > "$tmp/redact.py" <<\'PY\'\n'
RUNNER_MARKER = 'cat > "$tmp/run.py" <<\'PY\'\n'


def embedded_python(marker):
    text = SCRIPT.read_text()
    start = text.index(marker) + len(marker)
    end = text.index("\nPY\n", start)
    return text[start:end]


def write_exec(path, body):
    path.write_text(body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


GIT_SHIM = """#!/usr/bin/env bash
case "${1-}" in
  rev-parse) echo .git ;;
  fetch) exit 0 ;;
  rev-list) echo 0 ;;
  diff) exit 0 ;;
  *) exit 2 ;;
esac
"""

KUBECTL_SHIM = """#!/usr/bin/env python3
import os, sys

args = sys.argv[1:]
with open(os.environ["FAKE_CALLS"], "a") as f:
    f.write(" ".join(args) + "\\n")

verb = None
vi = 0
for v in ("get", "delete", "create", "replace", "label", "apply"):
    if v in args:
        verb = v
        vi = args.index(v)
        break
if verb is None:
    sys.exit(0)

if verb == "get":
    rest = args[vi + 1:]
    out_mode = None
    pos = []
    i = 0
    while i < len(rest):
        a = rest[i]
        if a in ("-o", "--output") and i + 1 < len(rest):
            out_mode = rest[i + 1]
            i += 2
        elif a.startswith("-"):
            i += 1
        else:
            pos.append(a)
            i += 1
    kind = pos[0].split(".")[0] if pos else ""
    name = pos[1] if len(pos) > 1 else ""
    if kind == "namespace":
        scratch = os.environ.get("FAKE_SCRATCH_NS", "spike-delta-sharing")
        exists = os.environ.get("FAKE_SCRATCH_NS_EXISTS") == "1"
        if name == scratch:
            if exists:
                if out_mode and "jsonpath" in out_mode:
                    print(os.environ.get("FAKE_NAMESPACE_OWNER", ""))
                sys.exit(0)
            sys.stderr.write(
                'Error from server (NotFound): namespaces "%s" not found\\n' % name)
            sys.exit(1)
        sys.exit(0)
    sys.exit(0)

sys.exit(0)
"""


class SpikeDeltaSharingContract(unittest.TestCase):
    def test_the_make_target_exists_and_propagates_namespace(self):
        text = MAKEFILE.read_text()
        self.assertIn("\n.PHONY: spike-delta-sharing\n", text)
        self.assertIn(
            "\nspike-delta-sharing: _context ## Can a standard Delta Sharing client read "
            "one Iceberg table from a hand-written server (#49)\n",
            text,
        )
        self.assertIn(
            "\n\t@NS=$(NAMESPACE) bash scripts/spike-delta-sharing.sh\n", text
        )
        result = subprocess.run(
            ["make", "-n", "spike-delta-sharing"], cwd=PLATFORM,
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
        self.assertEqual(lines[-1], "NS=stardelt bash scripts/spike-delta-sharing.sh")

    def test_the_script_is_executable_and_parses(self):
        self.assertTrue(SCRIPT.is_file(), f"{SCRIPT} does not exist")
        self.assertTrue(os.access(SCRIPT, os.X_OK), f"{SCRIPT} is not executable")
        result = subprocess.run(
            ["bash", "-n", str(SCRIPT)], capture_output=True, text=True, timeout=30
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(result.stderr, "")

    def test_r_line_writers_and_required_guards_exist(self):
        text = SCRIPT.read_text()
        for marker in (
            "R1: client=",
            "R2: read_rows=",
            "R3: presigned=",
            "R4: delete_files=",
            "R5: expiry=",
            "R6: %s cleanup=yes",
        ):
            self.assertIn(marker, text)
        self.assertIn("cleanup=yes", text)
        self.assertIn("exit 1", text)
        self.assertIn("set -euo pipefail", text)
        self.assertIn("umask 077", text)

    def test_scratch_namespace_refusal_and_ownership_label(self):
        text = SCRIPT.read_text()
        self.assertIn(
            '""|default|kube-system|kube-public|kube-node-lease|"$NS")', text
        )
        self.assertIn("stardelt.io/spike=delta-sharing", text)
        self.assertIn(r".metadata.labels.stardelt\.io/spike", text)
        self.assertIn('if [ "$owner" != "delta-sharing" ]; then', text)
        self.assertIn("trap on_exit EXIT INT TERM", text)

    def test_existing_unlabelled_scratch_namespace_is_refused_without_delete(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            fakebin = root / "bin"
            fakebin.mkdir()
            write_exec(fakebin / "git", GIT_SHIM)
            write_exec(fakebin / "kubectl", KUBECTL_SHIM)
            calls = root / "calls"
            env = dict(os.environ)
            env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
            env["TMPDIR"] = str(tmp)
            env["FAKE_CALLS"] = str(calls)
            env["FAKE_SCRATCH_NS_EXISTS"] = "1"
            env["FAKE_SCRATCH_NS"] = "spike-delta-sharing"
            env["FAKE_NAMESPACE_OWNER"] = ""
            result = subprocess.run(
                ["bash", str(SCRIPT)], cwd=PLATFORM, env=env,
                capture_output=True, text=True, timeout=60,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("refusing to delete it", result.stderr)
            called = calls.read_text() if calls.exists() else ""
            self.assertIn("get namespace spike-delta-sharing", called)
            self.assertNotIn("delete namespace", called)

    def test_r_lines_route_through_redactor_and_hide_secrets(self):
        redactor = embedded_python(REDACTOR_MARKER)
        runner = embedded_python(RUNNER_MARKER)
        text = SCRIPT.read_text()
        for name in ("s3-access-key", "s3-secret-key", "bearer-token"):
            self.assertIn(f'"{name}"', redactor)
        self.assertIn("def redact(", runner)
        self.assertIn("print(redact(line), flush=True)", runner)
        self.assertIn(
            "for line in (r1, r2, r3, r4, r5, r6prep):\n    out(line)", runner
        )
        for name in ("S3_ACCESS_KEY", "S3_SECRET_KEY", "BEARER_TOKEN"):
            self.assertIn(name, text)

        sentinels = {
            "s3-access-key": "SENTINEL_S3_ACCESS_9f3c",
            "s3-secret-key": "SENTINEL_S3_SECRET_7a2b",
            "bearer-token": "SENTINEL_BEARER_TOKEN_4c1d",
        }
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            redact_py = tmp / "redact.py"
            redact_py.write_text(redactor)
            for name, value in sentinels.items():
                (tmp / name).write_text(value)
            log = root / "pod.log"
            log.write_text(
                "Authorization: Bearer %s\n"
                "s3_secret=%s access=%s\n"
                "http://127.0.0.1:9000/bucket/key?"
                "X-Amz-Credential=%s&X-Amz-Signature=SENTINEL_SIG_XYZ\n"
                % (sentinels["bearer-token"], sentinels["s3-secret-key"],
                   sentinels["s3-access-key"], sentinels["s3-access-key"])
            )
            result = subprocess.run(
                [sys.executable, str(redact_py), "file", str(log), "20", str(tmp)],
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("[redacted]", result.stdout)
            for value in sentinels.values():
                self.assertNotIn(value, result.stdout)
            self.assertNotIn("SENTINEL_SIG_XYZ", result.stdout)

            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                "redact_stream() { python3 \"$tmp/redact.py\" stream \"$tmp\"; }\n"
                f"printf '%s\\n' {shlex.quote(sentinels['bearer-token'])} | redact_stream\n"
            )
            streamed = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True, timeout=30
            )
            self.assertEqual(streamed.returncode, 0, streamed.stderr)
            self.assertNotIn(sentinels["bearer-token"], streamed.stdout)
            self.assertIn("[redacted]", streamed.stdout)


if __name__ == "__main__":
    unittest.main()
