"""Unit tests for scripts/create-plain-bucket.sh and its place in `make step-storage` (platform#462).

Standard library only, like the other tests here: `python3 -m unittest discover -s scripts/tests -v`
runs them in CI. `kubectl` is replaced by a shell shim that is first on PATH and records the Pod the
script applies, so no cluster is touched and no credential exists anywhere in the test.
"""
import os
import re
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "create-plain-bucket.sh"

SHIM = """#!/usr/bin/env bash
set -euo pipefail
# Fake kubectl: `get secret` answers by FAKE_SECRET_PRESENT, `apply -f FILE` copies the file to
# FAKE_APPLIED, `wait` succeeds unless FAKE_WAIT_FAIL is set, `logs` prints one canned line.
args=()
file=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    -n | --namespace) shift 2 ;;
    -f | --filename) file="$2"; shift 2 ;;
    --timeout=* | --for=*) shift ;;
    *) args+=("$1"); shift ;;
  esac
done
verb="${args[0]-}"
case "$verb" in
  get) [ "${FAKE_SECRET_PRESENT:-1}" = 1 ] ;;
  apply) cp "$file" "$FAKE_APPLIED" ;;
  wait) [ -z "${FAKE_WAIT_FAIL:-}" ] ;;
  logs) echo "› bucket $FAKE_BUCKET: present (fake)" ;;
  delete) ;;
  *) echo "fake kubectl: unsupported invocation: $verb" >&2; exit 2 ;;
esac
"""


class CreatePlainBucket(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shim = self.dir / "kubectl"
        shim.write_text(SHIM)
        shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
        self.applied = self.dir / "applied.yaml"

    def run_script(self, bucket="volumes", **extra):
        env = dict(os.environ, PATH=f"{self.dir}:{os.environ['PATH']}", NAMESPACE="stardelt",
                   BUCKET=bucket, FAKE_BUCKET=bucket, FAKE_APPLIED=str(self.applied))
        env.update(extra)
        return subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60)

    def test_creates_the_bucket_and_does_not_turn_versioning_on(self):
        for bucket in ("lakehouse-backup", "volumes"):
            with self.subTest(bucket=bucket):
                if self.applied.exists():
                    self.applied.unlink()
                done = self.run_script(bucket=bucket)
                self.assertEqual((done.returncode, done.stderr), (0, ""))
                self.assertIn(f"bucket {bucket}", done.stdout)
                pod = self.applied.read_text()
                self.assertIn(f'create-bucket --bucket "{bucket}"', pod)
                self.assertNotIn("put-bucket-versioning", pod, "the archive is append-only: no second copy of every object")
                self.assertIn("namespace: stardelt", pod)
                self.assertIn("automountServiceAccountToken: false", pod)

    def test_credentials_come_from_the_secret_never_as_literals(self):
        self.run_script()
        pod = self.applied.read_text()
        self.assertEqual(pod.count("secretKeyRef"), 4)
        # `HOME` is the one literal (platform#1657): uid 65534 cannot write the `/root` the
        # aws-cli image resolves `$HOME` to. A credential is never a literal.
        self.assertEqual(re.findall(r"^\s+- name: (\S+)\n\s+value: (.+)$", pod, flags=re.M),
                         [("HOME", "/tmp")], "only HOME may be a literal; credentials come from the Secret")

    def test_a_missing_secret_stops_before_any_pod(self):
        done = self.run_script(FAKE_SECRET_PRESENT="0")
        self.assertEqual(done.returncode, 1)
        self.assertIn("Secret stardelt-s3-creds is missing", done.stderr)
        self.assertFalse(self.applied.exists(), "no Pod is created without the credentials")

    def test_a_pod_that_does_not_succeed_fails_the_script(self):
        done = self.run_script(FAKE_WAIT_FAIL="1")
        self.assertEqual(done.returncode, 1)
        self.assertIn("the S3 pod did not succeed", done.stderr)

    def test_a_missing_or_bad_bucket_name_stops_before_any_pod(self):
        for bucket in ("", "Volumes", "a", "x/y", "volumes\nmalicious", 'volumes"; echo pwned; echo "'):
            with self.subTest(bucket=bucket):
                if self.applied.exists():
                    self.applied.unlink()
                done = self.run_script(bucket=bucket)
                self.assertEqual(done.returncode, 2)
                self.assertIn("set BUCKET to a bucket name", done.stderr)
                self.assertFalse(self.applied.exists(), "no Pod is created without a bucket name")


@unittest.skipUnless(shutil.which("make"), "make is not installed")
class StepStorage(unittest.TestCase):
    def test_the_storage_step_creates_notebooks_volumes_and_archive_buckets_before_the_archive_job(self):
        done = subprocess.run(["make", "-n", "step-storage", "NAMESPACE=stardelt"], cwd=REPO,
                              capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        out = done.stdout
        notebooks = out.index("create-notebooks-bucket.sh")
        volumes = out.index("BUCKET=volumes bash scripts/create-plain-bucket.sh")
        backup = out.index("BUCKET=lakehouse-backup bash scripts/create-plain-bucket.sh")
        job = out.index("kubectl apply -f manifests/object-store-backup.yaml")
        self.assertLess(notebooks, volumes)
        self.assertLess(volumes, backup)
        self.assertLess(backup, job, "a CronJob that syncs into a missing bucket fails on every run")


if __name__ == "__main__":
    unittest.main()
