"""Unit tests for scripts/migrate-metadata-db.sh (stardelt/stardelt#3663).

Standard library only. `kubectl` is replaced by a fake shim first on `PATH`; it
answers `get` from fixture JSON files, records every call in `FAKE_CALLS`, and
answers `exec` (psql counts, pg_dump, pg_restore) from files in `FAKE_DIR`.
"""
import base64
import json
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "migrate-metadata-db.sh"

SHIM = """#!/usr/bin/env python3
import os
import re
import sys
from pathlib import Path

argv = sys.argv[1:]
with open(os.environ["FAKE_CALLS"], "a", encoding="utf-8") as calls:
    calls.write(" ".join(argv) + "\\n")
root = Path(os.environ["FAKE_DIR"])

i = 0
while i < len(argv):
    if argv[i] in ("-n", "--namespace", "-o", "--output"):
        i += 2
    elif argv[i].startswith("-"):
        i += 1
    else:
        break
verb = argv[i] if i < len(argv) else ""
rest = argv[i + 1:]

if verb == "get":
    resource, name = rest[0], rest[1]
    out = None
    for j, arg in enumerate(rest):
        if arg in ("-o", "--output") and j + 1 < len(rest):
            out = rest[j + 1]
    fixture = root / (resource + "-" + name + ".json")
    if not fixture.exists():
        print('Error from server (NotFound): %s "%s" not found' % (resource, name), file=sys.stderr)
        sys.exit(1)
    if out == "json":
        sys.stdout.write(fixture.read_text(encoding="utf-8"))
    else:
        print(resource + "/" + name)
    sys.exit(0)

if verb == "wait":
    sys.exit(0)

if verb == "apply":
    sys.stdin.read()
    sys.exit(0)

if verb == "delete":
    sys.exit(0)

if verb == "exec":
    joined = " ".join(rest)
    match = re.search(r"migrate-metadata-(superset|airflow)", joined)
    app = match.group(1) if match else ""
    if "pg_dump" in joined:
        if (root / "fail-dump").exists():
            print("pg_dump: error: connection failed", file=sys.stderr)
            sys.exit(1)
        sys.exit(0)
    if "pg_restore" in joined:
        if (root / "fail-restore").exists():
            print("pg_restore: error: restore failed", file=sys.stderr)
            sys.exit(1)
        (root / ("restored-" + app)).touch()
        sys.exit(0)
    if "psql" in joined:
        if "PGHOST_OLD" in joined:
            sys.stdout.write((root / "old-count").read_text(encoding="utf-8"))
            sys.exit(0)
        if "PGHOST_NEW" in joined:
            key = ("new-count-after" if (root / ("restored-" + app)).exists()
                   else "new-count-before")
            sys.stdout.write((root / key).read_text(encoding="utf-8"))
            sys.exit(0)
    print("fake kubectl: unexpected exec", file=sys.stderr)
    sys.exit(2)

print("fake kubectl: unsupported verb: " + verb, file=sys.stderr)
sys.exit(2)
"""

PASSWORDS = {
    "superset": ("old-superset-pw", "new-superset-pw"),
    "airflow": ("old-airflow-pw", "new-airflow-pw"),
}


def b64(value):
    return base64.b64encode(value.encode("utf-8")).decode("ascii")


class MigrateMetadataDb(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shim = self.dir / "kubectl"
        shim.write_text(SHIM, encoding="utf-8")
        shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
        self.calls = self.dir / "calls"

        for app in ("superset", "airflow"):
            self.write_json("cluster-%s-pg.json" % app, {"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster"})
            self.write_json("pod-%s-postgresql-0.json" % app, {"apiVersion": "v1", "kind": "Pod"})
            self.write_json("pvc-data-%s-postgresql-0.json" % app,
                            {"apiVersion": "v1", "kind": "PersistentVolumeClaim"})
            self.write_json("secret-%s-pg-app.json" % app, {
                "apiVersion": "v1", "kind": "Secret",
                "metadata": {"name": "%s-pg-app" % app},
                "data": {
                    "host": b64("%s-pg-rw" % app),
                    "port": b64("5432"),
                    "username": b64(app),
                    "password": b64(PASSWORDS[app][1]),
                    "dbname": b64(app),
                },
            })
        self.write_json("secret-superset-env.json", {
            "apiVersion": "v1", "kind": "Secret",
            "metadata": {"name": "superset-env"},
            "data": {"DB_PASS": b64(PASSWORDS["superset"][0])},
        })
        self.write_json("secret-airflow-postgresql.json", {
            "apiVersion": "v1", "kind": "Secret",
            "metadata": {"name": "airflow-postgresql"},
            "data": {"postgres-password": b64(PASSWORDS["airflow"][0])},
        })
        self.write_text("old-count", "27\n")
        self.write_text("new-count-before", "0\n")
        self.write_text("new-count-after", "27\n")

    def write_text(self, name, text):
        (self.dir / name).write_text(text, encoding="utf-8")

    def write_json(self, name, data):
        self.write_text(name, json.dumps(data))

    def run_script(self, confirm="yes", app="all"):
        env = dict(os.environ)
        env.pop("CONFIRM", None)
        env.pop("APP", None)
        env.update(
            PATH="%s:%s" % (self.dir, env["PATH"]),
            NAMESPACE="stardelt",
            APP=app,
            FAKE_CALLS=str(self.calls),
            FAKE_DIR=str(self.dir),
        )
        if confirm is not None:
            env["CONFIRM"] = confirm
        return subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True,
                              text=True, timeout=60)

    def recorded(self):
        if not self.calls.exists():
            return []
        return [line for line in self.calls.read_text(encoding="utf-8").splitlines() if line.strip()]

    def calls_with(self, word):
        return [call for call in self.recorded() if word in call.split()]

    def test_confirm_not_yes_exits_2_without_mutating_call(self):
        for confirm in (None, "no"):
            with self.subTest(confirm=confirm):
                done = self.run_script(confirm=confirm)
                self.assertEqual(done.returncode, 2)
                self.assertIn("CONFIRM=yes", done.stderr)
                self.assertIn("scale", done.stderr.lower())
                self.assertEqual(self.recorded(), [])

    def test_missing_cluster_exits_1_before_pod_creation(self):
        (self.dir / "cluster-superset-pg.json").unlink()
        done = self.run_script()
        self.assertEqual(done.returncode, 1)
        self.assertIn("superset-pg", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])
        self.assertEqual(self.calls_with("exec"), [])

    def test_missing_old_pod_exits_1_before_pod_creation(self):
        (self.dir / "pod-airflow-postgresql-0.json").unlink()
        done = self.run_script()
        self.assertEqual(done.returncode, 1)
        self.assertIn("airflow-postgresql-0", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

    def test_non_empty_target_exits_1_before_pg_dump(self):
        self.write_text("new-count-before", "5\n")
        done = self.run_script()
        self.assertEqual(done.returncode, 1)
        self.assertIn("superset: target superset-pg is not empty (5 tables)", done.stderr)
        self.assertEqual([call for call in self.recorded() if "pg_dump" in call], [])

    def test_app_superset_touches_only_superset(self):
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("superset: moved 27 tables", done.stdout)
        for call in self.recorded():
            self.assertNotIn("airflow", call, call)

    def test_pg_dump_failure_exits_1(self):
        self.write_text("fail-dump", "")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("pg_dump", done.stderr)
        self.assertIn("superset", done.stderr)
        self.assertEqual([call for call in self.recorded() if "pg_restore" in call], [])

    def test_table_count_mismatch_exits_1(self):
        self.write_text("new-count-after", "24\n")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("27", done.stderr)
        self.assertIn("24", done.stderr)
        self.assertIn("mismatch", done.stderr)

    def test_happy_path_both_apps(self):
        done = self.run_script()
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        self.assertIn("superset: moved 27 tables (superset-postgresql-0 -> superset-pg-rw)", done.stdout)
        self.assertIn("airflow: moved 27 tables (airflow-postgresql-0 -> airflow-pg-rw)", done.stdout)
        self.assertIn("migrate-metadata-db: PASS (superset=27 tables, airflow=27 tables)", done.stdout)
        self.assertIn("old PVC data-superset-postgresql-0 kept for 7 days", done.stdout)
        self.assertIn("old PVC data-airflow-postgresql-0 kept for 7 days", done.stdout)

        output = done.stdout + done.stderr
        for old_pw, new_pw in PASSWORDS.values():
            for value in (old_pw, new_pw, b64(old_pw), b64(new_pw)):
                self.assertNotIn(value, output)

        deletes = self.calls_with("delete")
        self.assertTrue(any("migrate-metadata-superset" in call and "pod" in call.split() for call in deletes), deletes)
        self.assertTrue(any("migrate-metadata-airflow" in call and "pod" in call.split() for call in deletes), deletes)
        self.assertTrue(any("migrate-metadata-superset-creds" in call and "secret" in call.split() for call in deletes), deletes)
        self.assertTrue(any("migrate-metadata-airflow-creds" in call and "secret" in call.split() for call in deletes), deletes)
        for call in deletes:
            self.assertNotIn("statefulset", call)
            self.assertNotIn("pvc", call)
            self.assertNotIn("superset-postgresql-0", call)
            self.assertNotIn("airflow-postgresql-0", call)


if __name__ == "__main__":
    unittest.main()
