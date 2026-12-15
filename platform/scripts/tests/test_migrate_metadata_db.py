"""Unit tests for scripts/migrate-metadata-db.sh (stardelt/stardelt#3663).

Standard library only. `kubectl` is replaced by a fake shim first on `PATH`; it
answers `get` from fixture JSON files, records every call in `FAKE_CALLS`,
captures every `apply -f -` document into `applied-*.json`, and answers `exec`
(psql counts, pg_dump, pg_restore) from files in `FAKE_DIR`.
"""
import base64
import json
import os
import shutil
import signal
import stat
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "migrate-metadata-db.sh"
PINNED_IMAGE = (
    "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie"
    "@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28"
)

SHIM = """#!/usr/bin/env python3
import os
import re
import sys
import time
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
    resource = rest[0]
    name = rest[1] if len(rest) > 1 and not rest[1].startswith("-") else ""
    out = None
    for j, arg in enumerate(rest):
        if arg in ("-o", "--output") and j + 1 < len(rest):
            out = rest[j + 1]
    fixture = root / (resource + ("-" + name if name else "") + ".json")
    if not fixture.exists():
        print('Error from server (NotFound): %s "%s" not found' % (resource, name), file=sys.stderr)
        sys.exit(1)
    if out == "json":
        sys.stdout.write(fixture.read_text(encoding="utf-8"))
    elif name:
        print(resource + "/" + name)
    else:
        print(resource)
    sys.exit(0)

if verb == "wait":
    joined = " ".join(rest)
    if (root / "fail-wait-cluster").exists() and "cluster/" in joined:
        print("timed out waiting for cluster", file=sys.stderr)
        sys.exit(1)
    if ((root / "fail-wait-pod").exists() and "pod/migrate-metadata" in joined
            and "condition=Ready" in joined):
        print("timed out waiting for pod", file=sys.stderr)
        sys.exit(1)
    if (root / "fail-wait-delete").exists() and "--for=delete" in joined:
        print("timed out waiting for delete", file=sys.stderr)
        sys.exit(1)
    sys.exit(0)

if verb == "apply":
    data = sys.stdin.read()
    index = len(list(root.glob("applied-*.json"))) + 1
    (root / ("applied-%d.json" % index)).write_text(data, encoding="utf-8")
    sys.exit(0)

if verb == "delete":
    if (root / "fail-delete").exists():
        print("error: could not delete", file=sys.stderr)
        sys.exit(1)
    sys.exit(0)

if verb == "exec":
    joined = " ".join(rest)
    match = re.search(r"migrate-metadata-(superset|airflow)", joined)
    app = match.group(1) if match else ""
    if "pg_dump" in joined:
        if (root / "slow-exec").exists():
            time.sleep(30)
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
        if (root / "fail-psql").exists():
            print("psql: error: connection refused", file=sys.stderr)
            sys.exit(1)
        if (root / "bad-count").exists():
            sys.stdout.write("warning: unexpected notice\\n")
            sys.exit(0)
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
            self.write_json("cronjob-%s-group-roles.json" % app, {
                "apiVersion": "batch/v1", "kind": "CronJob",
                "metadata": {"name": "%s-group-roles" % app},
                "spec": {"suspend": True},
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
        self.write_pods([])
        self.write_text("old-count", "27\n")
        self.write_text("new-count-before", "0\n")
        self.write_text("new-count-after", "27\n")

    def write_text(self, name, text):
        (self.dir / name).write_text(text, encoding="utf-8")

    def write_json(self, name, data):
        self.write_text(name, json.dumps(data))

    def write_pods(self, items):
        self.write_json("pods.json", {"apiVersion": "v1", "kind": "List", "items": items})

    def script_env(self, confirm="yes", app="all"):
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
        return env

    def run_script(self, confirm="yes", app="all"):
        return subprocess.run(["bash", str(SCRIPT)], env=self.script_env(confirm, app),
                              capture_output=True, text=True, timeout=60)

    def recorded(self):
        if not self.calls.exists():
            return []
        return [line for line in self.calls.read_text(encoding="utf-8").splitlines() if line.strip()]

    def calls_with(self, word):
        return [call for call in self.recorded() if word in call.split()]

    def applied_docs(self):
        docs = []
        for path in self.dir.glob("applied-*.json"):
            docs.append(json.loads(path.read_text(encoding="utf-8")))
        return docs

    def assert_cleanup_recorded(self, app="superset"):
        deletes = self.calls_with("delete")
        self.assertTrue(any("migrate-metadata-%s" % app in call and "pod" in call.split()
                            for call in deletes), deletes)
        self.assertTrue(any("migrate-metadata-%s-creds" % app in call and "secret" in call.split()
                            for call in deletes), deletes)

    def test_confirm_not_yes_exits_2_without_mutating_call(self):
        for confirm in (None, "no"):
            with self.subTest(confirm=confirm):
                done = self.run_script(confirm=confirm)
                self.assertEqual(done.returncode, 2)
                self.assertIn("CONFIRM=yes", done.stderr)
                self.assertIn("scale", done.stderr.lower())
                self.assertEqual(self.recorded(), [])

    def test_invalid_app_exits_2_with_no_calls(self):
        done = self.run_script(app="bogus")
        self.assertEqual(done.returncode, 2)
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

    def test_missing_pvc_exits_1_before_pod_creation(self):
        (self.dir / "pvc-data-superset-postgresql-0.json").unlink()
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("data-superset-postgresql-0", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

    def test_missing_new_secret_exits_1_before_pod_creation(self):
        (self.dir / "secret-superset-pg-app.json").unlink()
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("superset-pg-app", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

    def test_missing_old_password_secret_exits_1_before_apply(self):
        (self.dir / "secret-superset-env.json").unlink()
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("superset-env", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

    def test_leftover_scratch_objects_refuse_before_apply(self):
        self.write_json("pod-migrate-metadata-superset.json", {"apiVersion": "v1", "kind": "Pod"})
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("leftover scratch pod", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])
        (self.dir / "pod-migrate-metadata-superset.json").unlink()

        self.write_json("secret-migrate-metadata-superset-creds.json",
                        {"apiVersion": "v1", "kind": "Secret"})
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("leftover temporary Secret", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

    def test_cluster_not_ready_exits_1_before_pod_creation(self):
        self.write_text("fail-wait-cluster", "")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("not Ready", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

    def test_running_app_pods_refuse_before_pod_creation(self):
        self.write_pods([{
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "superset-web", "labels": {"app.kubernetes.io/name": "superset"}},
            "status": {"phase": "Running"},
        }])
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("app pods are still running", done.stderr)
        self.assertIn("superset-web", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

        self.write_pods([{
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "airflow-scheduler", "labels": {"release": "airflow"}},
            "status": {"phase": "Running"},
        }])
        done = self.run_script(app="airflow")
        self.assertEqual(done.returncode, 1)
        self.assertIn("airflow-scheduler", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

        self.write_pods([{
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "superset-group-roles-12345-abcde",
                         "labels": {"app.kubernetes.io/name": "superset-group-roles"}},
            "status": {"phase": "Pending"},
        }])
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("superset-group-roles-12345-abcde", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

        self.write_pods([{
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "airflow-group-roles-12345-abcde",
                         "labels": {"app.kubernetes.io/name": "airflow-group-roles"}},
            "status": {"phase": "Pending"},
        }])
        done = self.run_script(app="airflow")
        self.assertEqual(done.returncode, 1)
        self.assertIn("airflow-group-roles-12345-abcde", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

    def test_running_old_postgres_pod_does_not_block_preflight(self):
        self.write_pods([{
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {
                "name": "airflow-postgresql-0",
                "labels": {
                    "app.kubernetes.io/name": "postgresql",
                    "app.kubernetes.io/instance": "airflow",
                },
            },
            "status": {"phase": "Running"},
        }])
        done = self.run_script(app="airflow")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("airflow: moved 27 tables", done.stdout)

    def test_unsuspended_group_roles_cronjob_refuses_before_pod_creation(self):
        self.write_json("cronjob-superset-group-roles.json", {
            "apiVersion": "batch/v1", "kind": "CronJob",
            "metadata": {"name": "superset-group-roles"},
            "spec": {"suspend": False},
        })
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("superset-group-roles is not suspended", done.stderr)
        self.assertEqual(self.calls_with("apply"), [])

    def test_non_empty_target_exits_1_before_pg_dump(self):
        self.write_text("new-count-before", "5\n")
        done = self.run_script()
        self.assertEqual(done.returncode, 1)
        self.assertIn("superset: target superset-pg is not empty (5 tables)", done.stderr)
        self.assertEqual([call for call in self.recorded() if "pg_dump" in call], [])
        self.assert_cleanup_recorded("superset")

    def test_empty_old_database_exits_1_before_pg_dump(self):
        self.write_text("old-count", "0\n")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("old database has no tables", done.stderr)
        self.assertEqual([call for call in self.recorded() if "pg_dump" in call], [])
        self.assert_cleanup_recorded()

    def test_app_superset_touches_only_superset(self):
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("superset: moved 27 tables", done.stdout)
        for call in self.recorded():
            self.assertNotIn("airflow", call, call)

    def test_app_airflow_touches_only_airflow(self):
        done = self.run_script(app="airflow")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("airflow: moved 27 tables (airflow-postgresql-0 -> airflow-pg-rw)", done.stdout)
        self.assertIn("migrate-metadata-db: PASS (airflow=27 tables)", done.stdout)
        for call in self.recorded():
            self.assertNotIn("superset", call, call)

    def test_scratch_pod_not_ready_exits_1_and_cleans_up(self):
        self.write_text("fail-wait-pod", "")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("did not become Ready", done.stderr)
        self.assert_cleanup_recorded()

    def test_pg_dump_failure_exits_1(self):
        self.write_text("fail-dump", "")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("pg_dump", done.stderr)
        self.assertIn("superset", done.stderr)
        self.assertEqual([call for call in self.recorded() if "pg_restore" in call], [])
        self.assert_cleanup_recorded()

    def test_pg_restore_failure_exits_1(self):
        self.write_text("fail-restore", "")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("pg_restore", done.stderr)
        self.assertNotIn("PASS", done.stdout)
        self.assert_cleanup_recorded()

    def test_psql_failure_exits_1_without_pass(self):
        self.write_text("fail-psql", "")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("psql failed", done.stderr)
        self.assertNotIn("PASS", done.stdout)
        self.assertNotIn("moved", done.stdout)
        self.assert_cleanup_recorded()

    def test_non_numeric_count_exits_1_without_pass(self):
        self.write_text("bad-count", "")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("could not read", done.stderr)
        self.assertNotIn("PASS", done.stdout)
        self.assertNotIn("moved", done.stdout)
        self.assert_cleanup_recorded()

    def test_table_count_mismatch_exits_1(self):
        self.write_text("new-count-after", "24\n")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("27", done.stderr)
        self.assertIn("24", done.stderr)
        self.assertIn("mismatch", done.stderr)
        self.assert_cleanup_recorded()

    def test_delete_failure_exits_1_without_pass(self):
        self.write_text("fail-delete", "")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("could not delete", done.stderr)
        self.assertNotIn("PASS", done.stdout)
        self.assertNotIn("moved", done.stdout)

    def test_sigterm_runs_cleanup_trap(self):
        self.write_text("slow-exec", "")
        proc = subprocess.Popen(["bash", str(SCRIPT)], env=self.script_env(app="superset"),
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, start_new_session=True)
        try:
            deadline = time.time() + 10
            while time.time() < deadline:
                if "pg_dump" in (self.calls.read_text(encoding="utf-8")
                                 if self.calls.exists() else ""):
                    break
                time.sleep(0.05)
            else:
                self.fail("script never reached pg_dump")
            os.killpg(proc.pid, signal.SIGTERM)
            stdout, _stderr = proc.communicate(timeout=15)
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)
        self.assertNotEqual(proc.returncode, 0)
        self.assertNotIn("PASS", stdout)
        self.assert_cleanup_recorded("superset")

    def test_delete_wait_failure_on_error_path_reports_and_retries(self):
        self.write_text("fail-dump", "")
        self.write_text("fail-wait-delete", "")
        done = self.run_script(app="superset")
        self.assertEqual(done.returncode, 1)
        self.assertIn("pg_dump", done.stderr)
        self.assertIn("cleanup left scratch objects behind", done.stderr)
        self.assertNotIn("PASS", done.stdout)
        deletes = [call for call in self.calls_with("delete")
                   if "migrate-metadata-superset" in call and "pod" in call.split()]
        self.assertGreaterEqual(len(deletes), 2, self.recorded())

    def test_happy_path_both_apps(self):
        done = self.run_script()
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        self.assertIn("superset: moved 27 tables (superset-postgresql-0 -> superset-pg-rw)", done.stdout)
        self.assertIn("airflow: moved 27 tables (airflow-postgresql-0 -> airflow-pg-rw)", done.stdout)
        self.assertIn("migrate-metadata-db: PASS (superset=27 tables, airflow=27 tables)", done.stdout)
        self.assertIn("old PVC data-superset-postgresql-0 kept for 7 days", done.stdout)
        self.assertIn("old PVC data-airflow-postgresql-0 kept for 7 days", done.stdout)

        output = done.stdout + done.stderr
        calls_text = self.calls.read_text(encoding="utf-8")
        for old_pw, new_pw in PASSWORDS.values():
            for value in (old_pw, new_pw, b64(old_pw), b64(new_pw)):
                self.assertNotIn(value, output)
                self.assertNotIn(value, calls_text)

        docs = self.applied_docs()
        for doc in docs:
            self.assertNotIn("last-applied-configuration", json.dumps(doc))
        server_side = [call for call in self.recorded()
                       if "apply" in call.split() and "--server-side" in call.split()]
        self.assertEqual(len(server_side), 2, self.recorded())
        for call in server_side:
            self.assertIn("--field-manager=stardelt-scripts", call)
        pods = [doc for doc in docs if doc.get("kind") == "Pod"]
        secrets = [doc for doc in docs if doc.get("kind") == "Secret"]
        self.assertEqual({pod["metadata"]["name"] for pod in pods},
                         {"migrate-metadata-superset", "migrate-metadata-airflow"})
        self.assertEqual({secret["metadata"]["name"] for secret in secrets},
                         {"migrate-metadata-superset-creds", "migrate-metadata-airflow-creds"})
        for pod in pods:
            spec = pod["spec"]
            self.assertFalse(spec["automountServiceAccountToken"])
            self.assertEqual(spec["securityContext"], {
                "runAsNonRoot": True,
                "runAsUser": 999,
                "runAsGroup": 999,
                "fsGroup": 999,
                "seccompProfile": {"type": "RuntimeDefault"},
            })
            container = spec["containers"][0]
            self.assertEqual(container["image"], PINNED_IMAGE)
            self.assertIn("sleep", container["command"])
            self.assertTrue(container["securityContext"]["readOnlyRootFilesystem"])
            self.assertFalse(container["securityContext"]["allowPrivilegeEscalation"])
            self.assertIn("ALL", container["securityContext"]["capabilities"]["drop"])
            env = {entry["name"]: entry for entry in container["env"]}
            for name in ("PGPASSWORD_OLD", "PGPASSWORD_NEW"):
                self.assertIn("secretKeyRef", env[name]["valueFrom"])
                self.assertNotIn("value", env[name])
            self.assertEqual(env["PGPASSWORD_OLD"]["valueFrom"]["secretKeyRef"]["key"], "old")
            self.assertEqual(env["PGPASSWORD_NEW"]["valueFrom"]["secretKeyRef"]["key"], "new")
            app = pod["metadata"]["name"].split("-")[2]
            old_db = "postgres" if app == "airflow" else "superset"
            self.assertEqual(env["PGHOST_OLD"]["value"], app + "-postgresql")
            self.assertEqual(env["PGPORT_OLD"]["value"], "5432")
            self.assertEqual(env["PGUSER_OLD"]["value"], old_db)
            self.assertEqual(env["PGDATABASE_OLD"]["value"], old_db)
            self.assertEqual(env["PGHOST_NEW"]["value"], app + "-pg-rw")
            self.assertEqual(env["PGPORT_NEW"]["value"], "5432")
            self.assertEqual(env["PGUSER_NEW"]["value"], app)
            self.assertEqual(env["PGDATABASE_NEW"]["value"], app)
            self.assertEqual(container["volumeMounts"][0]["mountPath"], "/tmp")
            self.assertIn("emptyDir", spec["volumes"][0])
            serialized = json.dumps(pod)
            for old_pw, new_pw in PASSWORDS.values():
                for value in (old_pw, new_pw, b64(old_pw), b64(new_pw)):
                    self.assertNotIn(value, serialized)
        for secret in secrets:
            self.assertEqual(set(secret["data"]), {"old", "new"})
            app = secret["metadata"]["name"].split("-")[2]
            self.assertEqual(secret["data"]["old"], b64(PASSWORDS[app][0]))
            self.assertEqual(secret["data"]["new"], b64(PASSWORDS[app][1]))

        for app in ("superset", "airflow"):
            dump_calls = [call for call in self.recorded() if "pg_dump" in call and app in call]
            self.assertTrue(dump_calls, app)
            for flag in ("--format=custom", "--no-owner", "--no-privileges",
                         "-f /tmp/%s.dump" % app):
                self.assertIn(flag, dump_calls[0])
            restore_calls = [call for call in self.recorded() if "pg_restore" in call and app in call]
            self.assertTrue(restore_calls, app)
            for flag in ("--no-owner", "--no-privileges", "--exit-on-error",
                         "--single-transaction", "--dbname"):
                self.assertIn(flag, restore_calls[0])

        deletes = self.calls_with("delete")
        self.assert_cleanup_recorded("superset")
        self.assert_cleanup_recorded("airflow")
        for call in deletes:
            self.assertNotIn("statefulset", call)
            self.assertNotIn("pvc", call)
            self.assertNotIn("superset-postgresql-0", call)
            self.assertNotIn("airflow-postgresql-0", call)

    def test_makefile_keeps_app_default_for_other_targets(self):
        clean_env = dict(os.environ)
        clean_env.pop("APP", None)
        clean_env.pop("CONFIRM", None)
        dev_refresh = subprocess.run(["make", "-n", "dev-refresh"], cwd=REPO, env=clean_env,
                                     capture_output=True, text=True, timeout=30)
        self.assertEqual(dev_refresh.returncode, 0, dev_refresh.stderr)
        self.assertIn("for app in nova stardelt-operator", dev_refresh.stdout)

        default = subprocess.run(["make", "-n", "migrate-metadata-db"], cwd=REPO, env=clean_env,
                                 capture_output=True, text=True, timeout=30)
        self.assertEqual(default.returncode, 0, default.stderr)
        self.assertIn("NAMESPACE='stardelt' APP='all' CONFIRM='' bash scripts/migrate-metadata-db.sh",
                      default.stdout)

        one = subprocess.run(["make", "-n", "migrate-metadata-db", "APP=superset", "CONFIRM=yes"],
                             cwd=REPO, env=clean_env, capture_output=True, text=True, timeout=30)
        self.assertEqual(one.returncode, 0, one.stderr)
        self.assertIn("NAMESPACE='stardelt' APP='superset' CONFIRM='yes' bash scripts/migrate-metadata-db.sh",
                      one.stdout)

        env_raised = dict(clean_env, APP="airflow", CONFIRM="yes")
        from_env = subprocess.run(["make", "-n", "migrate-metadata-db"], cwd=REPO, env=env_raised,
                                  capture_output=True, text=True, timeout=30)
        self.assertEqual(from_env.returncode, 0, from_env.stderr)
        self.assertIn("NAMESPACE='stardelt' APP='airflow' CONFIRM='yes' bash scripts/migrate-metadata-db.sh",
                      from_env.stdout)


if __name__ == "__main__":
    unittest.main()
