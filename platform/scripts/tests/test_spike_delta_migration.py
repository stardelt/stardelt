"""Static and behavioural contract tests for the Delta migration spike (#3647).

The measurements themselves are made on the lab by `make spike-delta-migration`. These
tests cover what CI can prove without a cluster: the Makefile target, script syntax, the
seven D-line writers, redaction of secrets in a D line, measured SHA-256 counts in D7, the
non-zero/no-`cleanup=yes` behaviour when the cluster cannot be reached, the cleanup gate
and its trap retry, and the S3 SSL setting in every pod. Standard library only, like the
other tests here.
"""
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[2]
MAKEFILE = PLATFORM / "Makefile"
SCRIPT = PLATFORM / "scripts" / "spike-delta-migration.sh"
D_LINE_MARKER = 'python3 - "$tmp" "$trino_version" "$spark_version" "$SCRIPT_PATH" <<\'PY\'\n'


def d_line_program():
    text = SCRIPT.read_text()
    start = text.index(D_LINE_MARKER) + len(D_LINE_MARKER)
    end = text.index("\nPY\n", start)
    return text[start:end]


def bash_function(name):
    text = SCRIPT.read_text()
    start = text.index(f"{name}() {{")
    end = text.index("\n}\n", start) + 3
    return text[start:end]


class SpikeDeltaMigrationContract(unittest.TestCase):
    def test_the_make_target_exists_and_propagates_namespace(self):
        text = MAKEFILE.read_text()
        self.assertIn("\n.PHONY: spike-delta-migration\n", text)
        self.assertIn(
            "\nspike-delta-migration: _context ## Can Trino read a Delta table in place "
            "and iceberg-delta-lake snapshot it into Iceberg (#81)\n",
            text,
        )
        self.assertIn(
            "\n\t@NS=$(NAMESPACE) bash scripts/spike-delta-migration.sh\n", text
        )

    def test_the_script_is_executable_and_parses(self):
        self.assertTrue(SCRIPT.is_file(), f"{SCRIPT} does not exist")
        self.assertTrue(os.access(SCRIPT, os.X_OK), f"{SCRIPT} is not executable")
        result = subprocess.run(
            ["bash", "-n", str(SCRIPT)], capture_output=True, text=True, timeout=30
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "")

    def test_the_script_emits_seven_redacted_d_lines_after_cleanup(self):
        text = SCRIPT.read_text()
        self.assertIn("set -euo pipefail", text)
        self.assertIn("umask 077", text)
        self.assertIn("trap on_exit EXIT", text)
        self.assertIn(
            'for n, fn in (("D1", d1), ("D2", d2), ("D3", d3), ("D4", d4),\n'
            '              ("D5", d5), ("D6", d6), ("D7", d7)):',
            text,
        )
        self.assertIn("line = redact(fn())", text)
        self.assertIn('if w in line:', text)
        self.assertIn("for n in D1 D2 D3 D4 D5 D6 D7; do", text)
        self.assertIn('[ -s "$tmp/$n.txt" ] || die', text)
        self.assertIn("run_cleanup || {", text)
        self.assertIn("run_cleanup || die", text)
        self.assertTrue(text.rstrip().endswith('echo "cleanup=yes"'))

    def test_the_script_guards_pins_and_partial_feature_failures(self):
        text = SCRIPT.read_text()
        self.assertIn(
            "git diff --name-only origin/main -- helm-values/trino.yaml "
            "chart/files/spark-runtimes.json",
            text,
        )
        self.assertIn(".tables.three_versions != null", text)
        self.assertIn(".registered.three_versions != null", text)
        self.assertNotIn("(.tables | length) == 4", text)
        self.assertIn("if [ \"$rc\" = 0 ]; then CLEANUP_DONE=yes; fi", text)
        self.assertIn(
            'if not line.startswith(("s3.aws-access-key=", "s3.aws-secret-key="))',
            text,
        )

    def test_d_lines_redact_secrets_remove_partial_failures_and_report_measured_meta(self):
        sentinel = "SENTINEL_ACCESS_TOKEN_9f3c"
        table = {
            "location": "s3://lakehouse/warehouse/spike/three_versions",
            "versions": [0, 1, 2],
            "protocol": {"minReaderVersion": 1, "minWriterVersion": 2,
                         "readerFeatures": None, "writerFeatures": None},
            "configuration": {"delta.minReaderVersion": "1",
                              "delta.minWriterVersion": "2"},
            "deletionVectorInLog": False,
        }
        dv_table = dict(table, versions=[0, 1],
                        protocol={"minReaderVersion": 3, "minWriterVersion": 7,
                                  "readerFeatures": ["deletionVectors"],
                                  "writerFeatures": ["deletionVectors"]},
                        configuration={"delta.enableDeletionVectors": "true"},
                        deletionVectorInLog=True)
        feature_rows = {
            "three_versions_v0": [{"id": 1, "name": "alpha"},
                                  {"id": 2, "name": "beta"}],
            "three_versions_v1": [{"id": 1, "name": "alpha"},
                                  {"id": 2, "name": "beta"},
                                  {"id": 3, "name": "gamma"}],
            "three_versions_latest": [{"id": 1, "name": "alpha"},
                                      {"id": 2, "name": "beta2"},
                                      {"id": 3, "name": "gamma"}],
        }
        writer = {
            "spark_version": "4.1.4",
            "tables": {"three_versions": table, "column_mapping": table,
                       "deletion_vectors": dv_table, "liquid_clustering": table},
            "rows": feature_rows,
            "errors": {},
            "jars_sha256_verified": 5,
            "jars_sha256_total": 5,
        }
        register = {
            "registered": {"three_versions": {}, "deletion_vectors": {},
                           "liquid_clustering": {}},
            "errors": {"column_mapping": "RuntimeError: registration failed"},
            "jars_sha256_verified": 5,
            "jars_sha256_total": 5,
        }
        snapshot_table = {
            "imported_files_count": "4",
            "identifier": "warehouse.spike_delta_migration.three_versions",
            "location": "s3://lakehouse/warehouse/spike/iceberg/three_versions",
            "properties": {
                "snapshot_source": "delta",
                "original_location": table["location"],
                "schema.name-mapping.default": '[{"field-id":1,"names":["id"]}]',
            },
            "snapshots": [{"id": "1"}, {"id": "2"}, {"id": "3"}],
        }
        snapshot = {
            "spark_version": "4.1.4",
            "tables": {"three_versions": snapshot_table,
                       "liquid_clustering": dict(snapshot_table, snapshots=[{}, {}])},
            "errors": {
                "column_mapping": "Unsupported Delta protocol (2,7)",
                "deletion_vectors": "Unsupported Delta protocol (3,7)",
            },
            "jars_sha256_verified": 6,
            "jars_sha256_total": 6,
        }
        latest = [[1, "alpha"], [2, "beta2"], [3, "gamma"]]
        qa = [
            {"label": "d1_show", "rows": [["default", "column_mapping"],
                                          ["default", "deletion_vectors"],
                                          ["default", "liquid_clustering"],
                                          ["default", "three_versions"]]},
            {"label": "d1_latest", "columns": ["id", "name"], "rows": latest},
            {"label": "d1_v1", "columns": ["id", "name"],
             "rows": [[1, "alpha"], [2, "beta"], [3, "gamma"]]},
            {"label": "d2_insert", "error": {
                "errorName": "PERMISSION_DENIED",
                "message": "Access Denied: Cannot insert into table "
                           "default.three_versions token=%s password=hunter2" % sentinel}},
            {"label": "d2_create", "error": {
                "errorName": "PERMISSION_DENIED",
                "message": "Access Denied: Cannot create table default.spike_new"}},
            {"label": "d2_delete", "error": {
                "errorName": "PERMISSION_DENIED",
                "message": "Access Denied: Cannot delete from table default.three_versions"}},
            {"label": "d2_register", "error": {
                "errorName": "PERMISSION_DENIED",
                "message": "Access Denied: Cannot execute procedure system.register_table"}},
            {"label": "d3_column_mapping", "columns": ["id", "label"],
             "rows": [[1, "alpha"], [2, "beta"]]},
            {"label": "d3_deletion_vectors", "columns": ["id", "name"],
             "rows": [[1, "alpha"], [3, "gamma"]]},
            {"label": "d3_liquid_clustering", "columns": ["id", "name"],
             "rows": [[1, "alpha"], [2, "beta"]]},
            {"label": "d5_show", "rows": [["spike_delta_migration", "liquid_clustering"],
                                          ["spike_delta_migration", "three_versions"]]},
            {"label": "d5_latest", "columns": ["id", "name"], "rows": latest},
            {"label": "d5_snapshots", "columns": ["snapshot_id", "committed_at"],
             "rows": [["111", "t1"], ["222", "t2"], ["333", "t3"]]},
            {"label": "d5_history", "columns": ["made_current_at", "snapshot_id"],
             "rows": [["t1", "111"], ["t2", "222"], ["t3", "333"]]},
            {"label": "d5_expire_call", "error": {
                "errorName": "PROCEDURE_NOT_FOUND",
                "message": "Procedure not registered: system.expire_snapshots"}},
            {"label": "d5_expire_zero", "error": {
                "errorName": "INVALID_PROCEDURE_ARGUMENT",
                "message": "Retention specified (0.00s) is shorter than the minimum "
                           "retention configured in the system (7.00d)"}},
            {"label": "d5_expire_retain", "columns": [], "rows": []},
            {"label": "d5_snapshots_after", "columns": ["snapshot_id"],
             "rows": [["111"], ["222"], ["333"]]},
            {"label": "d5_vended_latest", "error": {
                "errorName": "ICEBERG_CANNOT_OPEN_SPLIT",
                "message": "S3 403 while opening split"}},
        ]
        qb = [{"label": "d5_time_travel", "columns": ["id", "name"],
               "rows": [[1, "alpha"], [2, "beta"]]}]
        qc = [
            {"label": "d6_insert", "columns": ["rows"], "rows": [[1]]},
            {"label": "d6_iceberg_latest", "columns": ["id", "name"],
             "rows": latest + [[4, "delta"]]},
            {"label": "d6_delta_latest", "columns": ["id", "name"], "rows": latest},
        ]
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            for name, obj in (("writer-result.json", writer),
                              ("register-result.json", register),
                              ("snapshot-result.json", snapshot),
                              ("qa.json", qa), ("qb.json", qb), ("qc.json", qc),
                              ("token.json", {"access_token": sentinel,
                                              "refresh_token": "SENTINEL_REFRESH_XYZ",
                                              "id_token": "SENTINEL_ID_XYZ"})):
                (tmp / name).write_text(json.dumps(obj))
            for name, value in (("lk-auth", f"Authorization: Bearer {sentinel}\n"),
                                ("s3-access-key", "SENTINEL_S3_ACCESS"),
                                ("s3-secret-key", "SENTINEL_S3_SECRET"),
                                ("client-id", "SENTINEL_CLIENT_ID"),
                                ("client-secret", "SENTINEL_CLIENT_SECRET"),
                                ("s3-before.txt", "log_files=3 max_version=2\n"),
                                ("s3-after.txt", "log_files=3 max_version=2\n")):
                (tmp / name).write_text(value)
            result = subprocess.run(
                [sys.executable, "-c", d_line_program(), str(tmp), "484",
                 "4.1.4", str(SCRIPT)],
                capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            lines = {}
            for n in ("D1", "D2", "D3", "D4", "D5", "D6", "D7"):
                raw = (tmp / f"{n}.txt").read_text()
                self.assertTrue(raw.endswith("\n"), n)
                line = raw.rstrip("\n")
                self.assertTrue(line.startswith(f"{n}: "), line)
                self.assertNotIn("\n", line)
                self.assertNotIn("\r", line)
                self.assertNotIn(sentinel, line)
                self.assertNotIn("SENTINEL_", line)
                self.assertNotIn("hunter2", line)
                lines[n] = line
            self.assertIn("[redacted]", lines["D2"])
            self.assertIn("column_mapping=not_registered(", lines["D3"])
            self.assertIn("protocol=1,2", lines["D3"])
            self.assertIn("protocol=3,7", lines["D3"])
            self.assertIn('reader_features=["deletionVectors"]', lines["D3"])
            self.assertIn('configuration={"delta.enableDeletionVectors":"true"}',
                          lines["D3"])
            self.assertIn("deletion_vector_in_log=true", lines["D3"])
            self.assertIn("versions=[0,1]", lines["D3"])
            self.assertIn("protocol=1,2", lines["D4"])
            self.assertIn("registration=not_registered(RuntimeError: registration failed)",
                          lines["D4"])
            self.assertIn("time_travel_matches=delta_v0", lines["D5"])
            self.assertIn("snapshots_unchanged=true", lines["D5"])
            self.assertIn("source_version_unchanged=true", lines["D6"])
            self.assertIn("source_rows_unchanged=true", lines["D6"])
            self.assertIn("diverges=true", lines["D6"])
            self.assertIn("spark=4.1.4", lines["D7"])
            self.assertIn("iceberg_delta_lake=1.12.0", lines["D7"])
            self.assertIn("delta_spark=4.3.1", lines["D7"])
            self.assertIn("delta_standalone=0.6.0", lines["D7"])
            self.assertIn("delta_storage=2.2.0", lines["D7"])
            self.assertIn("hive_metastore=3.1.3", lines["D7"])
            self.assertIn("trino=484", lines["D7"])
            self.assertIn("jars_sha256_verified=16/16", lines["D7"])
            self.assertNotIn("jars_sha256_checked", lines["D7"])
            decls = re.findall(
                r'(?m)^\s*fetch\s+(\S+\.jar)\s+([0-9a-fA-F]+)(?:\s+\S+)?\s*$',
                SCRIPT.read_text(),
            )
            self.assertEqual(len(decls), 11)
            for path, sha in decls:
                self.assertRegex(sha, r"^[0-9a-f]{64}$")
                version = path.split("/")[-2]
                self.assertIn(version, lines["D7"])

            short = tmp / "short"
            short.mkdir()
            for f in tmp.iterdir():
                if f.is_file():
                    shutil.copy(f, short / f.name)
            for name in ("D1.txt", "D2.txt", "D3.txt", "D4.txt", "D5.txt", "D6.txt", "D7.txt"):
                (short / name).unlink()
            bad_writer = dict(writer, jars_sha256_verified=1)
            bad_register = dict(register, jars_sha256_verified=0)
            bad_snapshot = dict(snapshot, jars_sha256_verified=5)
            (short / "writer-result.json").write_text(json.dumps(bad_writer))
            (short / "register-result.json").write_text(json.dumps(bad_register))
            (short / "snapshot-result.json").write_text(json.dumps(bad_snapshot))
            short_result = subprocess.run(
                [sys.executable, "-c", d_line_program(), str(short), "484",
                 "4.1.4", str(SCRIPT)],
                capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(short_result.returncode, 0, short_result.stderr)
            short_d7 = (short / "D7.txt").read_text().rstrip("\n")
            self.assertIn("jars_sha256_verified=6/16", short_d7)
            self.assertNotIn("jars_sha256_verified=16/16", short_d7)

    def test_redact_file_removes_sentinel_secrets_from_pod_log(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            for name, value in (
                ("s3-access-key", "SENTINEL_S3_ACCESS"),
                ("s3-secret-key", "SENTINEL_S3_SECRET"),
                ("client-id", "SENTINEL_CLIENT_ID"),
                ("client-secret", "SENTINEL_CLIENT_SECRET"),
                ("token.json", json.dumps({"access_token": "SENTINEL_ACCESS_TOKEN"})),
                ("lk-auth", "Authorization: Bearer SENTINEL_LK_TOKEN\n"),
            ):
                (tmp / name).write_text(value)
            podlog = root / "pod.log"
            podlog.write_text(
                "token=SENTINEL_ACCESS_TOKEN key=SENTINEL_S3_SECRET "
                "id=SENTINEL_CLIENT_ID auth=SENTINEL_LK_TOKEN password=hunter2\n"
            )
            harness = root / "redact.sh"
            harness.write_text(
                "set -euo pipefail\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                + bash_function("redact_file") + "\n"
                + f"redact_file {shlex.quote(str(podlog))} 20\n"
            )
            result = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True, timeout=30
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, "")
            self.assertIn("[redacted]", result.stderr)
            for word in ("SENTINEL_", "hunter2"):
                self.assertNotIn(word, result.stderr)

    def test_snapshot_pod_derives_s3_ssl_from_endpoint(self):
        text = SCRIPT.read_text()
        self.assertEqual(
            text.count('case "$S3_ENDPOINT" in https://*) ssl=true ;; esac'), 2
        )
        self.assertIn(
            'ssl = "true" if s3_endpoint.startswith("https://") else "false"', text
        )
        self.assertIn('"fs.s3a.connection.ssl.enabled": ssl,', text)
        self.assertNotIn('"fs.s3a.connection.ssl.enabled": "false"', text)

    def test_cleanup_gate_and_trap_retry_when_verification_fails(self):
        tail_marker = (
            'for n in D1 D2 D3 D4 D5 D6 D7; do\n'
            '  [ -s "$tmp/$n.txt" ] || die "measurement line $n was not produced"\n'
            'done\n'
        )
        text = SCRIPT.read_text()
        tail = text[text.index(tail_marker):]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fakebin = root / "bin"
            work = root / "work"
            fakebin.mkdir()
            work.mkdir()
            kubectl = fakebin / "kubectl"
            kubectl.write_text("#!/usr/bin/env bash\nexit 0\n")
            kubectl.chmod(kubectl.stat().st_mode | stat.S_IXUSR)
            for n in ("D1", "D2", "D3", "D4", "D5", "D6", "D7"):
                (work / f"{n}.txt").write_text(f"{n}: stub\n")
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "NAME=spike-delta-migration\n"
                "NS=stardelt\n"
                "SCRATCH_NS=spike-delta-migration\n"
                "NETPOL=spike-delta-migration-lakekeeper\n"
                "CLEANUP_TIMEOUT=1\n"
                "CLEANUP_DONE=no\n"
                "LK_NS_CREATED=no\n"
                "S3_PREFIX_EMPTY=no\n"
                "NETPOL_CREATED=yes\n"
                "NS_CREATED=no\n"
                f"tmp={shlex.quote(str(work))}\n"
                'log() { echo "$NAME: $*" >&2; }\n'
                'die() { echo "$NAME: ERROR $*" >&2; exit 1; }\n'
                + bash_function("pf_stop") + "\n"
                + bash_function("run_cleanup") + "\n"
                + bash_function("on_exit") + "\n"
                + "trap on_exit EXIT\n"
                + "trap 'exit 130' INT\n"
                + "trap 'exit 143' TERM\n"
                + tail
            )
            env = dict(os.environ)
            env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
            result = subprocess.run(
                ["bash", str(harness)], env=env,
                capture_output=True, text=True, timeout=60,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("cleanup=yes", result.stdout + result.stderr)
            self.assertIn(
                "cleanup networkpolicy=spike-delta-migration-lakekeeper failed",
                result.stderr,
            )
            self.assertIn(
                "cleanup did not verify every scratch resource gone; retrying once",
                result.stderr,
            )
            self.assertIn(
                "retrying cleanup after a partial failure", result.stderr
            )

    def test_unreachable_cluster_exits_nonzero_without_cleanup_yes(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fakebin = root / "bin"
            scratch = root / "scratch"
            fakebin.mkdir()
            scratch.mkdir()
            shims = {
                "git": """#!/usr/bin/env bash
case "${1-}" in
  rev-parse) echo .git ;;
  fetch) exit 0 ;;
  rev-list) echo 0 ;;
  diff) exit 0 ;;
  *) exit 2 ;;
esac
""",
                "kubectl": """#!/usr/bin/env bash
echo 'Error from server (NotFound): namespaces "stardelt" not found' >&2
exit 1
""",
                "curl": "#!/usr/bin/env bash\nexit 0\n",
                "jq": "#!/usr/bin/env bash\nexit 0\n",
                "base64": "#!/usr/bin/env bash\nexit 0\n",
            }
            for name, body in shims.items():
                path = fakebin / name
                path.write_text(body)
                path.chmod(path.stat().st_mode | stat.S_IXUSR)
            env = dict(os.environ)
            for key in ("NS", "NAMESPACE", "SCRATCH_NS", "SCRATCH_PREFIX", "ICEBERG_NS"):
                env.pop(key, None)
            env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
            env["TMPDIR"] = str(scratch)
            result = subprocess.run(
                [str(SCRIPT)], cwd=PLATFORM, env=env,
                capture_output=True, text=True, timeout=60,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("cleanup=yes", result.stdout + result.stderr)
            self.assertIn("cannot reach cluster or read namespace stardelt", result.stderr)
            self.assertEqual(list(scratch.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
