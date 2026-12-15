"""Static and behavioural contract tests for the Delta migration spike (#3647).

The measurements themselves are made on the lab by `make spike-delta-migration`. These
tests cover what CI can prove without a cluster: the Makefile target, script syntax, the
seven D-line writers, redaction of secrets in a D line, measured SHA-256 counts in D7, the
non-zero/no-`cleanup=yes` behaviour when the cluster cannot be reached, the cleanup gate
and its trap retry, and the S3 SSL setting in every pod. Standard library only, like the
other tests here.
"""
import base64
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


def embedded_python(marker):
    text = SCRIPT.read_text()
    start = text.index(marker) + len(marker)
    end = text.index("\nPY\n", start)
    return text[start:end]


def redactor_source():
    return embedded_python('cat > "$tmp/redact.py" <<\'PY\'\n')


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
import base64, json, os, socket, sys

args = sys.argv[1:]
with open(os.environ["FAKE_CALLS"], "a") as f:
    f.write(" ".join(args) + "\\n")

if "port-forward" in args:
    mapping = next((a for a in args if ":" in a), "0:0")
    port = int(mapping.split(":")[0])
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", port))
    srv.listen(16)
    while True:
        conn, _ = srv.accept()
        conn.close()

verb = next((v for v in ("get", "delete", "create", "replace", "rollout") if v in args), None)
if verb is None:
    sys.exit(0)
vi = args.index(verb)

def state_path(kind, name):
    sd = os.environ.get("FAKE_STATE_DIR")
    return os.path.join(sd, kind + "-" + name) if sd else None

def state_exists(kind, name):
    p = state_path(kind, name)
    return bool(p and os.path.exists(p))

def state_label(kind, name):
    p = state_path(kind, name)
    if not p or not os.path.exists(p):
        return ""
    try:
        obj = json.load(open(p))
        return (obj.get("metadata") or {}).get("labels", {}).get(
            "stardelt.io/spike", "")
    except Exception:
        return ""

def record_state(kind, name, body):
    p = state_path(kind, name)
    if p:
        open(p, "w").write(body)

def drop_state(kind, name):
    p = state_path(kind, name)
    if p and os.path.exists(p):
        os.unlink(p)

if verb == "create":
    rest = args[vi + 1:]
    if "secret" in rest and "generic" in rest and "--dry-run=client" in rest:
        name = rest[rest.index("generic") + 1]
        data = {}
        for a in rest:
            if a.startswith("--from-file="):
                spec = a.split("=", 1)[1]
                key, sep, path = spec.partition("=")
                if not sep:
                    path = key; key = os.path.basename(path)
                data[key] = base64.b64encode(open(path, "rb").read()).decode()
        print(json.dumps({"apiVersion": "v1", "kind": "Secret",
                          "metadata": {"name": name}, "type": "Opaque",
                          "data": data}))
        sys.exit(0)
    if "-f" in rest:
        path = rest[rest.index("-f") + 1]
        if path == "-":
            body = sys.stdin.read()
            target = os.environ.get("FAKE_CREATED_SECRET")
            if target:
                open(target, "w").write(body)
            sys.exit(0)
        body = open(path).read()
        try:
            obj = json.loads(body)
        except Exception:
            obj = {}
        kind = obj.get("kind", "")
        name = (obj.get("metadata") or {}).get("name", "")
        if kind in ("Namespace", "NetworkPolicy"):
            record_state(kind.lower(), name, body)
        if os.environ.get("FAKE_CREATE_FAIL_KIND") == kind:
            sys.stderr.write("simulated create failure after writing %s/%s\\n"
                             % (kind, name))
            sys.exit(1)
        sys.exit(0)
    sys.exit(0)
if verb == "replace":
    if os.environ.get("FAKE_REPLACE_FAIL") == "1":
        sys.exit(1)
    rest = args[vi + 1:]
    if "-f" in rest and rest[rest.index("-f") + 1] == "-":
        body = sys.stdin.read()
        target = os.environ.get("FAKE_REPLACED_SECRET")
        if target:
            open(target, "w").write(body)
    sys.exit(0)
if verb == "delete":
    rest = args[vi + 1:]
    pos = []
    i = 0
    while i < len(rest):
        a = rest[i]
        if a in ("-n", "--namespace", "-l", "--selector", "-f"):
            i += 2
        elif a.startswith("-"):
            i += 1
        else:
            pos.append(a)
            i += 1
    dkind = pos[0].split(".")[0] if pos else ""
    dname = pos[1] if len(pos) > 1 else ""
    if dkind in ("namespace", "networkpolicy"):
        if os.environ.get("FAKE_DELETE_FAIL_ONCE_KIND") == dkind:
            sd = os.environ.get("FAKE_STATE_DIR")
            flag = os.path.join(sd, "delete-failed-" + dkind) if sd else ""
            if flag and not os.path.exists(flag):
                open(flag, "w").write("1")
                sys.stderr.write("simulated delete failure after %s/%s\\n"
                                 % (dkind, dname))
                sys.exit(1)
        drop_state(dkind, dname)
    sys.exit(0)
if verb != "get":
    sys.exit(0)
rest = args[vi + 1:]
out_mode = None
pos = []
selected = False
i = 0
while i < len(rest):
    a = rest[i]
    if a in ("-o", "--output"):
        out_mode = rest[i + 1] if i + 1 < len(rest) else None
        i += 2
    elif a in ("-n", "--namespace", "-l", "--selector"):
        if a in ("-l", "--selector"):
            selected = True
        i += 2
    elif a.startswith("-"):
        i += 1
    else:
        pos.append(a)
        i += 1
kind = pos[0].split(".")[0] if pos else ""
name = pos[1] if len(pos) > 1 else ""

if kind == "namespace":
    scratch = os.environ.get("FAKE_SCRATCH_NS", "spike-delta-migration")
    exists = (state_exists("namespace", scratch)
              or os.environ.get("FAKE_SCRATCH_NS_EXISTS") == "1")
    if selected:
        if exists:
            print(scratch)
        sys.exit(0)
    if name == scratch:
        if exists:
            if out_mode and "jsonpath" in out_mode:
                owner = os.environ.get("FAKE_NAMESPACE_OWNER")
                if not owner:
                    owner = state_label("namespace", scratch)
                print(owner)
            sys.exit(0)
        sys.stderr.write('Error from server (NotFound): namespaces "%s" not found\\n' % name)
        sys.exit(1)
    if name == "stardelt":
        sys.exit(0)
    sys.exit(0)

if kind == "networkpolicy":
    shim_name = os.environ.get("FAKE_NETPOL_SHIM", "spike-delta-migration-lakekeeper")
    exists = (state_exists("networkpolicy", shim_name)
              or os.environ.get("FAKE_NETPOL_EXISTS") == "1")
    if selected:
        if exists:
            print(shim_name)
        sys.exit(0)
    if name == shim_name:
        if exists:
            if out_mode and "jsonpath" in out_mode:
                owner = os.environ.get("FAKE_NETPOL_OWNER")
                if owner is None:
                    owner = state_label("networkpolicy", shim_name)
                print(owner)
            elif out_mode == "json":
                print("{}")
            sys.exit(0)
        sys.exit(1)
    if name == "lakekeeper-ingress":
        if os.environ.get("FAKE_NETPOL_INGRESS_DRIFT") == "1":
            selector = {"matchLabels": {"app.kubernetes.io/name": "lakekeeper"}}
        else:
            selector = {"matchLabels": {
                "app.kubernetes.io/name": "lakekeeper",
                "app.kubernetes.io/component": "catalog"}}
        print(json.dumps({"spec": {"podSelector": selector}}))
        sys.exit(0)
    sys.exit(1)

def b64(value):
    return base64.b64encode(value.encode()).decode()

if kind == "secret" and name == "stardelt-s3-creds":
    print(json.dumps({"data": {
        "access-key": b64("FAKEACCESS"),
        "secret-key": b64("FAKESECRET"),
        "bucket": b64("lakehouse"),
        "endpoint": b64("http://127.0.0.1:8333"),
        "region": b64("us-east-1"),
    }}))
    sys.exit(0)
if kind == "secret" and name == "svc-catalog-bootstrap":
    print(json.dumps({"data": {
        "client-id": b64("fake-client-id"),
        "client-secret": b64("fake-client-secret"),
    }}))
    sys.exit(0)
if kind == "configmap" and name == "stardelt-identity":
    print(json.dumps({"data": {
        "tokenEndpoint": "http://127.0.0.1:9/token",
        "issuerUrl": "http://127.0.0.1:9/realms/fake",
    }}))
    sys.exit(0)
if kind == "secret" and name == "ghcr-creds":
    print(json.dumps({"type": "kubernetes.io/dockerconfigjson",
                      "data": {".dockerconfigjson": b64("{}")}}))
    sys.exit(0)
if kind == "service" and name == "seaweedfs-s3":
    print(json.dumps({"spec": {"ports": [{"port": 8333}]}}))
    sys.exit(0)
if kind == "service" and name == "lakekeeper":
    print(json.dumps({"spec": {"ports": [{"port": 8181}]}}))
    sys.exit(0)
sys.stderr.write("fake kubectl: unsupported get %s/%s\\n" % (kind, name))
sys.exit(2)
"""

CURL_SHIM = """#!/usr/bin/env python3
import json, os, sys

args = sys.argv[1:]
with open(os.environ["FAKE_CURL_CALLS"], "a") as f:
    f.write(json.dumps(args) + "\\n")
url = next((a for a in args if a.startswith(("http://", "https://"))), args[-1])
mode = os.environ.get("FAKE_CURL_MODE", "empty")
method = args[args.index("-X") + 1] if "-X" in args else "GET"
out = None
has_w = False
i = 0
while i < len(args):
    if args[i] == "-o" and i + 1 < len(args):
        out = args[i + 1]
        i += 2
    elif args[i] == "-w":
        has_w = True
        i += 1
    else:
        i += 1

def emit(body, code):
    if out:
        open(out, "w").write(body)
    if has_w:
        sys.stdout.write(code)

if "list-type=2" in url:
    if mode == "prefix_nonempty":
        sys.stdout.write(
            '<?xml version="1.0"?><ListBucketResult><Contents><Key>'
            'warehouse/one</Key></Contents></ListBucketResult>')
    else:
        sys.stdout.write('<?xml version="1.0"?><ListBucketResult/>')
    sys.exit(0)
if "/token" in url:
    if out:
        open(out, "w").write(json.dumps({"access_token": "fake-access-token"}))
    sys.exit(0)
if "/catalog/v1/config" in url:
    emit(json.dumps({"defaults": {"prefix": "warehouse-prefix"}}), "200")
    sys.exit(0)
if "/catalog/v1/" in url:
    state_path = os.environ["FAKE_CURL_CALLS"] + ".iceberg"
    if mode == "iceberg_exists":
        emit(json.dumps({"namespace": ["spike_delta_migration"],
                         "properties": {}}), "200")
        sys.exit(0)
    if mode == "iceberg_owned_create_fail":
        if method == "GET" and url.endswith("/namespaces/spike_delta_migration"):
            if os.path.exists(state_path):
                emit(json.dumps({"error": {"message": "not found"}}), "404")
            else:
                emit(json.dumps({
                    "namespace": ["spike_delta_migration"],
                    "properties": {"stardelt.io/spike": "delta-migration"}}), "200")
            sys.exit(0)
        if method == "DELETE":
            if "/tables/" not in url:
                open(state_path, "w").write("deleted")
            emit("{}", "204")
            sys.exit(0)
        if method == "POST" and url.rstrip("/").endswith("/namespaces"):
            emit(json.dumps({"error": {"message": "simulated create failure"}}), "500")
            sys.exit(0)
    if mode in ("iceberg_owned_ok", "iceberg_create_fail_after_write"):
        if method == "GET" and url.endswith("/namespaces/spike_delta_migration"):
            if os.path.exists(state_path):
                emit(json.dumps({
                    "namespace": ["spike_delta_migration"],
                    "properties": {"stardelt.io/spike": "delta-migration"}}), "200")
            else:
                emit(json.dumps({"error": {"message": "not found"}}), "404")
            sys.exit(0)
        if method == "DELETE":
            if "/tables/" not in url and os.path.exists(state_path):
                os.unlink(state_path)
            emit("{}", "204")
            sys.exit(0)
        if method == "POST" and url.rstrip("/").endswith("/namespaces"):
            open(state_path, "w").write("exists")
            if mode == "iceberg_create_fail_after_write":
                emit(json.dumps({"error": {"message": "simulated failure after write"}}), "500")
            else:
                emit(json.dumps({"namespace": ["spike_delta_migration"]}), "201")
            sys.exit(0)
    if mode == "iceberg_leftover_recovery_fail":
        if method == "GET" and url.endswith("/namespaces/spike_delta_migration"):
            if os.path.exists(state_path):
                emit(json.dumps({"error": {"message": "not found"}}), "404")
            else:
                emit(json.dumps({
                    "namespace": ["spike_delta_migration"],
                    "properties": {"stardelt.io/spike": "delta-migration"}}), "200")
            sys.exit(0)
        if method == "DELETE":
            if "/tables/" not in url:
                fail_flag = state_path + ".nsfail"
                if not os.path.exists(fail_flag):
                    open(fail_flag, "w").write("1")
                    emit(json.dumps({"error": {"message":
                                               "simulated namespace delete failure"}}),
                         "500")
                    sys.exit(0)
                open(state_path, "w").write("deleted")
            emit("{}", "204")
            sys.exit(0)
    emit(json.dumps({"error": {"message": "not found"}}), "404")
    sys.exit(0)
emit("{}", "200")
"""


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
        self.assertIn("trap - EXIT\n  trap '' INT TERM", text)
        self.assertNotIn("trap - EXIT INT TERM", text)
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
        delta_licences = {
            "delta-spark_2.13-4.3.1.jar": ["Apache-2.0"],
            "delta-storage-4.3.1.jar": ["Apache-2.0"],
            "delta-kernel-api-4.3.1.jar": ["Apache-2.0"],
            "delta-kernel-defaults-4.3.1.jar": ["Apache-2.0"],
            "delta-kernel-unitycatalog-4.3.1.jar": ["Apache-2.0"],
        }
        snapshot_licences = {
            "iceberg-delta-lake-1.12.0.jar": [
                "The Apache Software License, Version 2.0"],
            "delta-standalone_2.13-0.6.0.jar": ["Apache-2.0"],
            "delta-storage-2.2.0.jar": ["Apache-2.0"],
            "scala-collection-compat_2.13-2.4.3.jar": ["Apache-2.0"],
            "shapeless_2.13-2.3.4.jar": ["Apache 2"],
            "scala-parallel-collections_2.13-1.0.4.jar": ["Apache-2.0"],
        }
        writer = {
            "spark_version": "4.1.4",
            "tables": {"three_versions": table, "column_mapping": table,
                       "deletion_vectors": dv_table, "liquid_clustering": table},
            "rows": feature_rows,
            "errors": {},
            "licences": delta_licences,
            "jars_sha256_verified": 5,
            "jars_sha256_total": 5,
        }
        register = {
            "registered": {"three_versions": {}, "deletion_vectors": {},
                           "liquid_clustering": {}},
            "errors": {"column_mapping": "RuntimeError: registration failed"},
            "licences": delta_licences,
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
            "licences": snapshot_licences,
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
            {"label": "d5_vended_latest", "error": {
                "errorName": "ICEBERG_CANNOT_OPEN_SPLIT",
                "message": "S3 401 Unauthorized while opening split "
                           '{"oauth2.token":"UNLISTED_TOKEN_VALUE_XYZ"}',
                "causes": ["S3Exception: underlying S3 denied",
                           "401 Unauthorized"]}},
        ]
        qb = [{"label": "d5_time_travel", "columns": ["id", "name"],
               "rows": [[1, "alpha"], [2, "beta"]]}]
        qc = [
            {"label": "d6_insert", "columns": ["rows"], "rows": [[1]]},
            {"label": "d6_iceberg_latest", "columns": ["id", "name"],
             "rows": latest + [[4, "delta"]]},
            {"label": "d6_delta_latest", "columns": ["id", "name"], "rows": latest},
        ]
        qd = [
            {"label": "d5_snapshots_before_expire", "columns": ["snapshot_id"],
             "rows": [["111"], ["222"], ["333"], ["444"]]},
            {"label": "d5_expire_call", "error": {
                "errorName": "PROCEDURE_NOT_FOUND",
                "message": "Procedure not registered: system.expire_snapshots"}},
            {"label": "d5_expire_zero", "error": {
                "errorName": "INVALID_PROCEDURE_ARGUMENT",
                "message": "Retention specified (0.00s) is shorter than the minimum "
                           "retention configured in the system (7.00d)"}},
            {"label": "d5_expire_retain", "columns": [], "rows": []},
            {"label": "d5_snapshots_after", "columns": ["snapshot_id"],
             "rows": [["111"], ["222"], ["333"], ["444"]]},
        ]
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            for name, obj in (("writer-result.json", writer),
                              ("register-result.json", register),
                              ("snapshot-result.json", snapshot),
                              ("qa.json", qa), ("qb.json", qb), ("qc.json", qc),
                              ("qd.json", qd),
                              ("token.json", {"access_token": sentinel,
                                              "refresh_token": "SENTINEL_REFRESH_XYZ",
                                              "id_token": "SENTINEL_ID_XYZ"})):
                (tmp / name).write_text(json.dumps(obj))
            (tmp / "redact.py").write_text(redactor_source())
            (tmp / "token-expires-in").write_text("300\n")
            for name, value in (("lk-auth", f"Authorization: Bearer {sentinel}\n"),
                                ("s3-access-key", "SENTINEL_S3_ACCESS"),
                                ("s3-secret-key", "SENTINEL_S3_SECRET"),
                                ("client-id", "SENTINEL_CLIENT_ID"),
                                ("client-secret", "SENTINEL_CLIENT_SECRET"),
                                ("minted-tokens", "SENTINEL_PREVIOUS_TOKEN\n"),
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
                self.assertNotIn("UNLISTED_", line)
                lines[n] = line
            self.assertIn("[redacted]", lines["D2"])
            self.assertIn("platform_vended_catalog=refused(", lines["D5"])
            self.assertIn("401 Unauthorized", lines["D5"])
            self.assertIn(
                "causes: S3Exception: underlying S3 denied | 401 Unauthorized",
                lines["D5"],
            )
            self.assertIn("[redacted]", lines["D5"])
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
            self.assertNotIn("iceberg=1.12.0", lines["D7"])
            self.assertIn("delta_spark=4.3.1", lines["D7"])
            self.assertIn("delta_standalone=0.6.0", lines["D7"])
            self.assertIn("delta_storage=2.2.0", lines["D7"])
            self.assertIn("hive_metastore=3.1.3", lines["D7"])
            self.assertIn("trino=484", lines["D7"])
            self.assertIn("token_expires_in=300", lines["D7"])
            self.assertIn("licences_declared=Apache-2.0", lines["D7"])
            self.assertNotIn("(Apache-2.0)", lines["D7"])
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
            self.assertNotEqual(short_result.returncode, 0)
            self.assertIn("jar SHA-256 verification incomplete: 6/16",
                          short_result.stderr)
            for n in ("D1", "D2", "D3", "D4", "D5", "D6", "D7"):
                self.assertFalse((short / f"{n}.txt").exists(),
                                 f"{n}.txt must not be written on partial verification")

            changed = tmp / "changed"
            changed.mkdir()
            for f in tmp.iterdir():
                if f.is_file():
                    shutil.copy(f, changed / f.name)
            for n in ("D1.txt", "D2.txt", "D3.txt", "D4.txt", "D5.txt", "D6.txt", "D7.txt"):
                (changed / n).unlink()
            changed_qd = []
            for entry in qd:
                entry = dict(entry)
                if entry.get("label") == "d5_snapshots_after":
                    entry["rows"] = [["111"], ["222"], ["333"], ["999"]]
                changed_qd.append(entry)
            (changed / "qd.json").write_text(json.dumps(changed_qd))
            changed_result = subprocess.run(
                [sys.executable, "-c", d_line_program(), str(changed), "484",
                 "4.1.4", str(SCRIPT)],
                capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(changed_result.returncode, 0, changed_result.stderr)
            changed_d5 = (changed / "D5.txt").read_text()
            self.assertIn("snapshots_after=4; snapshots_unchanged=false", changed_d5)

            licenced = tmp / "licenced"
            licenced.mkdir()
            for f in tmp.iterdir():
                if f.is_file():
                    shutil.copy(f, licenced / f.name)
            for n in ("D1.txt", "D2.txt", "D3.txt", "D4.txt", "D5.txt",
                      "D6.txt", "D7.txt"):
                (licenced / n).unlink()
            mit_snapshot = json.loads(json.dumps(snapshot))
            mit_snapshot["licences"]["shapeless_2.13-2.3.4.jar"] = ["MIT"]
            (licenced / "snapshot-result.json").write_text(
                json.dumps(mit_snapshot))
            licenced_result = subprocess.run(
                [sys.executable, "-c", d_line_program(), str(licenced), "484",
                 "4.1.4", str(SCRIPT)],
                capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(licenced_result.returncode, 0, licenced_result.stderr)
            self.assertIn("licences_declared=Apache-2.0,MIT",
                          (licenced / "D7.txt").read_text())

            no_licence = tmp / "no-licence"
            no_licence.mkdir()
            for f in tmp.iterdir():
                if f.is_file():
                    shutil.copy(f, no_licence / f.name)
            for n in ("D1.txt", "D2.txt", "D3.txt", "D4.txt", "D5.txt",
                      "D6.txt", "D7.txt"):
                (no_licence / n).unlink()
            missing = json.loads(json.dumps(snapshot))
            del missing["licences"]["shapeless_2.13-2.3.4.jar"]
            (no_licence / "snapshot-result.json").write_text(json.dumps(missing))
            no_licence_result = subprocess.run(
                [sys.executable, "-c", d_line_program(), str(no_licence), "484",
                 "4.1.4", str(SCRIPT)],
                capture_output=True, text=True, timeout=60,
            )
            self.assertNotEqual(no_licence_result.returncode, 0)
            self.assertIn("jar licence metadata incomplete: 15/16",
                          no_licence_result.stderr)
            for n in ("D1", "D2", "D3", "D4", "D5", "D6", "D7"):
                self.assertFalse((no_licence / f"{n}.txt").exists(),
                                 f"{n}.txt must not be written on missing licences")

            for label in ("qa", "snapshot", "causes", "d6-s3"):
                auth = tmp / f"auth-{label}"
                auth.mkdir()
                for f in tmp.iterdir():
                    if f.is_file():
                        shutil.copy(f, auth / f.name)
                for n in ("D1.txt", "D2.txt", "D3.txt", "D4.txt", "D5.txt",
                          "D6.txt", "D7.txt"):
                    (auth / n).unlink()
                if label == "qa":
                    bad_qa = [dict(entry) for entry in qa]
                    bad_qa[0] = dict(
                        bad_qa[0],
                        error={"errorName": "UNAUTHORIZED",
                               "message": "401 Unauthorized: token expired"},
                    )
                    (auth / "qa.json").write_text(json.dumps(bad_qa))
                elif label == "causes":
                    bad_qa = [
                        dict(entry, error={
                            "errorName": "ICEBERG_CANNOT_OPEN_SPLIT",
                            "message": "failed to read table at "
                                       "s3://lakehouse/warehouse/spike/three_versions",
                            "causes": [
                                "RESTException: 401 Unauthorized for url: "
                                "http://lakekeeper:8181/catalog/v1/warehouse/"
                                "namespaces/spike_delta_migration"]})
                        if entry.get("label") == "d5_latest" else dict(entry)
                        for entry in qa
                    ]
                    (auth / "qa.json").write_text(json.dumps(bad_qa))
                elif label == "snapshot":
                    bad_snap = json.loads(json.dumps(snapshot))
                    bad_snap["errors"]["three_versions"] = (
                        "requests.exceptions.HTTPError: 401 Client Error: Unauthorized"
                    )
                    (auth / "snapshot-result.json").write_text(json.dumps(bad_snap))
                else:
                    bad_qc = [
                        dict(entry, error={
                            "errorName": "ICEBERG_CANNOT_OPEN_SPLIT",
                            "message": "S3 401 Unauthorized"})
                        if entry.get("label") == "d6_iceberg_latest" else dict(entry)
                        for entry in qc
                    ]
                    (auth / "qc.json").write_text(json.dumps(bad_qc))
                auth_result = subprocess.run(
                    [sys.executable, "-c", d_line_program(), str(auth), "484",
                     "4.1.4", str(SCRIPT)],
                    capture_output=True, text=True, timeout=60,
                )
                self.assertNotEqual(auth_result.returncode, 0, label)
                self.assertIn("catalog authentication failed during measurement",
                              auth_result.stderr)
                for n in ("D1", "D2", "D3", "D4", "D5", "D6", "D7"):
                    self.assertFalse(
                        (auth / f"{n}.txt").exists(),
                        f"{n}.txt must not be written on an auth failure",
                    )

            vended = tmp / "auth-vended-catalog-cause"
            vended.mkdir()
            for f in tmp.iterdir():
                if f.is_file():
                    shutil.copy(f, vended / f.name)
            for n in ("D1.txt", "D2.txt", "D3.txt", "D4.txt", "D5.txt",
                      "D6.txt", "D7.txt"):
                (vended / n).unlink()
            bad_qa = [
                dict(entry, error={
                    "errorName": "ICEBERG_CANNOT_OPEN_SPLIT",
                    "message": "S3 401 Unauthorized while opening split",
                    "causes": [
                        "S3Exception: underlying S3 denied",
                        "RESTException: request to http://lakekeeper:8181/"
                        "catalog/v1/warehouse/namespaces/spike_delta_migration "
                        "failed"]})
                if entry.get("label") == "d5_vended_latest" else dict(entry)
                for entry in qa
            ]
            (vended / "qa.json").write_text(json.dumps(bad_qa))
            vended_result = subprocess.run(
                [sys.executable, "-c", d_line_program(), str(vended), "484",
                 "4.1.4", str(SCRIPT)],
                capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(vended_result.returncode, 0, vended_result.stderr)
            vended_d5 = (vended / "D5.txt").read_text()
            self.assertIn("platform_vended_catalog=refused(", vended_d5)
            self.assertIn("401 Unauthorized", vended_d5)
            self.assertIn("catalog/v1", vended_d5)

            redacted = tmp / "auth-redacted"
            redacted.mkdir()
            for f in tmp.iterdir():
                if f.is_file():
                    shutil.copy(f, redacted / f.name)
            for n in ("D1.txt", "D2.txt", "D3.txt", "D4.txt", "D5.txt",
                      "D6.txt", "D7.txt"):
                (redacted / n).unlink()
            bad_qa = [
                dict(entry, error={
                    "errorName": "UNAUTHORIZED",
                    "message": "401 Unauthorized: token " + sentinel})
                if entry.get("label") == "d1_latest" else dict(entry)
                for entry in qa
            ]
            (redacted / "qa.json").write_text(json.dumps(bad_qa))
            redacted_result = subprocess.run(
                [sys.executable, "-c", d_line_program(), str(redacted), "484",
                 "4.1.4", str(SCRIPT)],
                capture_output=True, text=True, timeout=60,
            )
            self.assertNotEqual(redacted_result.returncode, 0)
            self.assertIn("catalog authentication failed during measurement",
                          redacted_result.stderr)
            self.assertIn("[redacted]", redacted_result.stderr)
            self.assertNotIn("SENTINEL_", redacted_result.stderr)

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
                ("catalog-token", "SENTINEL_CATALOG_TOKEN"),
                ("token.json", json.dumps({
                    "access_token": "SENTINEL_ACCESS_TOKEN",
                    "refresh_token": "SENTINEL_REFRESH_TOKEN",
                    "id_token": "SENTINEL_ID_TOKEN",
                })),
                ("lk-auth", "Authorization: Bearer SENTINEL_LK_TOKEN\n"),
            ):
                (tmp / name).write_text(value)
            (tmp / "redact.py").write_text(redactor_source())
            podlog = root / "pod.log"
            podlog.write_text(
                "token=SENTINEL_ACCESS_TOKEN key=SENTINEL_S3_SECRET "
                "id=SENTINEL_CLIENT_ID auth=SENTINEL_LK_TOKEN "
                "catalog=SENTINEL_CATALOG_TOKEN password=hunter2\n"
                '{"refresh_token":"SENTINEL_REFRESH_TOKEN"}\n'
                '{"id_token":"SENTINEL_ID_TOKEN"}\n'
                '"oauth2.token":"UNLISTED_TOKEN_VALUE_XYZ"\n'
                "id_token: UNLISTED_ID_VALUE_XYZ\n"
                '{"unknown_token":"UNLISTED_JSON_TOKEN_VALUE_XYZ"}\n'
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
            for word in ("SENTINEL_", "hunter2", "UNLISTED_"):
                self.assertNotIn(word, result.stderr)

            fakebin = root / "bin"
            fakebin.mkdir()
            write_exec(
                fakebin / "kubectl",
                "#!/usr/bin/env bash\n"
                'echo \'rollout failed {"oauth2.token":"UNLISTED_ROLLOUT_TOKEN_XYZ"}\' >&2\n'
                "exit 1\n",
            )
            deploy = root / "deploy.sh"
            deploy.write_text(
                "set -euo pipefail\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                "SCRATCH_NS=spike-delta-migration\n"
                "ROLLOUT_TIMEOUT=1\n"
                + bash_function("redact_stream") + "\n"
                + bash_function("wait_deploy") + "\n"
                "rc=0\n"
                "wait_deploy trino || rc=$?\n"
                "echo rc=$rc\n"
            )
            env = dict(os.environ)
            env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
            deploy_result = subprocess.run(
                ["bash", str(deploy)], env=env,
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(deploy_result.returncode, 0, deploy_result.stderr)
            self.assertIn("rc=1", deploy_result.stdout)
            self.assertIn("[redacted]", deploy_result.stderr)
            for word in ("SENTINEL_", "UNLISTED_"):
                self.assertNotIn(word, deploy_result.stderr)
            (tmp / "minted-tokens").write_text("SENTINEL_PREVIOUS_TOKEN\n")
            podlog.write_text("Bearer SENTINEL_PREVIOUS_TOKEN\n")
            harness.write_text(
                "set -euo pipefail\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                + bash_function("redact_file") + "\n"
                + f"redact_file {shlex.quote(str(podlog))} 20\n"
            )
            previous = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True, timeout=30
            )
            self.assertEqual(previous.returncode, 0, previous.stderr)
            self.assertIn("[redacted]", previous.stderr)
            self.assertNotIn("SENTINEL_", previous.stderr)
            script_text = SCRIPT.read_text()
            self.assertIn('2>"$tmp/s3-before.err"', script_text)
            self.assertIn('2>"$tmp/s3-after.err"', script_text)

    def test_additive_networkpolicy_selector_matches_manifest(self):
        manifest = (PLATFORM / "manifests" / "lakekeeper-network-policy.yaml").read_text()
        block = re.search(r"(?ms)^  podSelector:\n(.*?)(?=^  \S)", manifest)
        self.assertIsNotNone(block)
        manifest_labels = dict(re.findall(
            r"(?m)^\s+([a-z0-9./-]+):\s*(\S+)\s*$", block.group(1)))
        expected = {"app.kubernetes.io/name": "lakekeeper",
                    "app.kubernetes.io/component": "catalog"}
        self.assertEqual(manifest_labels, expected)
        generator = embedded_python(
            'python3 - "$NS" "$SCRATCH_NS" "$NETPOL" "$SPIKE_VALUE" '
            '"$tmp/np.json" <<\'PY\'\n')
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "np.json"
            subprocess.run(
                [sys.executable, "-c", generator, "stardelt",
                 "spike-delta-migration", "spike-delta-migration-lakekeeper",
                 "delta-migration", str(out)],
                check=True, timeout=30,
            )
            np = json.loads(out.read_text())
            self.assertEqual(np["spec"]["podSelector"]["matchLabels"], expected)
            self.assertEqual(np["spec"]["podSelector"]["matchLabels"],
                             manifest_labels)
            self.assertEqual(np["spec"]["ingress"][0]["from"],
                             [{"namespaceSelector": {"matchLabels": {
                                 "kubernetes.io/metadata.name":
                                     "spike-delta-migration"}}}])

    def test_spike_env_secret_contains_only_expected_keys(self):
        text = SCRIPT.read_text()
        marker = ('--dry-run=client -o yaml 2>/dev/null | kubectl -n '
                  '"$SCRATCH_NS" create -f - >/dev/null')
        end = text.index(marker) + len(marker)
        start = text.rindex(
            'kubectl -n "$SCRATCH_NS" create secret generic spike-env',
            0, end)
        command = text[start:end]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            for name in ("s3-access-key", "s3-secret-key", "s3-endpoint",
                         "s3-bucket", "s3-region", "catalog-token"):
                (tmp / name).write_text("value-" + name)
            fakebin = root / "bin"
            fakebin.mkdir()
            write_exec(fakebin / "kubectl", KUBECTL_SHIM)
            created = root / "created-secret.json"
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "SCRATCH_NS=spike-delta-migration\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                + command + "\n"
            )
            env = dict(os.environ)
            env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
            env["FAKE_CALLS"] = str(root / "calls")
            env["FAKE_CREATED_SECRET"] = str(created)
            result = subprocess.run(
                ["bash", str(harness)], env=env,
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            secret = json.loads(created.read_text())
            self.assertEqual(secret.get("kind"), "Secret")
            self.assertEqual(secret.get("metadata", {}).get("name"), "spike-env")
            self.assertEqual(
                set((secret.get("data") or {}).keys()),
                {"S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_ENDPOINT", "S3_BUCKET",
                 "S3_REGION", "CATALOG_TOKEN"},
            )

    def test_lk_call_401_refreshes_secret_not_only_host_files(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            for name, value in (
                ("client-id", "fake-client-id"),
                ("client-secret", "fake-client-secret"),
                ("lk-auth", "Authorization: Bearer OLD_TOKEN\n"),
                ("catalog-token", "OLD_TOKEN"),
                ("token.json", json.dumps({"access_token": "OLD_TOKEN"})),
                ("pf-lakekeeper.port", "18080"),
                ("s3-access-key", "fake-access"),
                ("s3-secret-key", "fake-secret"),
                ("s3-endpoint", "http://127.0.0.1:8333"),
                ("s3-bucket", "lakehouse"),
                ("s3-region", "us-east-1"),
            ):
                (tmp / name).write_text(value)
            fakebin = root / "bin"
            fakebin.mkdir()
            write_exec(fakebin / "kubectl", KUBECTL_SHIM)
            write_exec(fakebin / "curl", """#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
with open(os.environ["FAKE_CURL_CALLS"], "a") as f:
    f.write(json.dumps(args) + "\\n")
url = next((a for a in args if a.startswith(("http://", "https://"))), args[-1])
out = args[args.index("-o") + 1] if "-o" in args else None
has_w = "-w" in args
if "/token" in url:
    if out:
        open(out, "w").write(json.dumps({
            "access_token": "REFRESHED_TOKEN_XYZ", "expires_in": 300}))
    sys.exit(0)
count_path = os.environ["FAKE_CURL_CALLS"] + ".count"
n = int(open(count_path).read()) if os.path.exists(count_path) else 0
open(count_path, "w").write(str(n + 1))
if n == 0:
    if out:
        open(out, "w").write(json.dumps({"error": {"message": "unauthorized"}}))
    if has_w:
        sys.stdout.write("401")
else:
    if out:
        open(out, "w").write("{}")
    if has_w:
        sys.stdout.write("200")
""")
            calls = root / "kubectl.calls"
            replaced = root / "replaced-secret.json"
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "NAME=spike-delta-migration\n"
                "SCRATCH_NS=spike-delta-migration\n"
                "BOOTSTRAP_TOKEN_URL=http://127.0.0.1:9/token\n"
                "SPIKE_ENV_CREATED=yes\n"
                "TRINO_DEPLOYED=no\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                'log() { echo "$NAME: $*" >&2; }\n'
                + bash_function("bootstrap_auth") + "\n"
                + bash_function("update_spike_env_secret") + "\n"
                + bash_function("lk_call") + "\n"
                'code="$(lk_call GET "/catalog/v1/warehouse-prefix/namespaces/'
                'spike_delta_migration")"\n'
                'printf "%s\\n" "$code" > "$tmp/code"\n'
            )
            env = dict(os.environ)
            env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
            env["FAKE_CALLS"] = str(calls)
            env["FAKE_CURL_CALLS"] = str(root / "curl.calls")
            env["FAKE_REPLACED_SECRET"] = str(replaced)
            result = subprocess.run(
                ["bash", str(harness)], env=env,
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((tmp / "code").read_text().strip(), "200")
            self.assertEqual((tmp / "catalog-token").read_text(),
                             "REFRESHED_TOKEN_XYZ")
            self.assertIn("REFRESHED_TOKEN_XYZ", (tmp / "lk-auth").read_text())
            self.assertEqual(
                json.loads((tmp / "token.json").read_text())["access_token"],
                "REFRESHED_TOKEN_XYZ",
            )
            secret = json.loads(replaced.read_text())
            self.assertEqual(secret["kind"], "Secret")
            self.assertEqual(secret["metadata"]["name"], "spike-env")
            self.assertEqual(
                set(secret["data"].keys()),
                {"S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_ENDPOINT", "S3_BUCKET",
                 "S3_REGION", "CATALOG_TOKEN"},
            )
            self.assertEqual(
                base64.b64decode(secret["data"]["CATALOG_TOKEN"]).decode(),
                "REFRESHED_TOKEN_XYZ",
            )
            self.assertIn("replace -f -", calls.read_text())
            self.assertTrue((tmp / "token-needs-rollout").exists())

    def test_lk_call_401_failure_branches_do_not_report_success(self):
        def run_case(token_fails, replace_fails):
            with tempfile.TemporaryDirectory() as td:
                root = Path(td)
                tmp = root / "tmp"
                tmp.mkdir()
                for name, value in (
                    ("client-id", "fake-client-id"),
                    ("client-secret", "fake-client-secret"),
                    ("lk-auth", "Authorization: Bearer OLD_TOKEN\n"),
                    ("catalog-token", "OLD_TOKEN"),
                    ("token.json", json.dumps({"access_token": "OLD_TOKEN"})),
                    ("pf-lakekeeper.port", "18080"),
                    ("s3-access-key", "fake-access"),
                    ("s3-secret-key", "fake-secret"),
                    ("s3-endpoint", "http://127.0.0.1:8333"),
                    ("s3-bucket", "lakehouse"),
                    ("s3-region", "us-east-1"),
                ):
                    (tmp / name).write_text(value)
                fakebin = root / "bin"
                fakebin.mkdir()
                write_exec(fakebin / "kubectl", KUBECTL_SHIM)
                write_exec(fakebin / "curl", """#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
url = next((a for a in args if a.startswith(("http://", "https://"))), args[-1])
out = args[args.index("-o") + 1] if "-o" in args else None
has_w = "-w" in args
if "/token" in url:
    if os.environ.get("FAKE_TOKEN_FAIL") == "1":
        sys.stderr.write("token endpoint down\\n")
        sys.exit(1)
    if out:
        open(out, "w").write(json.dumps({
            "access_token": "REFRESHED_TOKEN_XYZ", "expires_in": 300}))
    sys.exit(0)
if out:
    open(out, "w").write(json.dumps({"error": {"message": "unauthorized"}}))
if has_w:
    sys.stdout.write("401")
""")
                calls = root / "kubectl.calls"
                replaced = root / "replaced-secret.json"
                harness = root / "harness.sh"
                harness.write_text(
                    "set -euo pipefail\n"
                    "NAME=spike-delta-migration\n"
                    "SCRATCH_NS=spike-delta-migration\n"
                    "BOOTSTRAP_TOKEN_URL=http://127.0.0.1:9/token\n"
                    "SPIKE_ENV_CREATED=yes\n"
                    "TRINO_DEPLOYED=no\n"
                    f"tmp={shlex.quote(str(tmp))}\n"
                    'log() { echo "$NAME: $*" >&2; }\n'
                    + bash_function("bootstrap_auth") + "\n"
                    + bash_function("update_spike_env_secret") + "\n"
                    + bash_function("lk_call") + "\n"
                    'code="$(lk_call GET "/catalog/v1/warehouse-prefix/'
                    'namespaces/spike_delta_migration")"\n'
                    'printf "%s\\n" "$code" > "$tmp/code"\n'
                )
                env = dict(os.environ)
                env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
                env["FAKE_CALLS"] = str(calls)
                env["FAKE_REPLACED_SECRET"] = str(replaced)
                if token_fails:
                    env["FAKE_TOKEN_FAIL"] = "1"
                if replace_fails:
                    env["FAKE_REPLACE_FAIL"] = "1"
                result = subprocess.run(
                    ["bash", str(harness)], env=env,
                    capture_output=True, text=True, timeout=30,
                )
                return (result,
                        (tmp / "code").read_text().strip()
                        if (tmp / "code").exists() else None,
                        calls.read_text() if calls.exists() else "",
                        replaced.exists())

        result, code, calls_text, replaced_exists = run_case(True, False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(code, "000")
        self.assertNotIn("replace -f -", calls_text)
        self.assertFalse(replaced_exists)
        self.assertIn("token endpoint refused svc-catalog-bootstrap",
                      result.stderr)

        result, code, calls_text, replaced_exists = run_case(False, True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(code, "000")
        self.assertIn("replace -f -", calls_text)
        self.assertFalse(replaced_exists)
        self.assertIn("could not update spike-env", result.stderr)

    def test_ensure_catalog_token_fresh_refreshes_secret_and_restarts_trino(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            (tmp / "token-expiry").write_text("0\n")
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "NAME=spike-delta-migration\n"
                "SCRATCH_NS=spike-delta-migration\n"
                "SPIKE_ENV_CREATED=yes\n"
                "TRINO_DEPLOYED=yes\n"
                "TRINO_PORT=1\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                'log() { echo "$NAME: $*" >> "$tmp/log"; }\n'
                'token_seconds_left() { if [ -f "$tmp/refreshed" ]; then '
                'echo 300; else echo 5; fi; }\n'
                'bootstrap_auth() { echo bootstrap >> "$tmp/events"; '
                'touch "$tmp/refreshed"; }\n'
                'update_spike_env_secret() { echo update-secret >> "$tmp/events"; }\n'
                'kubectl() { echo "kubectl $*" >> "$tmp/events"; }\n'
                'wait_deploy() { echo "wait-deploy $*" >> "$tmp/events"; }\n'
                'trino_pf_start() { echo trino-pf >> "$tmp/events"; TRINO_PORT=12345; }\n'
                'wait_trino_ready() { echo "wait-trino $*" >> "$tmp/events"; }\n'
                + bash_function("refresh_catalog_token") + "\n"
                + bash_function("ensure_catalog_token_fresh") + "\n"
                "ensure_catalog_token_fresh 'test phase'\n"
            )
            result = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True, timeout=30
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((tmp / "events").read_text().splitlines(), [
                "bootstrap",
                "update-secret",
                "kubectl -n spike-delta-migration rollout restart deployment/trino",
                "wait-deploy trino 210",
                "trino-pf",
                "wait-trino 12345 210",
            ])
            self.assertFalse((tmp / "token-needs-rollout").exists())

    def test_ensure_catalog_token_fresh_pod_refresh_defers_trino_restart(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "NAME=spike-delta-migration\n"
                "SCRATCH_NS=spike-delta-migration\n"
                "SPIKE_ENV_CREATED=yes\n"
                "TRINO_DEPLOYED=yes\n"
                "TRINO_PORT=1\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                'log() { echo "$NAME: $*" >> "$tmp/log"; }\n'
                'token_seconds_left() { if [ -f "$tmp/refreshed" ]; then echo 300; else echo 5; fi; }\n'
                'bootstrap_auth() { echo bootstrap >> "$tmp/events"; touch "$tmp/refreshed"; }\n'
                'update_spike_env_secret() { echo update-secret >> "$tmp/events"; }\n'
                'kubectl() { echo "kubectl $*" >> "$tmp/events"; }\n'
                'wait_deploy() { echo "wait-deploy $*" >> "$tmp/events"; }\n'
                'trino_pf_start() { echo trino-pf >> "$tmp/events"; TRINO_PORT=12345; }\n'
                'wait_trino_ready() { echo "wait-trino $*" >> "$tmp/events"; }\n'
                + bash_function("refresh_catalog_token") + "\n"
                + bash_function("ensure_catalog_token_fresh") + "\n"
                "ensure_catalog_token_fresh 'pod phase' 240 no\n"
                "test -f \"$tmp/token-needs-rollout\" || exit 9\n"
                "ensure_catalog_token_fresh 'query phase' 210 yes\n"
            )
            result = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True, timeout=30
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((tmp / "events").read_text().splitlines(), [
                "bootstrap",
                "update-secret",
                "kubectl -n spike-delta-migration rollout restart deployment/trino",
                "wait-deploy trino 90",
                "trino-pf",
                "wait-trino 12345 90",
            ])
            self.assertFalse((tmp / "token-needs-rollout").exists())

    def test_ensure_catalog_token_fresh_bounds_trino_restart_by_token_budget(self):
        cases = [
            ("rollout-fails",
             'wait_deploy() { echo "wait-deploy $*" >> "$tmp/events"; return 1; }',
             'wait_trino_ready() { echo "wait-trino $*" >> "$tmp/events"; }',
             False,
             "Trino restart exceeded the catalog token budget for query phase: "
             "rollout did not finish within 90s"),
            ("readiness-fails",
             'wait_deploy() { echo "wait-deploy $*" >> "$tmp/events"; }',
             'wait_trino_ready() { echo "wait-trino $*" >> "$tmp/events"; return 1; }',
             True,
             "Trino restart exceeded the catalog token budget for query phase: "
             "readiness did not finish within 90s"),
        ]
        for label, deploy_stub, ready_stub, reached_ready, expected in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                tmp = root / "tmp"
                tmp.mkdir()
                (tmp / "token-needs-rollout").write_text("")
                harness = root / "harness.sh"
                harness.write_text(
                    "set -euo pipefail\n"
                    "NAME=spike-delta-migration\n"
                    "SCRATCH_NS=spike-delta-migration\n"
                    "SPIKE_ENV_CREATED=yes\n"
                    "TRINO_DEPLOYED=yes\n"
                    "TRINO_PORT=1\n"
                    f"tmp={shlex.quote(str(tmp))}\n"
                    'log() { echo "$NAME: $*" >> "$tmp/log"; }\n'
                    "token_seconds_left() { echo 300; }\n"
                    'bootstrap_auth() { echo bootstrap >> "$tmp/events"; }\n'
                    'update_spike_env_secret() { echo update-secret >> "$tmp/events"; }\n'
                    'kubectl() { echo "kubectl $*" >> "$tmp/events"; }\n'
                    + deploy_stub + "\n"
                    'trino_pf_start() { echo trino-pf >> "$tmp/events"; TRINO_PORT=12345; }\n'
                    + ready_stub + "\n"
                    + bash_function("refresh_catalog_token") + "\n"
                    + bash_function("ensure_catalog_token_fresh") + "\n"
                    "rc=0\n"
                    "ensure_catalog_token_fresh 'query phase' 210 yes || rc=$?\n"
                    "echo rc=$rc\n"
                )
                result = subprocess.run(
                    ["bash", str(harness)], capture_output=True, text=True, timeout=30
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("rc=1", result.stdout, label)
                self.assertIn(expected, (tmp / "log").read_text(), label)
                events = (tmp / "events").read_text().splitlines()
                self.assertIn("wait-deploy trino 90", events, label)
                if reached_ready:
                    self.assertIn("trino-pf", events, label)
                    self.assertIn("wait-trino 12345 90", events, label)
                else:
                    self.assertNotIn("trino-pf", events, label)
                    self.assertNotIn(
                        "wait-trino 12345 90", events, label)

    def test_ensure_catalog_token_fresh_stops_after_rollout_if_token_too_short(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            (tmp / "token-needs-rollout").write_text("")
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "NAME=spike-delta-migration\n"
                "SCRATCH_NS=spike-delta-migration\n"
                "SPIKE_ENV_CREATED=yes\n"
                "TRINO_DEPLOYED=yes\n"
                "TRINO_PORT=1\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                'log() { echo "$NAME: $*" >> "$tmp/log"; }\n'
                'token_seconds_left() { n=0; [ -f "$tmp/left-count" ] && '
                'n=$(cat "$tmp/left-count"); n=$((n + 1)); '
                'echo "$n" > "$tmp/left-count"; '
                'if [ "$n" -le 1 ]; then echo 300; else echo 205; fi; }\n'
                'bootstrap_auth() { echo bootstrap >> "$tmp/events"; }\n'
                'update_spike_env_secret() { echo update-secret >> "$tmp/events"; }\n'
                'kubectl() { echo "kubectl $*" >> "$tmp/events"; }\n'
                'wait_deploy() { echo "wait-deploy $*" >> "$tmp/events"; }\n'
                'trino_pf_start() { echo trino-pf >> "$tmp/events"; TRINO_PORT=12345; }\n'
                'wait_trino_ready() { echo "wait-trino $*" >> "$tmp/events"; }\n'
                + bash_function("refresh_catalog_token") + "\n"
                + bash_function("ensure_catalog_token_fresh") + "\n"
                "rc=0\n"
                "ensure_catalog_token_fresh 'query phase' 210 yes || rc=$?\n"
                "echo rc=$rc\n"
            )
            result = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True, timeout=30
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("rc=1", result.stdout)
            events = (tmp / "events").read_text().splitlines()
            self.assertIn("wait-deploy trino 90", events)
            self.assertNotIn("trino-pf", events)
            self.assertNotIn("wait-trino 12345 90", events)
            self.assertIn(
                "Trino restart exceeded the catalog token budget for query phase: "
                "205s left after rollout, need at least 210s",
                (tmp / "log").read_text(),
            )

    def test_ensure_catalog_token_fresh_refuses_phase_longer_than_token_life(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "NAME=spike-delta-migration\n"
                "SCRATCH_NS=spike-delta-migration\n"
                "SPIKE_ENV_CREATED=yes\n"
                "TRINO_DEPLOYED=yes\n"
                "TRINO_PORT=1\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                'log() { echo "$NAME: $*" >> "$tmp/log"; }\n'
                "token_seconds_left() { echo 60; }\n"
                'bootstrap_auth() { echo bootstrap >> "$tmp/events"; }\n'
                'update_spike_env_secret() { echo update-secret >> "$tmp/events"; }\n'
                'kubectl() { echo kubectl >> "$tmp/events"; }\n'
                'wait_deploy() { echo wait-deploy >> "$tmp/events"; }\n'
                'trino_pf_start() { echo trino-pf >> "$tmp/events"; }\n'
                'wait_trino_ready() { echo wait-trino >> "$tmp/events"; }\n'
                + bash_function("refresh_catalog_token") + "\n"
                + bash_function("ensure_catalog_token_fresh") + "\n"
                "rc=0\n"
                "ensure_catalog_token_fresh 'long pod phase' 700 || rc=$?\n"
                "echo rc=$rc\n"
            )
            result = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True, timeout=30
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("rc=1", result.stdout)
            events = (tmp / "events").read_text().splitlines()
            self.assertEqual(events, ["bootstrap", "update-secret"])
            self.assertIn(
                "catalog token has only 60s left for long pod phase; need at least 700s",
                (tmp / "log").read_text(),
            )

    def test_ensure_catalog_token_fresh_recomputes_budget_after_port_forward(self):
        cases = [
            ("shrinks", 40, 0, "wait-trino 12345 50", "rc=0",
             None),
            ("aborts", 100, 1, None, "rc=1",
             "200s left after port-forward, need at least 210s"),
        ]
        for label, pf_cost, expect_rc, ready_line, rc_line, expected_log in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                tmp = root / "tmp"
                tmp.mkdir()
                (tmp / "token-needs-rollout").write_text("")
                harness = root / "harness.sh"
                harness.write_text(
                    "set -euo pipefail\n"
                    "NAME=spike-delta-migration\n"
                    "SCRATCH_NS=spike-delta-migration\n"
                    "SPIKE_ENV_CREATED=yes\n"
                    "TRINO_DEPLOYED=yes\n"
                    "TRINO_PORT=1\n"
                    f"PF_COST={pf_cost}\n"
                    f"tmp={shlex.quote(str(tmp))}\n"
                    'printf "300\\n" > "$tmp/left"\n'
                    'log() { echo "$NAME: $*" >> "$tmp/log"; }\n'
                    'token_seconds_left() { cat "$tmp/left"; }\n'
                    'bootstrap_auth() { echo bootstrap >> "$tmp/events"; }\n'
                    'update_spike_env_secret() { echo update-secret >> "$tmp/events"; }\n'
                    'kubectl() { echo "kubectl $*" >> "$tmp/events"; }\n'
                    'wait_deploy() { echo "wait-deploy $*" >> "$tmp/events"; }\n'
                    'trino_pf_start() { echo trino-pf >> "$tmp/events"; '
                    'TRINO_PORT=12345; left=$(cat "$tmp/left"); '
                    'echo $((left - PF_COST)) > "$tmp/left"; }\n'
                    'wait_trino_ready() { echo "wait-trino $*" >> "$tmp/events"; }\n'
                    + bash_function("refresh_catalog_token") + "\n"
                    + bash_function("ensure_catalog_token_fresh") + "\n"
                    "rc=0\n"
                    "ensure_catalog_token_fresh 'query phase' 210 yes || rc=$?\n"
                    "echo rc=$rc\n"
                )
                result = subprocess.run(
                    ["bash", str(harness)], capture_output=True, text=True, timeout=30
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(rc_line, result.stdout, label)
                events = (tmp / "events").read_text().splitlines()
                self.assertIn("wait-deploy trino 90", events, label)
                self.assertIn("trino-pf", events, label)
                if ready_line is not None:
                    self.assertIn(ready_line, events, label)
                else:
                    self.assertFalse(
                        any(e.startswith("wait-trino ") for e in events), label)
                log_text = (tmp / "log").read_text()
                if expected_log:
                    self.assertIn(expected_log, log_text, label)
                if expect_rc == 0:
                    self.assertFalse((tmp / "token-needs-rollout").exists(), label)

    def test_lk_cleanup_scratch_requires_ownership_and_purges_owned(self):
        function = bash_function("lk_cleanup_scratch")
        for owner, expect_rc, expect_deletes in (
            ("missing", 1, 0), ("foreign", 1, 0), ("owned", 0, 5),
        ):
            with self.subTest(owner=owner), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                tmp = root / "tmp"
                tmp.mkdir()
                harness = root / "harness.sh"
                harness.write_text(
                    "set -uo pipefail\n"
                    "NAME=spike-delta-migration\n"
                    "SPIKE_LABEL=stardelt.io/spike\n"
                    "SPIKE_VALUE=delta-migration\n"
                    "ICEBERG_NS=spike_delta_migration\n"
                    "LK_PREFIX=warehouse-prefix\n"
                    f"tmp={shlex.quote(str(tmp))}\n"
                    f"OWNER={shlex.quote(owner)}\n"
                    'log() { echo "$NAME: $*" >&2; }\n'
                    "lk_detail() { echo detail; }\n"
                    "lk_call() {\n"
                    '  local method="$1" path="$2"\n'
                    '  printf "%s %s\\n" "$method" "$path" >> "$tmp/calls"\n'
                    '  if [ "$method" = GET ] && '
                    '[[ "$path" == */namespaces/"$ICEBERG_NS" ]]; then\n'
                    '    if [ -f "$tmp/ns-deleted" ]; then\n'
                    '      printf \'%s\\n\' \'{"error":{"message":"not found"}}\' > "$tmp/lk-out.json"\n'
                    "      echo 404\n"
                    '    elif [ "$OWNER" = foreign ]; then\n'
                    '      printf \'{"properties":{"%s":"someone-else"}}\\n\' "$SPIKE_LABEL" > "$tmp/lk-out.json"\n'
                    "      echo 200\n"
                    '    elif [ "$OWNER" = owned ]; then\n'
                    '      printf \'{"properties":{"%s":"%s"}}\\n\' "$SPIKE_LABEL" "$SPIKE_VALUE" > "$tmp/lk-out.json"\n'
                    "      echo 200\n"
                    "    else\n"
                    '      printf \'%s\\n\' \'{"properties":{}}\' > "$tmp/lk-out.json"\n'
                    "      echo 200\n"
                    "    fi\n"
                    '  elif [ "$method" = DELETE ]; then\n'
                    '    if [[ "$path" != */tables/* ]]; then : > "$tmp/ns-deleted"; fi\n'
                    '    printf \'%s\\n\' \'{}\' > "$tmp/lk-out.json"\n'
                    "    echo 200\n"
                    "  else\n"
                    '    printf \'%s\\n\' \'{}\' > "$tmp/lk-out.json"\n'
                    "    echo 404\n"
                    "  fi\n"
                    "}\n"
                    + function + "\n"
                    "rc=0\n"
                    "lk_cleanup_scratch || rc=$?\n"
                    "echo rc=$rc\n"
                )
                result = subprocess.run(
                    ["bash", str(harness)], capture_output=True, text=True, timeout=30
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"rc={expect_rc}", result.stdout)
                lines = (tmp / "calls").read_text().splitlines()
                deletes = [line for line in lines if line.startswith("DELETE ")]
                self.assertEqual(len(deletes), expect_deletes)
                if owner != "owned":
                    self.assertEqual(len(lines), 1)
                    self.assertTrue(lines[0].startswith("GET "))
                else:
                    precheck = ("GET /catalog/v1/warehouse-prefix/namespaces/"
                                "spike_delta_migration")
                    self.assertEqual(lines[0], precheck)
                    self.assertEqual(lines[-1], precheck)
                    self.assertEqual(len(lines), 7)
                    for name in ("three_versions", "deletion_vectors",
                                 "column_mapping", "liquid_clustering"):
                        self.assertIn(
                            "DELETE /catalog/v1/warehouse-prefix/namespaces/"
                            "spike_delta_migration/tables/%s?purgeRequested=true"
                            % name, lines,
                        )
                    self.assertIn(
                        "DELETE /catalog/v1/warehouse-prefix/namespaces/"
                        "spike_delta_migration", lines,
                    )

    def test_preflight_recovers_owned_leftover_iceberg_namespace(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fakebin = root / "bin"
            fakebin.mkdir()
            write_exec(fakebin / "git", GIT_SHIM)
            write_exec(fakebin / "kubectl", KUBECTL_SHIM)
            write_exec(fakebin / "curl", CURL_SHIM)
            scratch = root / "scratch"
            scratch.mkdir()
            calls = root / "kubectl.calls"
            curl_calls = root / "curl.calls"
            env = dict(os.environ)
            for key in ("NS", "NAMESPACE", "SCRATCH_NS", "SCRATCH_PREFIX",
                        "ICEBERG_NS"):
                env.pop(key, None)
            env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
            env["TMPDIR"] = str(scratch)
            env["FAKE_CALLS"] = str(calls)
            env["FAKE_CURL_CALLS"] = str(curl_calls)
            env["FAKE_CURL_MODE"] = "iceberg_owned_create_fail"
            result = subprocess.run(
                [str(SCRIPT)], cwd=PLATFORM, env=env,
                capture_output=True, text=True, timeout=60,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("cleanup=yes", result.stdout + result.stderr)
            self.assertIn(
                "removing leftover spike Iceberg namespace spike_delta_migration",
                result.stderr,
            )
            self.assertIn(
                "cleanup iceberg-namespace=spike_delta_migration ok", result.stderr
            )
            self.assertIn(
                "creating Iceberg namespace spike_delta_migration answered 500",
                result.stderr,
            )
            self.assertNotIn("already exists in warehouse warehouse", result.stderr)
            requests = [json.loads(line)
                        for line in curl_calls.read_text().splitlines()]
            delete_urls = []
            for args in requests:
                method = (args[args.index("-X") + 1] if "-X" in args else "GET")
                url = next(a for a in args
                           if a.startswith(("http://", "https://")))
                if method == "DELETE":
                    delete_urls.append(url)
            table_deletes = [u for u in delete_urls if "/tables/" in u]
            ns_deletes = [u for u in delete_urls if "/tables/" not in u
                          and "/namespaces/spike_delta_migration" in u]
            self.assertEqual(len(table_deletes), 4)
            for name in ("three_versions", "deletion_vectors",
                         "column_mapping", "liquid_clustering"):
                self.assertTrue(any(
                    u.endswith("/tables/%s?purgeRequested=true" % name)
                    for u in table_deletes), name)
            self.assertEqual(len(ns_deletes), 1)
            self.assertEqual(list(scratch.iterdir()), [])

    def test_preflight_leftover_cleanup_flags_survive_early_failure(self):
        cases = [
            ("namespace", "namespace", {}, "namespace-spike-delta-migration",
             "simulated delete failure after namespace/spike-delta-migration",
             "cleanup namespace=spike-delta-migration ok"),
            ("networkpolicy", "networkpolicy", {},
             "networkpolicy-spike-delta-migration-lakekeeper",
             "simulated delete failure after networkpolicy/"
             "spike-delta-migration-lakekeeper",
             "cleanup networkpolicy=spike-delta-migration-lakekeeper ok"),
            ("lakekeeper", "lakekeeper",
             {"FAKE_CURL_MODE": "iceberg_leftover_recovery_fail"}, None,
             "leftover spike Iceberg namespace spike_delta_migration "
             "could not be removed",
             "cleanup iceberg-namespace=spike_delta_migration ok"),
        ]
        for (label, kind, env_extra, seed_file, expected_error,
             expected_cleanup) in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                fakebin = root / "bin"
                fakebin.mkdir()
                write_exec(fakebin / "git", GIT_SHIM)
                write_exec(fakebin / "kubectl", KUBECTL_SHIM)
                write_exec(fakebin / "curl", CURL_SHIM)
                scratch = root / "scratch"
                scratch.mkdir()
                state = root / "state"
                state.mkdir()
                if seed_file:
                    (state / seed_file).write_text(json.dumps({
                        "metadata": {
                            "name": seed_file.split("-", 1)[1],
                            "labels": {"stardelt.io/spike": "delta-migration"},
                        },
                    }))
                calls = root / "kubectl.calls"
                curl_calls = root / "curl.calls"
                env = dict(os.environ)
                for key in ("NS", "NAMESPACE", "SCRATCH_NS", "SCRATCH_PREFIX",
                            "ICEBERG_NS"):
                    env.pop(key, None)
                env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
                env["TMPDIR"] = str(scratch)
                env["FAKE_CALLS"] = str(calls)
                env["FAKE_CURL_CALLS"] = str(curl_calls)
                env["FAKE_STATE_DIR"] = str(state)
                if kind != "lakekeeper":
                    env["FAKE_DELETE_FAIL_ONCE_KIND"] = kind
                env.update(env_extra)
                result = subprocess.run(
                    [str(SCRIPT)], cwd=PLATFORM, env=env,
                    capture_output=True, text=True, timeout=60,
                )
                self.assertNotEqual(result.returncode, 0, label)
                self.assertEqual(result.stdout, "", label)
                self.assertNotIn("cleanup=yes", result.stdout + result.stderr)
                self.assertIn(expected_error, result.stderr, label)
                self.assertIn(expected_cleanup, result.stderr, label)
                if kind == "lakekeeper":
                    self.assertIn(
                        "removing leftover spike Iceberg namespace "
                        "spike_delta_migration", result.stderr, label)
                    self.assertEqual(
                        (root / "curl.calls.iceberg").read_text(), "deleted")
                    requests = [json.loads(line) for line in
                                curl_calls.read_text().splitlines()]
                    ns_deletes = 0
                    for args in requests:
                        method = (args[args.index("-X") + 1]
                                  if "-X" in args else "GET")
                        url = next(a for a in args
                                   if a.startswith(("http://", "https://")))
                        if (method == "DELETE" and "/tables/" not in url
                                and url.endswith(
                                    "/namespaces/spike_delta_migration")):
                            ns_deletes += 1
                    self.assertGreaterEqual(ns_deletes, 2, label)
                else:
                    self.assertFalse((state / seed_file).exists(), label)
                    self.assertTrue(
                        (state / ("delete-failed-" + kind)).exists(), label)
                self.assertEqual(list(scratch.iterdir()), [], label)

    def test_catalog_token_auth_is_token_only_in_scratch_objects(self):
        text = SCRIPT.read_text()
        self.assertIn('--from-file=CATALOG_TOKEN="$tmp/catalog-token"', text)
        self.assertIn("iceberg.rest-catalog.oauth2.token=${ENV:CATALOG_TOKEN}", text)
        self.assertIn('secret_env("CATALOG_TOKEN", "CATALOG_TOKEN")', text)
        self.assertNotIn("CATALOG_CLIENT_ID", text)
        self.assertNotIn("CATALOG_CLIENT_SECRET", text)
        self.assertNotIn("CATALOG_TOKEN_URL", text)
        self.assertNotIn("CATALOG_TOKEN_INCLUSTER", text)
        self.assertNotIn("token-url-incluster", text)
        self.assertNotIn("oauth2.credential", text)
        self.assertNotIn("oauth2.server-uri", text)
        self.assertNotIn("oauth2.scope", text)
        self.assertNotIn('"credential": client_id', text)
        self.assertNotIn('"oauth2-server-uri"', text)
        self.assertNotIn('"scope": "openid"', text)
        snapshot_py = embedded_python('cat > "$tmp/snapshot.py" <<\'PY\'\n')
        self.assertIn('"token": token,', snapshot_py)
        self.assertIn('token = os.environ["CATALOG_TOKEN"]', snapshot_py)
        self.assertNotIn("CATALOG_CLIENT", snapshot_py)
        self.assertIn('open(p, "w").write(t)\nos.chmod(p, 0o600)',
                      bash_function("bootstrap_auth"))

    def test_every_embedded_python_heredoc_compiles(self):
        text = SCRIPT.read_text()
        matches = list(re.finditer(r"<<'PY'[^\n]*\n(.*?)\nPY(?=\n|\Z)",
                                   text, re.S))
        self.assertGreaterEqual(len(matches), 28)
        for index, match in enumerate(matches):
            compile(match.group(1), f"heredoc-{index}.py", "exec")

    def test_expire_and_vended_queries_run_after_time_travel_and_d6(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            qa_out = root / "qa.json"
            qc_out = root / "qc.json"
            qd_out = root / "qd.json"
            subprocess.run(
                [sys.executable, "-c",
                 embedded_python(
                     'python3 - "$ICEBERG_NS" "$S3_PREFIX_URI" "$tmp/qa-request.json" <<\'PY\'\n'),
                 "spike_delta_migration", "s3://lakehouse/prefix", str(qa_out)],
                check=True, timeout=30,
            )
            subprocess.run(
                [sys.executable, "-c",
                 embedded_python(
                     'python3 - "$ICEBERG_NS" "$tmp/qc-request.json" <<\'PY\'\n'),
                 "spike_delta_migration", str(qc_out)],
                check=True, timeout=30,
            )
            subprocess.run(
                [sys.executable, "-c",
                 embedded_python(
                     'python3 - "$ICEBERG_NS" "$tmp/qd-request.json" <<\'PY\'\n'),
                 "spike_delta_migration", str(qd_out)],
                check=True, timeout=30,
            )
            qa_labels = [r["label"] for r in json.loads(qa_out.read_text())]
            qc_labels = [r["label"] for r in json.loads(qc_out.read_text())]
            qd_labels = [r["label"] for r in json.loads(qd_out.read_text())]
            for label in ("d5_expire_call", "d5_expire_zero", "d5_expire_retain",
                          "d5_snapshots_before_expire", "d5_snapshots_after"):
                self.assertNotIn(label, qa_labels)
            self.assertIn("d5_vended_latest", qa_labels)
            self.assertNotIn("d5_vended_latest", qd_labels)
            self.assertEqual(qa_labels, [
                "d1_show", "d1_latest", "d1_v1", "d2_insert", "d2_create",
                "d2_delete", "d2_register", "d3_deletion_vectors",
                "d3_column_mapping", "d3_liquid_clustering", "d5_show",
                "d5_latest", "d5_snapshots", "d5_history",
                "d5_vended_latest",
            ])
            self.assertEqual(qc_labels, [
                "d6_insert", "d6_iceberg_latest", "d6_delta_latest",
            ])
            self.assertEqual(qd_labels, [
                "d5_snapshots_before_expire", "d5_expire_call",
                "d5_expire_zero", "d5_expire_retain",
                "d5_snapshots_after",
            ])
            combined = qa_labels + qc_labels + qd_labels
            vended_index = combined.index("d5_vended_latest")
            for label in ("d5_expire_call", "d5_expire_zero",
                          "d5_expire_retain"):
                self.assertLess(vended_index, combined.index(label))
            text = SCRIPT.read_text()
            order = [
                text.index(
                    'run_trino_phase %s "$tmp/%s-request.json"'
                    % (name, name))
                for name in ("qa", "qb", "qc", "qd")
            ]
            self.assertEqual(order, sorted(order))

    def test_wrong_jar_digest_fails_closed_before_spark_submit(self):
        marker = '  "$WAREHOUSE" "$spark_image" "$tmp" <<\'PY\'\n'
        generator = embedded_python(marker)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            out = root / "out"
            out.mkdir()
            subprocess.run(
                [sys.executable, "-c", generator,
                 "stardelt", "spike-delta-migration", "lakehouse",
                 "warehouse/test", "spike_delta_migration", "warehouse",
                 "example.invalid/spark:tag", str(out)],
                check=True, timeout=30,
            )
            src = root / "src"
            src.mkdir()
            for name in ("write_tables.py", "register_tables.py", "snapshot.py"):
                (src / name).write_text("pass\n")
            fakebin = root / "bin"
            fakebin.mkdir()
            write_exec(fakebin / "curl", """#!/usr/bin/env python3
import sys
args = sys.argv[1:]
p = args[args.index("-o") + 1] if "-o" in args else None
if p:
    open(p, "wb").write(b"not-the-pinned-jar")
""")
            spark_log = root / "spark.log"
            write_exec(fakebin / "spark-submit",
                       "#!/usr/bin/env bash\n"
                       "printf '%s\\n' \"$*\" >> \"$FAKE_SPARK_LOG\"\n")
            for pod_name in ("writer", "register", "snapshot"):
                with self.subTest(pod=pod_name):
                    pod = json.loads(
                        (out / f"{pod_name}-pod.json").read_text())
                    shell = pod["spec"]["containers"][0]["args"][0]
                    lines = shell.splitlines()
                    for i, line in enumerate(lines):
                        if line.startswith(("fetch ", "fetch $m/")):
                            parts = line.split()
                            parts[2] = "0" * 64
                            lines[i] = " ".join(parts)
                            break
                    else:
                        self.fail(f"no fetch declaration in {pod_name} shell")
                    work = root / f"work-{pod_name}"
                    shell = "\n".join(lines)
                    shell = shell.replace("/work", str(work))
                    shell = shell.replace(
                        "/opt/spark/bin/spark-submit",
                        str(fakebin / "spark-submit"))
                    shell = shell.replace("/src", str(src))
                    script = root / f"{pod_name}.sh"
                    script.write_text(shell + "\n")
                    if spark_log.exists():
                        spark_log.unlink()
                    env = dict(os.environ)
                    env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
                    env["FAKE_SPARK_LOG"] = str(spark_log)
                    result = subprocess.run(
                        ["bash", str(script)], env=env,
                        capture_output=True, text=True, timeout=60,
                    )
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("sha256 mismatch for", result.stderr)
                    self.assertNotIn("cleanup=yes", result.stdout + result.stderr)
                    self.assertFalse(
                        spark_log.exists() and spark_log.read_text().strip(),
                        "spark-submit ran despite a jar digest mismatch")

    def test_preflight_guards_refuse_without_cleanup_or_delete(self):
        cases = [
            ("scratch-ns-default", {"SCRATCH_NS": "default"},
             "refusing SCRATCH_NS=default"),
            ("scratch-ns-kube-system", {"SCRATCH_NS": "kube-system"},
             "refusing SCRATCH_NS=kube-system"),
            ("scratch-ns-platform", {"SCRATCH_NS": "stardelt"},
             "refusing SCRATCH_NS=stardelt"),
            ("scratch-prefix-absolute", {"SCRATCH_PREFIX": "/abs/prefix"},
             "refusing SCRATCH_PREFIX=/abs/prefix"),
            ("scratch-prefix-trailing", {"SCRATCH_PREFIX": "warehouse/x/"},
             "refusing SCRATCH_PREFIX=warehouse/x/"),
            ("scratch-prefix-dotdot", {"SCRATCH_PREFIX": "warehouse/../x"},
             "refusing SCRATCH_PREFIX=warehouse/../x"),
            ("iceberg-ns-invalid", {"ICEBERG_NS": "bad/ns"},
             "refusing ICEBERG_NS=bad/ns"),
            ("namespace-unowned", {
                "FAKE_SCRATCH_NS_EXISTS": "1",
                "FAKE_NAMESPACE_OWNER": "someone-else",
            }, "already exists and is not this spike's"),
            ("networkpolicy-unowned", {
                "FAKE_NETPOL_EXISTS": "1",
                "FAKE_NETPOL_OWNER": "someone-else",
            }, "already exists in stardelt and is not this spike's"),
            ("lakekeeper-policy-drift", {
                "FAKE_NETPOL_INGRESS_DRIFT": "1",
            }, "NetworkPolicy lakekeeper-ingress podSelector drifted"),
            ("s3-prefix-nonempty", {
                "FAKE_CURL_MODE": "prefix_nonempty",
            }, "already has 1 object(s); refusing to touch it"),
            ("iceberg-namespace-exists", {
                "FAKE_CURL_MODE": "iceberg_exists",
            }, "already exists in warehouse warehouse; refusing to touch it"),
        ]
        for name, env_extra, expected in cases:
            with self.subTest(case=name), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                fakebin = root / "bin"
                fakebin.mkdir()
                write_exec(fakebin / "git", GIT_SHIM)
                write_exec(fakebin / "kubectl", KUBECTL_SHIM)
                write_exec(fakebin / "curl", CURL_SHIM)
                scratch = root / "scratch"
                scratch.mkdir()
                calls = root / "kubectl.calls"
                curl_calls = root / "curl.calls"
                env = dict(os.environ)
                for key in ("NS", "NAMESPACE", "SCRATCH_NS", "SCRATCH_PREFIX",
                            "ICEBERG_NS"):
                    env.pop(key, None)
                env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
                env["TMPDIR"] = str(scratch)
                env["FAKE_CALLS"] = str(calls)
                env["FAKE_CURL_CALLS"] = str(curl_calls)
                env.update(env_extra)
                result = subprocess.run(
                    [str(SCRIPT)], cwd=PLATFORM, env=env,
                    capture_output=True, text=True, timeout=60,
                )
                self.assertNotEqual(result.returncode, 0, name)
                self.assertEqual(result.stdout, "", name)
                self.assertNotIn("cleanup=yes", result.stdout + result.stderr)
                self.assertIn(expected, result.stderr)
                if calls.exists():
                    for line in calls.read_text().splitlines():
                        self.assertNotIn("delete", line.split(), name)
                if curl_calls.exists():
                    self.assertNotIn('"DELETE"', curl_calls.read_text(), name)
                self.assertEqual(list(scratch.iterdir()), [], name)

    def test_s3tool_parses_count_version_and_deletes_in_batches(self):
        s3tool_src = embedded_python('cat > "$tmp/s3tool.py" <<\'PY\'\n')
        fake_curl = """#!/usr/bin/env python3
import json, os, sys, urllib.parse
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape

args = sys.argv[1:]
url = args[-1]
method = "GET"
if "-X" in args:
    method = args[args.index("-X") + 1]
state_path = __STATE__
log_path = __LOG__
keys = json.load(open(state_path))
record = {"method": method, "url": url, "args": args}
if method == "GET":
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    prefix = (query.get("prefix") or [""])[0]
    matching = [k for k in keys if k.startswith(prefix)]
    start = int((query.get("continuation-token") or ["0"])[0])
    page = matching[start:start + 500]
    body = "".join(
        "<Contents><Key>%s</Key></Contents>" % escape(k) for k in page)
    truncated = start + 500 < len(matching)
    if truncated:
        extra = "<IsTruncated>true</IsTruncated>"
        if os.environ.get("FAKE_S3_NO_TOKEN") != "1":
            extra += "<NextContinuationToken>%d</NextContinuationToken>" % (
                start + 500)
    else:
        extra = "<IsTruncated>false</IsTruncated>"
    with open(log_path, "a") as f:
        f.write(json.dumps(record) + "\\n")
    sys.stdout.write(
        '<?xml version="1.0"?><ListBucketResult>' + body + extra
        + "</ListBucketResult>")
    sys.exit(0)
if method == "POST":
    body = sys.stdin.buffer.read()
    root = ET.fromstring(body)
    deleted = [e.text or "" for e in root.iter()
               if e.tag.split("}")[-1] == "Key"]
    record["deleted"] = len(deleted)
    remaining = [k for k in keys if k not in set(deleted)]
    json.dump(remaining, open(state_path, "w"))
    with open(log_path, "a") as f:
        f.write(json.dumps(record) + "\\n")
    sys.exit(0)
sys.exit("unexpected method " + method)
"""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            s3tool = root / "s3tool.py"
            s3tool.write_text(s3tool_src)
            fakebin = root / "bin"
            fakebin.mkdir()
            state = root / "state.json"
            log = root / "curl.jsonl"
            write_exec(
                fakebin / "curl",
                fake_curl.replace("__STATE__", json.dumps(str(state)))
                        .replace("__LOG__", json.dumps(str(log))))
            env = dict(os.environ)
            env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"

            # Build the call explicitly: cmd, base, bucket, region, config, prefix.
            def s3(cmd, prefix, keys):
                state.write_text(json.dumps(keys))
                if log.exists():
                    log.unlink()
                return subprocess.run(
                    [sys.executable, str(s3tool), cmd,
                     "http://127.0.0.1:8333", "lakehouse", "us-east-1",
                     str(root / "curl.conf"), prefix],
                    capture_output=True, text=True, env=env, timeout=30,
                )

            count = s3("count", "p/", ["p/a", "p/b", "q/c", "p/a&<b>"])
            self.assertEqual(count.returncode, 0, count.stderr)
            self.assertEqual(count.stdout, "3\n")

            many = [f"p/k{i:04d}" for i in range(1204)] + ["q/keep"]
            paged = s3("count", "p/", many)
            self.assertEqual(paged.returncode, 0, paged.stderr)
            self.assertEqual(paged.stdout, "1204\n")
            paged_records = [json.loads(line)
                             for line in log.read_text().splitlines()]
            get_urls = [r["url"] for r in paged_records
                        if r["method"] == "GET"]
            self.assertGreaterEqual(len(get_urls), 3)
            self.assertTrue(any("continuation-token=" in u for u in get_urls))

            env["FAKE_S3_NO_TOKEN"] = "1"
            state.write_text(json.dumps([f"p/k{i}" for i in range(600)]))
            truncated = subprocess.run(
                [sys.executable, str(s3tool), "count",
                 "http://127.0.0.1:8333", "lakehouse", "us-east-1",
                 str(root / "curl.conf"), "p/"],
                capture_output=True, text=True, env=env, timeout=30,
            )
            self.assertNotEqual(truncated.returncode, 0)
            self.assertIn("truncated without a new continuation token",
                          truncated.stderr)
            env.pop("FAKE_S3_NO_TOKEN", None)

            version = s3("version", "p/", [
                "p/_delta_log/00000000000000000000.json",
                "p/_delta_log/00000000000000000002.json",
                "p/_delta_log/_last_checkpoint",
                "p/part-00000.snappy.parquet",
            ])
            self.assertEqual(version.returncode, 0, version.stderr)
            self.assertEqual(version.stdout, "log_files=2 max_version=2\n")

            keys = [f"p/k{i:04d}" for i in range(1204)] + ["p/a&<b>", "q/keep"]
            deleted = s3("delete", "p/", keys)
            self.assertEqual(deleted.returncode, 0, deleted.stderr)
            self.assertEqual(deleted.stdout, "deleted=1205 remaining=0\n")
            records = [json.loads(line) for line in log.read_text().splitlines()]
            batches = [r["deleted"] for r in records if "deleted" in r]
            self.assertEqual(batches, [1000, 205])
            self.assertEqual(json.loads(state.read_text()), ["q/keep"])
            post = [r for r in records if r["method"] == "POST"][0]
            self.assertIn("?delete=", post["url"])
            self.assertTrue(any(a.startswith("Content-MD5:") for a in post["args"]))
            self.assertIn("--data-binary", post["args"])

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

    def test_pf_stop_ignores_reused_pid_and_kills_only_matching_port_forward(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "NS=stardelt\n"
                "SCRATCH_NS=spike-delta-migration\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                + bash_function("pf_stop") + "\n"
                "sleep 30 &\n"
                "old=$!\n"
                "printf '%s\\n' \"$old\" > \"$tmp/pf-old.pid\"\n"
                "pf_stop old\n"
                "kill -0 \"$old\"\n"
                "kill \"$old\" 2>/dev/null || true\n"
                "wait \"$old\" 2>/dev/null || true\n"
                "bash -c 'exec -a \"kubectl -n stardelt port-forward svc/s3 18000:8333\" sleep 30' &\n"
                "cur=$!\n"
                "printf '%s\\n' \"$cur\" > \"$tmp/pf-cur.pid\"\n"
                "sleep 0.2\n"
                "pf_stop cur\n"
                "if kill -0 \"$cur\" 2>/dev/null; then exit 7; fi\n"
                "echo ok\n"
            )
            result = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True,
                timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), "ok")

    def test_run_trino_phase_gates_every_query_before_client(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            (tmp / "req.json").write_text(json.dumps([
                {"label": "q1", "sql": "SELECT 1"},
                {"label": "q2", "sql": "SELECT 2"},
                {"label": "q3", "sql": "SELECT 3"},
            ]))
            client_log = tmp / "client.log"
            (tmp / "trino_client.py").write_text(
                "import json, sys\n"
                f"with open({str(client_log)!r}, 'a') as f:\n"
                "    f.write('client\\n')\n"
                "arr = json.load(sys.stdin)\n"
                "print(json.dumps([{'label': x.get('label'), 'rows': []} "
                "for x in arr]))\n"
            )
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "NAME=spike-delta-migration\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                "TRINO_PORT=1234\n"
                "QUERY_TIMEOUT=180\n"
                "TOKEN_SAFETY_MARGIN=30\n"
                'log() { echo "$*" >> "$tmp/log"; }\n'
                "ensure_catalog_token_fresh() {\n"
                '  printf "%s\\n" "$*" >> "$tmp/gate.log"\n'
                '  [ ! -f "$tmp/gate-fail" ]\n'
                "}\n"
                + bash_function("run_trino_phase") + "\n"
                'run_trino_phase qa "$tmp/req.json" "$tmp/out.json"\n'
            )
            result = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True,
                timeout=60,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((tmp / "gate.log").read_text().splitlines(), [
                "Trino qa query 1/3 210 yes",
                "Trino qa query 2/3 210 yes",
                "Trino qa query 3/3 210 yes",
            ])
            self.assertEqual(len(client_log.read_text().splitlines()), 3)
            self.assertEqual(
                [x["label"] for x in json.loads((tmp / "out.json").read_text())],
                ["q1", "q2", "q3"],
            )

            (tmp / "gate.log").unlink()
            client_log.unlink()
            (tmp / "out.json").unlink()
            (tmp / "gate-fail").write_text("")
            failed = subprocess.run(
                ["bash", str(harness)], capture_output=True, text=True,
                timeout=60,
            )
            self.assertNotEqual(failed.returncode, 0)
            self.assertEqual((tmp / "gate.log").read_text().splitlines(), [
                "Trino qa query 1/3 210 yes",
            ])
            self.assertFalse(client_log.exists())
            self.assertFalse((tmp / "out.json").exists())

    def test_cleanup_stops_workloads_before_lakekeeper_and_s3_verification(self):
        for label, stuck in (("deleted", False), ("pod-still-running", True)):
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                state = root / "state"
                state.mkdir()
                tmp = state / "tmp"
                tmp.mkdir()
                fakebin = root / "bin"
                fakebin.mkdir()
                write_exec(fakebin / "kubectl", """#!/usr/bin/env python3
import os, sys
args = sys.argv[1:]
state = os.environ["FAKE_CLEANUP_STATE"]
with open(os.path.join(state, "events"), "a") as f:
    f.write("kubectl " + " ".join(args) + "\\n")
def exists(name):
    return os.path.exists(os.path.join(state, name))
def drop(name):
    try:
        os.unlink(os.path.join(state, name))
    except FileNotFoundError:
        pass
if "get" in args and "namespace" in args:
    if "-l" in args:
        if exists("ns-exists"):
            print("spike-delta-migration")
        sys.exit(0)
    if "spike-delta-migration" in args:
        if exists("ns-exists"):
            if exists("ns-terminating"):
                if not exists("ns-polled"):
                    open(os.path.join(state, "ns-polled"), "w").write("1")
                    sys.exit(0)
                drop("ns-exists")
                drop("ns-terminating")
                drop("pod-running")
                sys.exit(1)
            sys.exit(0)
        sys.exit(1)
    sys.exit(0)
if "delete" in args and "namespace" in args:
    if os.environ.get("FAKE_NS_STUCK") != "1" and exists("ns-exists"):
        open(os.path.join(state, "ns-terminating"), "w").write("1")
    sys.exit(0)
if "get" in args and "networkpolicy" in args:
    sys.exit(1)
sys.exit(0)
""")
                (state / "ns-exists").write_text("1")
                (state / "pod-running").write_text("1")
                (state / "lk-namespace").write_text("1")
                (state / "s3-keys").write_text("1")
                harness = root / "harness.sh"
                harness.write_text(
                    "set -euo pipefail\n"
                    "NAME=spike-delta-migration\n"
                    "NS=stardelt\n"
                    "SCRATCH_NS=spike-delta-migration\n"
                    "SCRATCH_PREFIX=warehouse/spike-delta-migration-test\n"
                    "NETPOL=spike-delta-migration-lakekeeper\n"
                    "SPIKE_LABEL=stardelt.io/spike\n"
                    "SPIKE_VALUE=delta-migration\n"
                    "ICEBERG_NS=spike_delta_migration\n"
                    "LK_PREFIX=warehouse-prefix\n"
                    "CLEANUP_TIMEOUT=1\n"
                    "CLEANUP_DONE=no\n"
                    "NS_CREATED=yes\n"
                    "NETPOL_CREATED=no\n"
                    "LK_NS_CREATED=yes\n"
                    "S3_PREFIX_EMPTY=yes\n"
                    f"STATE={shlex.quote(str(state))}\n"
                    f"tmp={shlex.quote(str(tmp))}\n"
                    'log() { echo "$NAME: $*" >> "$STATE/log"; }\n'
                    "pf_stop() { :; }\n"
                    "lk_detail() { echo detail; }\n"
                    "lk_call() {\n"
                    '  local method="$1" path="$2"\n'
                    '  echo "lk $method $path" >> "$STATE/events"\n'
                    '  if [ "$method" = GET ]; then\n'
                    '    if [ -f "$STATE/lk-namespace" ]; then\n'
                    '      printf \'{"properties":{"stardelt.io/spike":"delta-migration"}}\\n\' > "$tmp/lk-out.json"\n'
                    "      echo 200\n"
                    "    else\n"
                    '      printf \'{"error":{"message":"not found"}}\\n\' > "$tmp/lk-out.json"\n'
                    "      echo 404\n"
                    "    fi\n"
                    '  elif [ "$method" = DELETE ]; then\n'
                    '    if [[ "$path" != */tables/* ]]; then\n'
                    '      if [ -f "$STATE/pod-running" ]; then\n'
                    '        echo "running pod recreated table" >> "$STATE/log"\n'
                    '        : > "$STATE/lk-namespace"\n'
                    "      else\n"
                    '        rm -f "$STATE/lk-namespace"\n'
                    "      fi\n"
                    "    fi\n"
                    '    printf \'{}\\n\' > "$tmp/lk-out.json"\n'
                    "    echo 204\n"
                    "  fi\n"
                    "}\n"
                    "s3_cmd() {\n"
                    '  echo "s3 $1 $2" >> "$STATE/events"\n'
                    '  if [ "$1" = delete ]; then\n'
                    '    if [ -f "$STATE/pod-running" ]; then\n'
                    '      echo "running pod recreated S3 objects" >> "$STATE/log"\n'
                    '      echo 1 > "$STATE/s3-keys"\n'
                    "    else\n"
                    '      echo 0 > "$STATE/s3-keys"\n'
                    "    fi\n"
                    '    echo "deleted=1 remaining=0"\n'
                    '  elif [ "$1" = count ]; then\n'
                    '    cat "$STATE/s3-keys"\n'
                    "  fi\n"
                    "}\n"
                    + bash_function("cleanup_s3_prefix") + "\n"
                    + bash_function("lk_cleanup_scratch") + "\n"
                    + bash_function("run_cleanup") + "\n"
                    "rc=0\n"
                    "run_cleanup || rc=$?\n"
                    'echo "rc=$rc"\n'
                    'if [ "$rc" = 0 ]; then echo cleanup=yes; fi\n'
                )
                env = dict(os.environ)
                env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
                env["FAKE_CLEANUP_STATE"] = str(state)
                if stuck:
                    env["FAKE_NS_STUCK"] = "1"
                result = subprocess.run(
                    ["bash", str(harness)], env=env,
                    capture_output=True, text=True, timeout=60,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                events = (state / "events").read_text().splitlines()
                log_text = (state / "log").read_text()
                first_lk = next(i for i, e in enumerate(events)
                                if e.startswith("lk GET"))
                first_s3 = next(i for i, e in enumerate(events)
                                if e.startswith("s3 delete"))
                delete_ns = next(i for i, e in enumerate(events)
                                 if e.startswith("kubectl delete namespace"))
                self.assertLess(delete_ns, first_lk, label)
                self.assertLess(delete_ns, first_s3, label)
                if not stuck:
                    self.assertEqual(result.stdout.splitlines(),
                                     ["rc=0", "cleanup=yes"], label)
                    self.assertFalse((state / "ns-exists").exists())
                    self.assertFalse((state / "pod-running").exists())
                    self.assertFalse((state / "lk-namespace").exists())
                    self.assertEqual((state / "s3-keys").read_text().strip(), "0")
                    self.assertNotIn("running pod recreated", log_text)
                else:
                    self.assertEqual(result.stdout.strip(), "rc=1", label)
                    self.assertNotIn("cleanup=yes", result.stdout + result.stderr)
                    self.assertTrue((state / "pod-running").exists())
                    self.assertTrue((state / "lk-namespace").exists())
                    self.assertEqual((state / "s3-keys").read_text().strip(), "1")
                    self.assertIn("running pod recreated table", log_text)
                    self.assertIn("running pod recreated S3 objects", log_text)
                    self.assertIn(
                        "cleanup namespace spike-delta-migration still exists "
                        "after 1s", log_text)
                    self.assertIn(
                        "cleanup Iceberg namespace spike_delta_migration still "
                        "present (HTTP 200)", log_text)
                    self.assertIn(
                        "cleanup s3 prefix warehouse/spike-delta-migration-test/ "
                        "still has keys: 1", log_text)

    def test_cleanup_time_401_with_namespace_gone_completes_single_pass(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tmp = root / "tmp"
            tmp.mkdir()
            for name, value in (
                ("client-id", "fake-client-id"),
                ("client-secret", "fake-client-secret"),
                ("lk-auth", "Authorization: Bearer OLD_TOKEN\n"),
                ("catalog-token", "OLD_TOKEN"),
                ("token.json", json.dumps({"access_token": "OLD_TOKEN"})),
                ("pf-lakekeeper.port", "18080"),
            ):
                (tmp / name).write_text(value)
            fakebin = root / "bin"
            fakebin.mkdir()
            write_exec(fakebin / "kubectl", KUBECTL_SHIM)
            write_exec(fakebin / "curl", """#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
url = next((a for a in args if a.startswith(("http://", "https://"))), args[-1])
method = args[args.index("-X") + 1] if "-X" in args else "GET"
out = args[args.index("-o") + 1] if "-o" in args else None
has_w = "-w" in args

def emit(body, code):
    if out:
        open(out, "w").write(body if isinstance(body, str) else json.dumps(body))
    if has_w:
        sys.stdout.write(code)

if "/token" in url:
    with open(os.environ["FAKE_CURL_CALLS"] + ".tokens", "a") as f:
        f.write("token\\n")
    emit({"access_token": "REFRESHED_TOKEN_XYZ", "expires_in": 300}, "200")
    sys.exit(0)
count_path = os.environ["FAKE_CURL_CALLS"] + ".catcount"
n = int(open(count_path).read()) if os.path.exists(count_path) else 0
open(count_path, "w").write(str(n + 1))
if n == 0:
    emit({"error": {"message": "token expired"}}, "401")
    sys.exit(0)
state_path = os.environ["FAKE_CURL_CALLS"] + ".lk-deleted"
if method == "GET" and url.endswith("/namespaces/spike_delta_migration"):
    if os.path.exists(state_path):
        emit({"error": {"message": "not found"}}, "404")
    else:
        emit({"namespace": ["spike_delta_migration"],
              "properties": {"stardelt.io/spike": "delta-migration"}}, "200")
    sys.exit(0)
if method == "DELETE":
    if "/tables/" not in url:
        open(state_path, "w").write("deleted")
    emit("{}", "204")
    sys.exit(0)
emit("{}", "200")
""")
            kubectl_calls = root / "kubectl.calls"
            curl_calls = root / "curl.calls"
            harness = root / "harness.sh"
            harness.write_text(
                "set -euo pipefail\n"
                "NAME=spike-delta-migration\n"
                "NS=stardelt\n"
                "SCRATCH_NS=spike-delta-migration\n"
                "NETPOL=spike-delta-migration-lakekeeper\n"
                "SPIKE_LABEL=stardelt.io/spike\n"
                "SPIKE_VALUE=delta-migration\n"
                "ICEBERG_NS=spike_delta_migration\n"
                "LK_PREFIX=warehouse-prefix\n"
                "BOOTSTRAP_TOKEN_URL=http://127.0.0.1:9/token\n"
                "CLEANUP_TIMEOUT=1\n"
                "CLEANUP_DONE=no\n"
                "NS_CREATED=yes\n"
                "NETPOL_CREATED=no\n"
                "LK_NS_CREATED=yes\n"
                "S3_PREFIX_EMPTY=no\n"
                "SPIKE_ENV_CREATED=yes\n"
                "TRINO_DEPLOYED=yes\n"
                f"tmp={shlex.quote(str(tmp))}\n"
                'log() { echo "$NAME: $*" >> "$tmp/log"; }\n'
                "pf_stop() { :; }\n"
                + bash_function("bootstrap_auth") + "\n"
                + bash_function("update_spike_env_secret") + "\n"
                + bash_function("lk_call") + "\n"
                + bash_function("lk_cleanup_scratch") + "\n"
                + bash_function("run_cleanup") + "\n"
                "rc=0\n"
                "run_cleanup || rc=$?\n"
                "echo rc=$rc\n"
                'if [ "$rc" = 0 ]; then echo cleanup=yes; fi\n'
            )
            env = dict(os.environ)
            env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
            env["FAKE_CALLS"] = str(kubectl_calls)
            env["FAKE_CURL_CALLS"] = str(curl_calls)
            result = subprocess.run(
                ["bash", str(harness)], env=env,
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.splitlines(),
                             ["rc=0", "cleanup=yes"])
            self.assertEqual((tmp / "catalog-token").read_text(),
                             "REFRESHED_TOKEN_XYZ")
            self.assertIn("REFRESHED_TOKEN_XYZ",
                          (tmp / "lk-auth").read_text())
            self.assertEqual(
                (root / "curl.calls.tokens").read_text().splitlines(),
                ["token"],
            )
            self.assertEqual(
                (root / "curl.calls.catcount").read_text().strip(), "8")
            self.assertEqual(
                (root / "curl.calls.lk-deleted").read_text(), "deleted")
            calls = kubectl_calls.read_text()
            self.assertNotIn("replace -f -", calls)
            self.assertNotIn("rollout restart", calls)
            self.assertNotIn("create secret", calls)
            log_text = (tmp / "log").read_text()
            self.assertIn("cleanup namespace=spike-delta-migration ok", log_text)
            self.assertIn(
                "cleanup iceberg-namespace=spike_delta_migration ok", log_text)
            self.assertNotIn("could not update spike-env", log_text)
            self.assertNotIn("precheck answered 000", log_text)

    def test_create_failure_after_server_write_still_cleans_owned_objects(self):
        cases = [
            ("namespace", {
                "FAKE_CURL_MODE": "iceberg_owned_ok",
                "FAKE_CREATE_FAIL_KIND": "Namespace",
            }, {
                "namespace-spike-delta-migration",
            }, "simulated create failure after writing Namespace/"
                 "spike-delta-migration"),
            ("networkpolicy", {
                "FAKE_CURL_MODE": "iceberg_owned_ok",
                "FAKE_CREATE_FAIL_KIND": "NetworkPolicy",
            }, {
                "namespace-spike-delta-migration",
                "networkpolicy-spike-delta-migration-lakekeeper",
            }, "simulated create failure after writing NetworkPolicy/"
                 "spike-delta-migration-lakekeeper"),
            ("lakekeeper-namespace", {
                "FAKE_CURL_MODE": "iceberg_create_fail_after_write",
            }, set(), "creating Iceberg namespace spike_delta_migration "
                      "answered 500"),
        ]
        for label, env_extra, created_files, expected_error in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                fakebin = root / "bin"
                fakebin.mkdir()
                write_exec(fakebin / "git", GIT_SHIM)
                write_exec(fakebin / "kubectl", KUBECTL_SHIM)
                write_exec(fakebin / "curl", CURL_SHIM)
                scratch = root / "scratch"
                scratch.mkdir()
                state = root / "state"
                state.mkdir()
                calls = root / "kubectl.calls"
                curl_calls = root / "curl.calls"
                env = dict(os.environ)
                for key in ("NS", "NAMESPACE", "SCRATCH_NS", "SCRATCH_PREFIX",
                            "ICEBERG_NS"):
                    env.pop(key, None)
                env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
                env["TMPDIR"] = str(scratch)
                env["FAKE_CALLS"] = str(calls)
                env["FAKE_CURL_CALLS"] = str(curl_calls)
                env["FAKE_STATE_DIR"] = str(state)
                env.update(env_extra)
                result = subprocess.run(
                    [str(SCRIPT)], cwd=PLATFORM, env=env,
                    capture_output=True, text=True, timeout=60,
                )
                self.assertNotEqual(result.returncode, 0, label)
                self.assertEqual(result.stdout, "", label)
                self.assertNotIn("cleanup=yes", result.stdout + result.stderr)
                self.assertIn(expected_error, result.stderr, label)
                for name in created_files:
                    self.assertFalse((state / name).exists(), f"{label}: {name}")
                self.assertEqual(list(state.iterdir()), [], label)
                self.assertFalse(
                    Path(str(curl_calls) + ".iceberg").exists(), label)
                curl_requests = [json.loads(line) for line in
                                 curl_calls.read_text().splitlines()]
                deletes = [
                    args[args.index("-X") + 1]
                    for args in curl_requests if "-X" in args
                ]
                self.assertIn("DELETE", deletes, label)
                self.assertTrue(any(
                    any(a.endswith("/namespaces/spike_delta_migration")
                        for a in args) for args in curl_requests), label)
                self.assertEqual(list(scratch.iterdir()), [], label)
                if label != "lakekeeper-namespace":
                    self.assertIn(
                        "cleanup namespace=spike-delta-migration ok",
                        result.stderr, label)
                if label == "networkpolicy":
                    self.assertIn(
                        "cleanup networkpolicy=spike-delta-migration-lakekeeper ok",
                        result.stderr, label)
                self.assertIn(
                    "cleanup iceberg-namespace=spike_delta_migration ok",
                    result.stderr, label)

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
            kubectl.write_text(
                "#!/usr/bin/env bash\n"
                'case "$*" in\n'
                '  *"get networkpolicy -l"*) echo spike-delta-migration-lakekeeper ;;\n'
                "esac\n"
                "exit 0\n"
            )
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
                "SPIKE_LABEL=stardelt.io/spike\n"
                "SPIKE_VALUE=delta-migration\n"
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
