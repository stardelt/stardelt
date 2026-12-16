"""Static and behavioural contract tests for the Delta Sharing spike (#3688).

The measurements themselves are made on the lab by `make spike-delta-sharing`. These
tests cover what CI can prove without a cluster: the Makefile target, script syntax,
the embedded Python compiling and answering the protocol, the R1-R6 writers, the
scratch-namespace refusal list and ownership label check, refusal of an existing
unlabelled scratch namespace without a delete call, the drift/behind and cleanup
guards, and redaction of the bearer token, SeaweedFS keys and the pull-secret token.
Standard library only, like the other tests here.
"""
import json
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
  rev-list) echo "${FAKE_BEHIND:-0}" ;;
  diff) printf '%s' "${FAKE_DIFF:-}" ;;
  *) exit 2 ;;
esac
"""

KUBECTL_SHIM = """#!/usr/bin/env python3
import json, os, sys

args = sys.argv[1:]
with open(os.environ["FAKE_CALLS"], "a") as f:
    f.write(" ".join(args) + "\\n")

state_path = os.environ["FAKE_STATE"]
scratch = os.environ.get("FAKE_SCRATCH_NS", "spike-delta-sharing")


def load():
    try:
        return json.load(open(state_path))
    except Exception:
        return {"exists": False, "labeled": False}


def save(state):
    json.dump(state, open(state_path, "w"))


verb = None
vi = 0
for v in ("get", "delete", "create", "replace", "label", "apply",
          "exec", "rollout", "describe", "logs"):
    if v in args:
        verb = v
        vi = args.index(v)
        break
if verb is None:
    sys.exit(0)

rest = args[vi + 1:]

if verb == "get":
    out_mode = None
    selector = None
    pos = []
    i = 0
    while i < len(rest):
        a = rest[i]
        if a in ("-o", "--output") and i + 1 < len(rest):
            out_mode = rest[i + 1]
            i += 2
        elif a == "-l" and i + 1 < len(rest):
            selector = rest[i + 1]
            i += 2
        elif a.startswith("-"):
            i += 1
        else:
            pos.append(a)
            i += 1
    kind = pos[0].split(".")[0] if pos else ""
    name = pos[1] if len(pos) > 1 else ""
    if kind == "namespace":
        state = load()
        if name:
            if name == scratch:
                if state["exists"]:
                    if out_mode and "jsonpath" in out_mode:
                        if state["labeled"]:
                            print(os.environ.get("FAKE_NAMESPACE_OWNER", "delta-sharing"))
                        else:
                            print("")
                    sys.exit(0)
                sys.stderr.write(
                    'Error from server (NotFound): namespaces "%s" not found\\n' % name)
                sys.exit(1)
            sys.exit(0)
        if selector == "stardelt.io/spike=delta-sharing":
            if state["exists"] and state["labeled"]:
                print(scratch)
            sys.exit(0)
        sys.exit(0)
    sys.exit(0)

if verb == "create":
    if "namespace" in rest:
        state = load()
        if state["exists"]:
            sys.stderr.write("already exists\\n")
            sys.exit(1)
        save({"exists": True, "labeled": False})
        sys.exit(0)
    sys.exit(0)

if verb == "label":
    if os.environ.get("FAKE_FAIL_LABEL") == "1":
        sys.stderr.write("injected label failure\\n")
        sys.exit(1)
    state = load()
    state["labeled"] = True
    save(state)
    sys.exit(0)

if verb == "delete":
    if "namespace" in rest:
        state = load()
        state["exists"] = False
        state["labeled"] = False
        save(state)
    sys.exit(0)

if verb == "apply":
    if os.environ.get("FAKE_FAIL_APPLY") == "1":
        sys.stderr.write("injected apply failure\\n")
        sys.exit(1)
    sys.exit(0)

sys.exit(0)
"""

STUB_MODULES = {
    "boto3.py": (
        "class _Client:\n"
        "    def __init__(self, endpoint):\n"
        "        self.endpoint = endpoint\n"
        "    def generate_presigned_url(self, op, Params=None, ExpiresIn=0):\n"
        "        if self.endpoint.endswith(':1'):\n"
        "            return 'http://127.0.0.1:1/bucket/key?X-Amz-Signature=deadbeef'\n"
        "        return '%s/%s/%s?X-Amz-Algorithm=AWS4&X-Amz-Signature=deadbeef' % (\n"
        "            self.endpoint, Params['Bucket'], Params['Key'])\n"
        "    def put_object(self, **kwargs):\n"
        "        return {}\n"
        "def client(service, endpoint_url=None, **kwargs):\n"
        "    return _Client(endpoint_url or '')\n"
    ),
    "botocore/__init__.py": "",
    "botocore/config.py": "class Config:\n    def __init__(self, *a, **kw): pass\n",
    "pyarrow/__init__.py": (
        "class Table:\n"
        "    def __init__(self, rows): self.rows = rows\n"
        "    @classmethod\n"
        "    def from_pylist(cls, rows, schema=None): return cls(rows)\n"
        "def schema(*a, **kw): return object()\n"
        "def field(*a, **kw): return object()\n"
        "def string(): return object()\n"
        "def int64(): return object()\n"
    ),
    "pyarrow/parquet.py": (
        "def write_table(table, where):\n"
        "    where.write(b'deletes')\n"
    ),
    "pyiceberg/__init__.py": "",
    "pyiceberg/manifest.py": (
        "import types\n"
        "class _EnumVal:\n"
        "    def __init__(self, name): self.name = name\n"
        "    def __eq__(self, o): return isinstance(o, _EnumVal) and o.name == self.name\n"
        "    def __ne__(self, o): return not self.__eq__(o)\n"
        "class DataFileContent:\n"
        "    DATA = _EnumVal('DATA')\n"
        "    POSITION_DELETES = _EnumVal('POSITION_DELETES')\n"
        "class FileFormat:\n"
        "    PARQUET = _EnumVal('PARQUET')\n"
        "class ManifestContent:\n"
        "    DELETES = _EnumVal('DELETES')\n"
        "    DATA = _EnumVal('DATA')\n"
        "class ManifestEntryStatus:\n"
        "    ADDED = _EnumVal('ADDED')\n"
        "class DataFile:\n"
        "    @classmethod\n"
        "    def from_args(cls, **kw):\n"
        "        return types.SimpleNamespace(\n"
        "            content=kw['content'], file_path=kw['file_path'],\n"
        "            file_format=kw['file_format'], record_count=kw['record_count'],\n"
        "            file_size_in_bytes=kw['file_size_in_bytes'],\n"
        "            partition=kw['partition'], spec_id=0)\n"
        "class ManifestEntry:\n"
        "    @classmethod\n"
        "    def from_args(cls, **kw): return types.SimpleNamespace(**kw)\n"
        "class ManifestWriterV2:\n"
        "    def __init__(self, **kw): pass\n"
    ),
    "pyiceberg/schema.py": "class Schema:\n    def __init__(self, *a, **kw): pass\n",
    "pyiceberg/typedef.py": "class Record:\n    def __init__(self, *a, **kw): pass\n",
    "pyiceberg/types.py": (
        "class LongType: pass\n"
        "class StringType: pass\n"
        "class NestedField:\n"
        "    def __init__(self, *a, **kw): pass\n"
    ),
    "pyiceberg/table/__init__.py": "class Operation:\n    APPEND = 'append'\n",
    "pyiceberg/table/update/__init__.py": "",
    "pyiceberg/table/update/snapshot.py": (
        "class _FastAppendFiles:\n"
        "    def __init__(self, **kw): self.kw = kw\n"
        "    def set_delete_file(self, data_file):\n"
        "        self.data_file = data_file\n"
        "        return self\n"
        "    def commit(self): pass\n"
    ),
    "pyiceberg/catalog.py": (
        "import types\n"
        "from pyiceberg.manifest import DataFileContent, FileFormat\n"
        "class FakeData:\n"
        "    def __init__(self, table):\n"
        "        self.content = DataFileContent.DATA\n"
        "        self.file_path = 's3://sharing/warehouse/spike/%s/data/f.parquet' % table\n"
        "        self.record_count = 2\n"
        "        self.file_size_in_bytes = 128\n"
        "        self.partition = {}\n"
        "        self.file_format = FileFormat.PARQUET\n"
        "class FakeTask:\n"
        "    def __init__(self, datafile):\n"
        "        self.file = datafile\n"
        "        self.delete_files = []\n"
        "class FakeScan:\n"
        "    def __init__(self, table): self.table = table\n"
        "    def plan_files(self):\n"
        "        return iter([FakeTask(FakeData(self.table.name()[1]))])\n"
        "class _Frame:\n"
        "    def __init__(self, rows): self.num_rows = rows\n"
        "class FakeInspect:\n"
        "    def __init__(self, table): self.table = table\n"
        "    def delete_files(self):\n"
        "        return _Frame(1 if self.table.name()[1] == 'events_mor' else 0)\n"
        "class FakeTable:\n"
        "    def __init__(self, name):\n"
        "        self._name = tuple(name.split('.'))\n"
        "        self.metadata = types.SimpleNamespace(\n"
        "            table_uuid='00000000-0000-0000-0000-000000000001', snapshots=[])\n"
        "        self.io = object()\n"
        "    def name(self): return self._name\n"
        "    def append(self, table): self.metadata.snapshots.append('snap')\n"
        "    def current_snapshot(self): return None\n"
        "    def scan(self): return FakeScan(self)\n"
        "    @property\n"
        "    def inspect(self): return FakeInspect(self)\n"
        "    def transaction(self):\n"
        "        class _Tx:\n"
        "            def __enter__(self):\n"
        "                self.table_metadata = types.SimpleNamespace(spec=lambda: None)\n"
        "                return self\n"
        "            def __exit__(self, *a): return False\n"
        "        return _Tx()\n"
        "class FakeCatalog:\n"
        "    def __init__(self): self.tables = {}\n"
        "    def list_namespaces(self): return []\n"
        "    def create_namespace(self, ns): pass\n"
        "    def create_table(self, name, schema=None, properties=None):\n"
        "        t = FakeTable(name)\n"
        "        self.tables[name] = t\n"
        "        return t\n"
        "    def load_table(self, name): return self.tables[name]\n"
        "_CATALOG = FakeCatalog()\n"
        "def load_catalog(*a, **kw): return _CATALOG\n"
    ),
    "delta_sharing.py": (
        "import json, urllib.error, urllib.request\n"
        "class _FakeDF:\n"
        "    def iterrows(self):\n"
        "        yield 0, {'id': 1, 'note': 'alpha'}\n"
        "        yield 1, {'id': 2, 'note': 'beta'}\n"
        "def load_as_pandas(url):\n"
        "    base, table = url.split('#', 1)\n"
        "    profile = json.load(open(base))\n"
        "    endpoint = profile['endpoint'].rstrip('/')\n"
        "    share, schema, table_name = table.split('.')\n"
        "    root = '%s/shares/%s/schemas/%s/tables/%s' % (endpoint, share, schema, table_name)\n"
        "    auth = {'Authorization': 'Bearer ' + profile['bearerToken']}\n"
        "    with urllib.request.urlopen(\n"
        "            urllib.request.Request(root + '/metadata', headers=auth), timeout=10) as r:\n"
        "        meta_body = r.read().decode()\n"
        "    lines = [json.loads(l) for l in meta_body.splitlines() if l.strip()]\n"
        "    if [list(o.keys())[0] for o in lines] != ['protocol', 'metaData']:\n"
        "        raise AssertionError('unexpected metadata actions')\n"
        "    if lines[1]['metaData']['name'] != table_name:\n"
        "        raise AssertionError('misnamed table: %r' % lines[1]['metaData']['name'])\n"
        "    body = json.dumps({'predicateHints': [], 'limitHint': None,\n"
        "                       'version': 0, 'timestamp': 0}).encode()\n"
        "    hdrs = dict(auth, **{'Content-Type': 'application/json'})\n"
        "    req = urllib.request.Request(root + '/query', data=body, headers=hdrs,\n"
        "                                 method='POST')\n"
        "    with urllib.request.urlopen(req, timeout=10) as r:\n"
        "        query_body = r.read().decode()\n"
        "    qlines = [json.loads(l) for l in query_body.splitlines() if l.strip()]\n"
        "    files = [o['file'] for o in qlines if 'file' in o]\n"
        "    if not files or 'X-Amz-Signature=' not in files[0]['url']:\n"
        "        raise AssertionError('missing presigned file action')\n"
        "    return _FakeDF()\n"
    ),
}


def write_stubs(root):
    for rel, body in STUB_MODULES.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body)


class SpikeDeltaSharingContract(unittest.TestCase):
    def run_script(self, env_extra, tmp_parent):
        tmp = tmp_parent / "tmp"
        tmp.mkdir()
        fakebin = tmp_parent / "bin"
        fakebin.mkdir()
        write_exec(fakebin / "git", GIT_SHIM)
        write_exec(fakebin / "kubectl", KUBECTL_SHIM)
        calls = tmp_parent / "calls"
        state = tmp_parent / "state.json"
        env = dict(os.environ)
        env["PATH"] = f"{fakebin}{os.pathsep}{env.get('PATH', '')}"
        env["TMPDIR"] = str(tmp)
        env["FAKE_CALLS"] = str(calls)
        env["FAKE_STATE"] = str(state)
        env["FAKE_SCRATCH_NS"] = "spike-delta-sharing"
        env.update(env_extra)
        result = subprocess.run(
            ["bash", str(SCRIPT)], cwd=PLATFORM, env=env,
            capture_output=True, text=True, timeout=60,
        )
        called = calls.read_text() if calls.exists() else ""
        return result, called, tmp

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

    def test_embedded_python_compiles(self):
        compile(embedded_python(REDACTOR_MARKER), "redact.py", "exec")
        compile(embedded_python(RUNNER_MARKER), "run.py", "exec")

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
            state = root / "state.json"
            state.write_text(json.dumps({"exists": True, "labeled": False}))
            result, called, _ = self.run_script(
                {"FAKE_NAMESPACE_OWNER": ""}, root
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("refusing to delete it", result.stderr)
            self.assertIn("get namespace spike-delta-sharing", called)
            self.assertNotIn("delete namespace", called)

    def test_drift_or_behind_refuses_before_any_kubectl_call(self):
        for extra in (
            {"FAKE_DIFF": "helm-values/jupyterhub.yaml"},
            {"FAKE_BEHIND": "2"},
        ):
            with self.subTest(extra=extra), tempfile.TemporaryDirectory() as td:
                result, called, _ = self.run_script(extra, Path(td))
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(called, "", called)

    def test_cleanup_label_guard_refuses_to_delete_unlabelled_namespace(self):
        with tempfile.TemporaryDirectory() as td:
            result, called, _ = self.run_script(
                {"FAKE_FAIL_LABEL": "1"}, Path(td)
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("create namespace spike-delta-sharing", called)
            self.assertIn("label namespace spike-delta-sharing", called)
            self.assertNotIn("delete namespace", called)
            self.assertNotIn("cleanup=yes", result.stdout)
            self.assertIn("refusing to delete namespace", result.stderr)

    def test_trap_cleans_up_after_mid_setup_failure(self):
        with tempfile.TemporaryDirectory() as td:
            result, called, _ = self.run_script(
                {"FAKE_FAIL_APPLY": "1"}, Path(td)
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("create namespace spike-delta-sharing", called)
            self.assertIn("delete namespace spike-delta-sharing", called)
            self.assertIn("cleanup=yes", result.stdout)

    def test_r_lines_route_through_redactor_and_hide_secrets(self):
        redactor = embedded_python(REDACTOR_MARKER)
        runner = embedded_python(RUNNER_MARKER)
        text = SCRIPT.read_text()
        for name in (
            "s3-access-key", "s3-secret-key", "bearer-token", "ghcr-token"
        ):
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
            "ghcr-token": "SENTINEL_GHCR_TOKEN_5e8f",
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
                "s3_secret=%s access=%s ghcr=%s\n"
                "http://127.0.0.1:9000/bucket/key?"
                "X-Amz-Credential=%s&X-Amz-Signature=SENTINEL_SIG_XYZ\n"
                % (sentinels["bearer-token"], sentinels["s3-secret-key"],
                   sentinels["s3-access-key"], sentinels["ghcr-token"],
                   sentinels["s3-access-key"])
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

    def test_embedded_server_routes_auth_ndjson_and_refuses_delete_files(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            stubs = root / "stubs"
            stubs.mkdir()
            write_stubs(stubs)
            workdir = root / "work"
            workdir.mkdir()
            script = root / "run.py"
            script.write_text(embedded_python(RUNNER_MARKER))
            env = dict(os.environ)
            env["PYTHONPATH"] = str(stubs)
            env["SPIKE_TMPDIR"] = str(workdir)
            env["S3_ENDPOINT"] = "http://seaweedfs.spike-delta-sharing.svc:8333"
            env["S3_BUCKET"] = "sharing"
            env["S3_ACCESS_KEY"] = "TEST_ACCESS_KEY_123"
            env["S3_SECRET_KEY"] = "TEST_SECRET_KEY_123"
            env["BEARER_TOKEN"] = "TEST_BEARER_TOKEN_123"
            result = subprocess.run(
                [sys.executable, str(script)], env=env,
                capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            lines = {
                line.split(": ", 1)[0]: line
                for line in result.stdout.splitlines()
                if line.startswith(("R1:", "R2:", "R3:", "R4:", "R5:", "R6PREP:"))
            }
            self.assertIn(
                "calls=[GET /delta-sharing/shares/spike/schemas/spike/tables/"
                "events/metadata, POST /delta-sharing/shares/spike/schemas/spike/"
                "tables/events/query]",
                lines["R1"],
            )
            self.assertIn("read_rows=2 rows=[(1,'alpha'),(2,'beta')]", lines["R2"])
            self.assertIn("format=parquet presigned=yes", lines["R2"])
            self.assertIn("delete_files=refused reason=HTTP 409", lines["R4"])
            self.assertIn("DELETE_FILES_UNSUPPORTED", lines["R4"])
            self.assertIn("credential_leak=no", lines["R3"])
            self.assertIn("R6PREP: iceberg=", lines["R6PREP"])
            for secret in (
                env["S3_ACCESS_KEY"], env["S3_SECRET_KEY"], env["BEARER_TOKEN"]
            ):
                self.assertNotIn(secret, result.stdout)
                self.assertNotIn(secret, result.stderr)


if __name__ == "__main__":
    unittest.main()
