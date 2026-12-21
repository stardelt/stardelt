"""`trino_sql` in `journey-fresh-node.sh` treats a finished DDL/DML answer as success (#1874).

The body raised `no rows and no nextUri` for every answer that carried neither `data` nor
`nextUri` — the normal final answer of `create schema`, `create table`, `delete` and `insert`.
`phase_write` therefore reported `✗ write "create schema journey.e2e did not answer"` although
the write had succeeded, and J3 could never pass.

The body hardcodes `https://127.0.0.1:18443/v1/statement`, so the stub below listens there
with a generated self-signed certificate. Nothing else is needed: no Trino, no cluster.
`unittest` (not `pytest` functions) because CI discovers this folder with
`python3 -m unittest discover -s scripts/tests`; the file also runs under `pytest`.
"""

import json
import re
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "journey-fresh-node.sh"
PORT = 18443
STUB = {}


def trino_body():
    """The `trino_sql` Python heredoc — the only one that speaks `/v1/statement`."""
    bodies = re.findall(r"<<'PY'\n(.*?)\nPY\n", SCRIPT.read_text(), re.S)
    matching = [body for body in bodies if "v1/statement" in body]
    if len(matching) != 1:
        raise AssertionError("expected one /v1/statement heredoc, found %d" % len(matching))
    return matching[0]


def answer_for(sql):
    if sql.startswith("select"):
        return {"data": [["3"]]}
    if sql.startswith(("create", "insert", "delete")):
        return {"stats": {"state": "FINISHED"}}
    return {}


class StubHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        payload = json.dumps(answer_for(self.rfile.read(length).decode())).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass


class TrinoSql(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if shutil.which("openssl") is None:
            raise unittest.SkipTest("openssl is not available to make the stub's certificate")
        try:
            socket.create_connection(("127.0.0.1", PORT), timeout=0.2).close()
        except OSError:
            pass
        else:
            raise unittest.SkipTest("127.0.0.1:%d is already bound; the body hardcodes the port" % PORT)

        work = tempfile.TemporaryDirectory(prefix="journey-fresh-node-")
        STUB["work"] = work
        folder = Path(work.name)
        key, cert = folder / "key.pem", folder / "cert.pem"
        made = subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-keyout", str(key), "-out", str(cert), "-subj", "/CN=127.0.0.1"],
            capture_output=True,
        )
        if made.returncode != 0:
            raise AssertionError("openssl req failed: %s" % made.stderr.decode())
        (folder / "body.py").write_text(trino_body())
        (folder / "token").write_text("stub-token")

        server = ThreadingHTTPServer(("127.0.0.1", PORT), StubHandler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        STUB["server"] = server
        STUB["thread"] = thread

    @classmethod
    def tearDownClass(cls):
        if "server" in STUB:
            STUB["server"].shutdown()
            STUB["server"].server_close()
            STUB["thread"].join(timeout=10)
            del STUB["server"], STUB["thread"]
        if "work" in STUB:
            STUB["work"].cleanup()
            del STUB["work"]

    def run_body(self, sql):
        """Run the extracted heredoc body against the stub; no cluster, no Trino."""
        folder = Path(STUB["work"].name)
        return subprocess.run(
            [sys.executable, str(folder / "body.py"), str(folder / "token"), sql],
            capture_output=True, text=True, timeout=60,
        )

    def test_select_prints_the_first_column_of_the_first_row(self):
        done = self.run_body("select current_user")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(done.stdout, "3\n")

    def test_a_finished_ddl_answer_is_success(self):
        done = self.run_body("create schema journey.e2e")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(done.stdout, "")

    def test_an_answer_without_rows_and_without_finished_is_still_an_error(self):
        done = self.run_body("wait for something")
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("no rows and no nextUri", done.stderr)


class MaintenancePrincipal(unittest.TestCase):
    """The write phase creates the owner group's `pipeline-<group>` principal (#2196 J3)."""

    def test_the_write_phase_creates_the_groups_pipeline_principal(self):
        text = SCRIPT.read_text()
        blocks = re.findall(r"<<EOF\n(.*?)\nEOF\n", text, re.S)
        principals = [block for block in blocks if "kind: ServicePrincipal" in block]
        self.assertEqual(
            len(principals),
            2,
            "J1's principal and the maintenance principal are the two the run creates",
        )
        maintenance = [block for block in principals if "pipeline-${GROUP}" in block]
        self.assertEqual(len(maintenance), 1)
        block = maintenance[0]
        self.assertIn("ownerGroup: ${GROUP}", block)
        self.assertIn("purpose: pipeline", block)
        self.assertIn("audiences: [trino, lakekeeper]", block)
        self.assertIn('delete "serviceprincipal/pipeline-${GROUP}"', text)


class CatalogConvergence(unittest.TestCase):
    """J3 converges Catalog/journey into Trino and the bridge before its first statement (#3632)."""

    def test_phase_write_runs_make_catalogs_between_grants_ready_and_the_schema(self):
        text = SCRIPT.read_text()
        start = text.index("phase_write() {")
        end = text.index("# --- X1: the way out", start)
        phase_write = text[start:end]
        lines = phase_write.splitlines()
        grants_ready = next(
            (i for i, line in enumerate(lines) if "wait --for=condition=GrantsReady catalog/journey" in line),
            None,
        )
        catalogs = next(
            (i for i, line in enumerate(lines) if 'make -C "$PLATFORM_DIR" catalogs' in line),
            None,
        )
        schema = next(
            (i for i, line in enumerate(lines) if "schema='create schema if not exists journey.e2e'" in line),
            None,
        )
        self.assertIsNotNone(grants_ready, "phase_write must wait for GrantsReady")
        self.assertIsNotNone(catalogs, 'phase_write must run make -C "$PLATFORM_DIR" catalogs')
        self.assertIsNotNone(schema, "phase_write must create schema journey.e2e")
        self.assertLess(grants_ready, catalogs, "make catalogs must run after GrantsReady")
        self.assertLess(catalogs, schema, "make catalogs must run before the first statement")

    def test_phase_write_guards_make_catalogs_on_the_operator_path(self):
        text = SCRIPT.read_text()
        start = text.index("phase_write() {")
        end = text.index("# --- X1: the way out", start)
        lines = text[start:end].splitlines()
        guard = next(
            (
                i
                for i, line in enumerate(lines)
                if line.lstrip().startswith("if ")
                and "platforminstances.stardelt.io" in line
            ),
            None,
        )
        catalogs = next(
            (i for i, line in enumerate(lines) if 'make -C "$PLATFORM_DIR" catalogs' in line),
            None,
        )
        self.assertIsNotNone(guard, "phase_write must check platforminstances.stardelt.io")
        self.assertIsNotNone(catalogs, "phase_write still has the make catalogs call")
        self.assertLess(guard, catalogs, "the PlatformInstance check must guard make catalogs")
        indent = lambda line: len(line) - len(line.lstrip())
        self.assertGreater(
            indent(lines[catalogs]),
            indent(lines[guard]),
            "make catalogs must be nested under the PlatformInstance guard",
        )

    def test_phase_write_retries_the_first_statement_after_reopening_forward(self):
        text = SCRIPT.read_text()
        start = text.index("phase_write() {")
        end = text.index("# --- X1: the way out", start)
        phase_write = text[start:end]
        lines = phase_write.splitlines()
        schema = phase_write.index("schema='create schema if not exists journey.e2e'")
        self.assertIn("SECONDS + 180", phase_write, "the retry budget is 180 s")
        retry = phase_write.index("while ", schema)
        forward = phase_write.index("trino_forward", retry)
        statement = phase_write.index('trino_sql "$tmp/access-token" "$schema"', retry)
        self.assertLess(forward, statement, "the retry loop reopens the forward before the statement")
        self.assertIn("sleep 3", phase_write[retry:])
        self.assertIn("create schema journey.e2e did not answer:", phase_write[retry:])
        while_line = next(line for line in lines if "while " in line and "SECONDS" in line)
        indent = lambda line: len(line) - len(line.lstrip())
        statement_line = next(
            line for line in lines if 'trino_sql "$tmp/access-token" "$schema"' in line
        )
        self.assertGreater(
            indent(statement_line),
            indent(while_line),
            "the first statement is inside the retry loop",
        )


class ExitReadKeyShape(unittest.TestCase):
    """X1's needle and per-table prefix select the journey's Lakekeeper 0.15 table key (#3654)."""

    def test_phase_exit_read_selects_the_journey_table_key(self):
        try:
            import journey_read
            from test_journey_read import (
                NEW_KEY,
                OLD_KEY,
                OTHER_KEY,
                TWO_PAGES,
                NEAR_MISS_ARCHIVE,
                NEAR_MISS_OTHER_CATALOG,
                make_modules,
            )
        except ImportError:
            sys.path.insert(0, str(SCRIPT.parent))
            try:
                import journey_read
                from scripts.tests.test_journey_read import (
                    NEW_KEY,
                    OLD_KEY,
                    OTHER_KEY,
                    TWO_PAGES,
                    NEAR_MISS_ARCHIVE,
                    NEAR_MISS_OTHER_CATALOG,
                    make_modules,
                )
            finally:
                sys.path.remove(str(SCRIPT.parent))
        text = SCRIPT.read_text()
        start = text.index("phase_exit_read() {")
        end = text.index("# --- J4: a refusal", start)
        block = text[start:end]
        needle = re.search(r"--needle\s+(\S+)", block)
        self.assertIsNotNone(needle, "phase_exit_read must pass --needle")
        self.assertEqual(needle.group(1), "/exit_test-")
        self.assertNotIn("--prefix journey/", block)

        table_prefix = NEW_KEY.split("/metadata/", 1)[0] + "/"
        self.assertRegex(table_prefix, r"^journey/exit_test-[0-9a-f]{32}/$")
        prefix = re.search(r"--prefix\s+(\"[^\"]*\"|\S+)", block)
        self.assertIsNotNone(prefix, "phase_exit_read must pass --prefix")
        self.assertEqual(prefix.group(1), '"$location"')
        self.assertIn("$tmp/exit-read-location", block)

        write_start = text.index("phase_write() {")
        write_end = text.index("# --- X1: the way out", write_start)
        phase_write = text[write_start:write_end]
        self.assertIn('journey.e2e."exit_test$files"', phase_write)
        self.assertIn("file_path", phase_write)
        self.assertIn("journey/exit_test-[0-9a-f]{32}", phase_write)
        self.assertIn("$tmp/exit-read-location", phase_write)

        self.assertFalse(NEAR_MISS_ARCHIVE.startswith(table_prefix))
        self.assertFalse(OTHER_KEY.startswith(table_prefix))
        self.assertFalse(NEAR_MISS_OTHER_CATALOG.startswith(table_prefix))
        self.assertNotIn("/exit_test-", NEAR_MISS_ARCHIVE)
        self.assertNotIn("/exit_test-", OTHER_KEY)
        self.assertIn("/exit_test-", NEAR_MISS_OTHER_CATALOG)

        modules = make_modules(TWO_PAGES, [], 3)
        client = modules["boto3"].client("s3")
        selected = journey_read.newest_metadata(client, "lakehouse", needle.group(1), table_prefix)
        self.assertEqual(selected, NEW_KEY)


if __name__ == "__main__":
    unittest.main()
