"""Offline contract tests for the laptop catalog spike (stardelt/stardelt#77).

The measurements run on the lab via `make spike-laptop-catalog`. These tests cover what
CI can prove without a cluster: the Makefile target, bash syntax, the L1-L7 writers,
literal-safe DuckDB ATTACH/SELECT/INSERT SQL, mixed direct/port-forward URL derivation,
marker-before-create cleanup, the 401/token-lifetime guard, and redaction in printed errors.
Standard library only, like the other tests here.
"""
import os
import re
import subprocess
import sys
import tempfile
import types
import unittest
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[2]
SCRIPT = PLATFORM / "scripts" / "spike-laptop-catalog.sh"
PROBE_MARKER = 'cat > "$tmp/probe.py" <<\'PY\'\n'


def script_text():
    return SCRIPT.read_text()


def probe_program():
    text = script_text()
    start = text.index(PROBE_MARKER) + len(PROBE_MARKER)
    end = text.index("\nPY\n", start)
    return text[start:end]


def load_probe():
    namespace = {"__name__": "spike_laptop_probe_under_test"}
    exec(compile(probe_program(), "probe.py", "exec"), namespace)
    return namespace


class SpikeLaptopCatalogTest(unittest.TestCase):
    def test_makefile_renders_the_script(self):
        result = subprocess.run(
            ["make", "-n", "spike-laptop-catalog"],
            cwd=PLATFORM, capture_output=True, text=True, check=True,
        )
        self.assertIn("NS=stardelt bash scripts/spike-laptop-catalog.sh", result.stdout)

    def test_script_parses(self):
        result = subprocess.run(
            ["bash", "-n", str(SCRIPT)], capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(result.stderr, "")

    def test_l1_to_l7_writers_and_exit_codes(self):
        text = script_text()
        for number in range(1, 8):
            self.assertIn('L%d:' % number, text)
        self.assertIn("exit 3", text)
        self.assertIn("exit 1", text)
        self.assertIn("set -euo pipefail", text)
        self.assertIn("umask 077", text)

    def test_duckdb_attach_uses_literals_and_secret_is_bound(self):
        text = script_text()
        self.assertNotIn("ATTACH ?", text)
        self.assertIn("ATTACH %s AS spike_cat", text)
        self.assertIn("ATTACH %s AS spike_wr", text)
        self.assertIn("CREATE SECRET iceberg_spike (TYPE iceberg, TOKEN ?)", text)
        self.assertIn("CREATE SECRET iceberg_write (TYPE iceberg, TOKEN ?)", text)
        self.assertIn("SELECT count(*) FROM spike_cat.", text)
        self.assertIn("sql_ident_path(ALLOW_TABLE)", text)
        self.assertIn("sql_literal(ALLOW_CATALOG)", text)
        self.assertIn("sql_literal(WRITE_CATALOG)", text)

    def test_mixed_direct_and_port_forward_derivation(self):
        text = script_text()
        self.assertIn('if [ "$CATALOG_DIRECT" != yes ]; then\n  TRANSPORT="catalog:port-forward"', text)
        self.assertIn('if [ "$S3_DIRECT" != yes ]; then\n  TRANSPORT="${TRANSPORT},s3:port-forward"', text)
        self.assertNotIn("if [ \"${#PF_PIDS[@]}\" -gt 0 ]; then\n  TUNNEL_STARTED=yes\n  TRANSPORT=port-forward", text)
        self.assertIn('S3_HEALTH="http://127.0.0.1:${S3_PORT}/"', text)
        self.assertIn('S3_HEALTH="${S3_ENDPOINT%/}/"', text)

    def test_cleanup_markers_written_before_create_and_verified(self):
        text = script_text()
        self.assertLess(text.index('marker("pending-table")'), text.index("create_table(table_ident", text.index('marker("pending-table")')))
        self.assertLess(text.index('marker("pending-namespace")'), text.index("create_namespace(WRITE_SCHEMA)", text.index('marker("pending-namespace")')))
        self.assertIn('marker_exists("created-table") or marker_exists("pending-table")', text)
        self.assertIn('marker_exists("created-namespace") or marker_exists("pending-namespace")', text)
        self.assertIn("list_tables(schema_parts)", text)
        self.assertIn("drop_namespace(WRITE_SCHEMA)", text)
        self.assertIn('if ! run_drop; then drop_ok=no; fi', text)
        self.assertIn("cleanup=no", text)

    def test_marker_failure_is_not_swallowed(self):
        probe = probe_program()
        start = probe.index("def marker(")
        end = probe.index("\n\ndef token_expiry_seconds", start)
        body = probe[start:end]
        self.assertNotIn("except OSError", body)
        self.assertIn("raise OSError", body)

    def test_redaction_and_sql_helpers(self):
        probe = load_probe()
        redact = probe["redact"]
        jwt = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ4In0.abcdefGHIJKLMNOP"
        self.assertNotIn("eyJ", redact("error " + jwt))
        self.assertNotIn("secret-value", redact("Authorization: Bearer secret-value"))
        self.assertNotIn("X-Amz", redact("https://s3/x?X-Amz-Signature=deadbeef&X-Amz-Credential=abc"))
        self.assertNotIn("AKIA1234567890ABCDEF", redact("key AKIA1234567890ABCDEF"))
        self.assertNotIn("s3.session-token-value", redact("s3.session-token=s3.session-token-value"))
        hidden = redact("{'s3.secret-access-key': 'secretkey123', 's3.session-token': 'sessiontoken456'}")
        self.assertNotIn("secretkey123", hidden)
        self.assertNotIn("sessiontoken456", hidden)
        probe["remember_secret"]("opaque-token-value-987")
        self.assertNotIn("opaque-token-value-987", redact("failed with opaque-token-value-987"))
        sql_literal = probe["sql_literal"]
        self.assertEqual(sql_literal("a'b"), "'a''b'")
        with self.assertRaises(ValueError):
            sql_literal("a\nb")
        self.assertEqual(probe["sql_ident_path"]("shop.daily_revenue"), '"shop"."daily_revenue"')
        self.assertEqual(probe["sql_ident_path"]('s"q.t'), '"s""q"."t"')
        described = probe["described"]
        message = described(Exception("x" * 500))
        self.assertLessEqual(len(message), len("Exception: ") + 80)

    def test_token_lifetime_and_401_guard(self):
        text = script_text()
        self.assertIn("def token_for_phase", text)
        self.assertIn("token-expires-in", text)
        self.assertIn('if config_status == 401 or wh_status == 401 or after_status == 401', text)
        self.assertIn('if cfg_status == 401', text)
        self.assertIn('if table_status == 401', text)
        self.assertIn("token = token_for_phase()", text)
        self.assertGreaterEqual(text.count("UNVERIFIED (catalog answered 401"), 2)
        probe = load_probe()
        token = "eyJhbGciOiJub25lIn0." + "eyJleHAiOjF9" + ".sig"
        self.assertIsNotNone(probe["token_expiry_seconds"](token))
        self.assertLess(probe["token_expiry_seconds"](token), 0)

    def test_l5_load_table_rest_path_has_no_duplicate_slashes(self):
        probe = load_probe()
        helper = probe["table_rest_path"]
        expected = "/v1/namespaces/seed/tables/nation"
        self.assertEqual(helper("", "seed", "nation"), expected)
        self.assertEqual(helper("warehouse-prefix", "seed", "nation"),
                         "/v1/warehouse-prefix/namespaces/seed/tables/nation")
        self.assertEqual(helper("warehouse-prefix/", "seed", "nation"),
                         "/v1/warehouse-prefix/namespaces/seed/tables/nation")
        self.assertIn("path = table_rest_path(prefix, deny_ns, deny_table_name)", script_text())
        self.assertNotIn('path.replace("/v1//", "/v1/")', script_text())

    def _run_cleanup(self, drop_fails):
        probe = load_probe()

        class NoSuchTableError(Exception):
            pass

        class NoSuchNamespaceError(Exception):
            pass

        class FakeCatalog:
            def drop_table(self, ident):
                if drop_fails:
                    raise RuntimeError("drop failed")
                raise NoSuchTableError()

            def list_tables(self, namespace):
                return []

            def list_namespaces(self):
                return []

            def drop_namespace(self, namespace):
                return None

        fake_pkg = types.ModuleType("pyiceberg")
        fake_catalog = types.ModuleType("pyiceberg.catalog")
        fake_exceptions = types.ModuleType("pyiceberg.exceptions")
        fake_catalog.load_catalog = lambda name, **props: FakeCatalog()
        fake_exceptions.NoSuchTableError = NoSuchTableError
        fake_exceptions.NoSuchNamespaceError = NoSuchNamespaceError
        fake_pkg.catalog = fake_catalog
        fake_pkg.exceptions = fake_exceptions
        saved = {name: sys.modules.get(name) for name in (
            "pyiceberg", "pyiceberg.catalog", "pyiceberg.exceptions")}
        sys.modules["pyiceberg"] = fake_pkg
        sys.modules["pyiceberg.catalog"] = fake_catalog
        sys.modules["pyiceberg.exceptions"] = fake_exceptions
        try:
            with tempfile.TemporaryDirectory() as tmp:
                Path(tmp, "created-table").write_text("1")
                Path(tmp, "token").write_text("opaque-token-value")
                probe["MARKER_DIR"] = tmp
                probe["TOKEN_FILE"] = os.path.join(tmp, "token")
                probe["WRITE_CATALOG"] = "sandbox"
                probe["WRITE_SCHEMA"] = "spike_laptop"
                probe["SCRATCH_TABLE"] = "spike_laptop_1_2"
                with self.assertRaises(SystemExit) as raised:
                    probe["cleanup_main"]()
                return raised.exception.code
        finally:
            for name, value in saved.items():
                if value is None:
                    sys.modules.pop(name, None)
                else:
                    sys.modules[name] = value

    def test_cleanup_main_fails_when_drop_raises(self):
        self.assertEqual(self._run_cleanup(drop_fails=True), 1)

    def test_cleanup_main_succeeds_when_table_is_already_gone(self):
        self.assertEqual(self._run_cleanup(drop_fails=False), 0)


if __name__ == "__main__":
    unittest.main()
