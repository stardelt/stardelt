"""Static contract tests for the Delta migration spike (stardelt/stardelt#3647).

The measurements are made on the lab by running `make spike-delta-migration`; these
tests cover what CI can prove without a cluster: the Makefile target, the executable
script parsing cleanly, the seven D-line writers and the cleanup gate.
"""
import os
import subprocess
import unittest
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[2]
MAKEFILE = PLATFORM / "Makefile"
SCRIPT = PLATFORM / "scripts" / "spike-delta-migration.sh"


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


if __name__ == "__main__":
    unittest.main()
