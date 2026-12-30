"""Unit tests for scripts/check_pin_freshness.py (stardelt-platform#556).

Standard library only; discovered by `python3 -m unittest discover -s scripts/tests`.
"""

import io
import shutil
import subprocess
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from scripts import check_pin_freshness
from scripts.check_pin_freshness import (
    changed_apps,
    compare,
    exit_code,
    main,
    parse_pins,
    pin_text,
)

REPO = Path(__file__).resolve().parents[2]


class ParsePinsTest(unittest.TestCase):
    def test_parse_operator_tag(self):
        text = (REPO / "helm-values/operator.yaml").read_text()
        pins = parse_pins(text, "tag")
        self.assertEqual(len(pins), 1)
        self.assertTrue(pins[0].startswith("sha256:"))
        self.assertEqual(len(pins[0]), len("sha256:") + 64)

        self.assertEqual(parse_pins("image:\n  repository: x\n  tag: dev\n", "tag"), [])

    def test_parse_superset_quoted_tag(self):
        text = (REPO / "helm-values/superset.yaml").read_text()
        pins = parse_pins(text, "tag")
        self.assertEqual(len(pins), 1)
        self.assertTrue(pins[0].startswith("sha256:"))
        self.assertEqual(len(pins[0]), len("sha256:") + 64)

    def test_parse_unquoted_tag(self):
        digest = "sha256:" + "a" * 64
        self.assertEqual(parse_pins("  tag: dev@{}\n".format(digest), "tag"), [digest])

    def test_parse_the_spark_catalogue_pin(self):
        text = (REPO / "chart/files/spark-runtimes.json").read_text()
        pins = parse_pins(text, "catalogue")
        self.assertEqual(len(pins), 1)
        self.assertEqual(len(pins[0]), len("sha256:") + 64)
        # A second image in the catalogue is not a pin this script can judge; say so.
        self.assertEqual(parse_pins(text + text, "catalogue"), [])

    def test_parse_two_spark_pins(self):
        digest = "sha256:" + "a" * 64
        text = (
            "    spark.kubernetes.container.image ghcr.io/stardelt/spark:dev@{d}\n"
            "    spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID x:y\n"
            "          image: ghcr.io/stardelt/spark:dev@{d}\n"
            "          image: ghcr.io/stardelt/other:dev@{d}\n"
        ).format(d=digest)
        pins = parse_pins(text, "image")
        self.assertEqual(pins, [digest, digest])

    def test_parse_airflow_digest(self):
        text = (REPO / "helm-values/airflow.yaml").read_text()
        pins = parse_pins(text, "digest")
        self.assertEqual(len(pins), 1)
        self.assertTrue(pins[0].startswith("sha256:"))
        self.assertEqual(len(pins[0]), len("sha256:") + 64)

        digest = "sha256:" + "a" * 64
        self.assertEqual(parse_pins("  digest: {}\n".format(digest), "digest"), [digest])
        # Exactly one bare digest line: none or two are "no pin".
        self.assertEqual(parse_pins("  tag: demo\n", "digest"), [])
        self.assertEqual(
            parse_pins(
                "  digest: {}\n  digest: {}\n".format(digest, digest), "digest"
            ),
            [],
        )

    def test_parse_a_value_pin(self):
        digest = "sha256:" + "a" * 64
        text = "  - name: PIPELINE_DELTA_SNAPSHOT_IMAGE\n    value: ghcr.io/stardelt/delta-snapshot:demo@{}\n".format(digest)
        self.assertEqual(
            parse_pins(text, "value:delta-snapshot:demo@"), [digest]
        )
        self.assertEqual(
            parse_pins(text + text, "value:delta-snapshot:demo@"), []
        )

    def test_parse_chart_notebook_tag(self):
        text = (REPO / "chart/values.yaml").read_text()
        pins = parse_pins(text, "tag")
        self.assertEqual(len(pins), 1)
        self.assertEqual(len(pins[0]), len("sha256:") + 64)


class CompareTest(unittest.TestCase):
    def test_compare_reports_a_stale_pin(self):
        lines = compare(
            "stardelt-operator",
            ["sha256:aa…"],
            "sha256:bb…",
            "helm-values/operator.yaml",
        )
        self.assertEqual(len(lines), 1)
        self.assertTrue(lines[0].startswith("✗"))
        self.assertIn("pin-image.sh stardelt-operator", lines[0])
        self.assertEqual(exit_code(lines), 1)

    def test_compare_is_silent_when_fresh(self):
        digest = "sha256:" + "c" * 64
        lines = compare("nova", [digest], digest, "manifests/nova-deployment.yaml")
        self.assertEqual(len(lines), 1)
        self.assertTrue(lines[0].startswith("✓"))
        self.assertEqual(exit_code(lines), 0)

    def test_compare_prints_the_pin_tag(self):
        digest = "sha256:" + "d" * 64
        lines = compare("airflow", [digest], digest, "helm-values/airflow.yaml", "demo")
        self.assertEqual(lines, ["✓ airflow demo@dddddddd… matches helm-values/airflow.yaml"])
        stale = compare(
            "airflow", ["sha256:" + "e" * 64], digest, "helm-values/airflow.yaml", "demo"
        )
        self.assertIn("demo resolves to dddddddd…", stale[0])
        self.assertNotIn(" dev@", stale[0])


class PinTextTest(unittest.TestCase):
    """A pin is read from a commit, not from whatever a rollout left in the tree."""

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.write("a")
        self.git("init", "-q")
        self.git("add", "pins.yaml")
        self.git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", "pin")

    def write(self, hex_digit):
        (self.dir / "pins.yaml").write_text(f"tag: dev@sha256:{hex_digit * 64}\n")

    def git(self, *args):
        return subprocess.run(
            ["git", "-C", str(self.dir), *args], capture_output=True, text=True, check=True
        ).stdout.strip()

    def test_a_clean_tree_without_a_remote_reads_head_and_says_so(self):
        text, notes = pin_text(self.dir, "pins.yaml")
        self.assertIn("a" * 64, text)
        self.assertEqual(len(notes), 1, notes)
        self.assertIn("origin/main does not resolve here, judging HEAD", notes[0])

    def test_a_dirty_file_is_named_and_the_commit_wins(self):
        self.write("b")
        text, notes = pin_text(self.dir, "pins.yaml")
        self.assertIn("a" * 64, text)
        self.assertNotIn("b" * 64, text)
        self.assertTrue(any("differs in the working tree; judging HEAD" in n for n in notes), notes)

    def test_a_file_in_a_subdirectory_is_read_from_the_commit(self):
        # An un-prefixed `git show origin/main:pins.yaml` finds the root file; the pin under
        # platform/ must come from its own commit, and the dirty root file must not be judged.
        (self.dir / "platform").mkdir()
        (self.dir / "platform/pins.yaml").write_text(f"tag: dev@sha256:{'d' * 64}\n")
        self.git("add", "platform/pins.yaml")
        self.git(
            "-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", "in a folder"
        )
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.write("e")
        text, notes = pin_text(self.dir / "platform", "pins.yaml")
        self.assertIn("d" * 64, text)
        self.assertNotIn("a" * 64, text)
        self.assertNotIn("e" * 64, text)
        self.assertEqual(notes, [])

    def test_origin_main_wins_over_a_different_head(self):
        first = self.git("rev-parse", "HEAD")
        self.write("c")
        self.git("add", "pins.yaml")
        self.git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", "head moves")
        self.git("update-ref", "refs/remotes/origin/main", first)
        text, notes = pin_text(self.dir, "pins.yaml")
        self.assertIn("a" * 64, text)
        self.assertNotIn("c" * 64, text)
        self.assertTrue(any("judging origin/main" in n for n in notes), notes)


    def test_an_explicit_rev_wins_over_origin_main(self):
        first = self.git("rev-parse", "HEAD")
        self.write("c")
        self.git("add", "pins.yaml")
        self.git(
            "-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", "head moves"
        )
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        text, notes = pin_text(self.dir, "pins.yaml", first)
        self.assertIn("a" * 64, text)
        self.assertNotIn("c" * 64, text)
        self.assertTrue(any("judging " + first[:7] in n for n in notes), notes)

    def test_an_explicit_rev_with_a_clean_tree_prints_no_notes(self):
        text, notes = pin_text(self.dir, "pins.yaml", "HEAD")
        self.assertIn("a" * 64, text)
        self.assertEqual(notes, [])

    def test_an_unresolvable_rev_says_so_and_judges_the_working_tree(self):
        self.write("f")
        text, notes = pin_text(self.dir, "pins.yaml", "no-such-ref")
        self.assertIn("f" * 64, text)
        self.assertTrue(any("does not resolve, judging the working tree" in n for n in notes), notes)


class ChangedTest(unittest.TestCase):
    """`--changed` judges only the pins a pull request moves (stardelt/stardelt#2173)."""

    def test_changed_with_no_pin_file_exits_zero(self):
        out = io.StringIO()
        with redirect_stdout(out):
            code = main(["--changed", "--base", "HEAD"])
        self.assertEqual(code, 0)
        self.assertIn("no pin file changed; nothing to check", out.getvalue())

    def test_changed_selects_the_changed_manifest(self):
        nova = changed_apps({"manifests/nova-deployment.yaml"})
        self.assertEqual(len(nova), 1)
        self.assertEqual(nova[0][0], "nova")
        self.assertEqual(nova[0][1], "manifests/nova-deployment.yaml")
        self.assertEqual(changed_apps({"unrelated.yaml"}), [])

    def test_changed_reports_an_unresolvable_base(self):
        out = io.StringIO()
        with redirect_stdout(out):
            code = main(["--changed", "--base", "no-such-ref"])
        self.assertEqual(code, 1)
        self.assertTrue(out.getvalue().startswith("! git diff"), out.getvalue())


class ChangedPinMovedTest(unittest.TestCase):
    """A manifest change that does not move its pin is not judged (stardelt/stardelt#2173).

    `main` carries pins that are behind until the rollup catches up; failing every pull request
    that edits such a file is the fleet-blocking outcome the ticket exists to avoid.
    """

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.git("init", "-q")
        self.write("a" * 64, 1)
        self.commit("base")
        self.write("a" * 64, 2)
        self.commit("a non-pin change")

    def write(self, pin, replicas):
        (self.dir / "pins.yaml").write_text(f"tag: dev@sha256:{pin}\nreplicas: {replicas}\n")

    def commit(self, message):
        self.git("add", "pins.yaml")
        self.git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", message)

    def git(self, *args):
        return subprocess.run(
            ["git", "-C", str(self.dir), *args], capture_output=True, text=True, check=True
        ).stdout.strip()

    def run_main(self, resolved):
        out = io.StringIO()
        with patch.object(check_pin_freshness, "REPO", self.dir), patch.object(
            check_pin_freshness, "APPS", [("nova", "pins.yaml", "tag", "dev")]
        ), patch.object(
            check_pin_freshness, "resolve_digest", lambda app, tag: (resolved, "")
        ), redirect_stdout(out):
            code = main(["--changed", "--base", "HEAD~1", "--rev", "HEAD"])
        return code, out.getvalue()

    def test_a_manifest_change_that_moves_no_pin_is_green(self):
        code, out = self.run_main("sha256:" + "a" * 64)
        self.assertEqual(code, 0)
        self.assertIn("no pin file changed; nothing to check", out)

    def test_a_manifest_change_that_moves_the_pin_is_judged(self):
        self.write("0" * 64, 2)
        self.commit("a pin that is behind")
        code, out = self.run_main("sha256:" + "a" * 64)
        self.assertEqual(code, 1)
        self.assertIn("✗ nova pinned 00000000…", out)


class SkipAppTest(unittest.TestCase):
    """The scheduled run leaves the operator out: its pin trails the rollup's own rebuild."""

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        (self.dir / "operator.yaml").write_text("tag: dev@sha256:" + "a" * 64 + "\n")
        (self.dir / "nova.yaml").write_text("tag: dev@sha256:" + "a" * 64 + "\n")
        for args in (
            ["init", "-q"],
            ["add", "nova.yaml", "operator.yaml"],
            ["-c", "user.name=t", "-c", "user.email=t@example.com",
             "commit", "-q", "-m", "pins"],
        ):
            subprocess.run(["git", "-C", str(self.dir), *args], capture_output=True, check=True)

    def run_main(self, argv):
        out = io.StringIO()
        with patch.object(check_pin_freshness, "REPO", self.dir), patch.object(
            check_pin_freshness,
            "APPS",
            [
                ("nova", "nova.yaml", "tag", "dev"),
                ("stardelt-operator", "operator.yaml", "tag", "dev"),
            ],
        ), patch.object(
            check_pin_freshness, "resolve_digest", lambda app, tag: ("sha256:" + "b" * 64, "")
        ), redirect_stdout(out):
            return main(argv), out.getvalue()

    def test_the_skipped_app_is_neither_resolved_nor_reported(self):
        code, out = self.run_main(["--skip-app", "stardelt-operator", "--rev", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn("✗ nova", out)
        self.assertNotIn("stardelt-operator", out)

    def test_the_default_origin_main_path_also_skips_the_operator(self):
        # The scheduled/push workflow names no --rev: pin_text reads origin/main when it exists.
        subprocess.run(
            ["git", "-C", str(self.dir), "branch", "origin/main", "HEAD"],
            capture_output=True, check=True,
        )
        code, out = self.run_main(["--skip-app", "stardelt-operator"])
        self.assertEqual(code, 1)
        self.assertIn("✗ nova", out)
        self.assertNotIn("stardelt-operator", out)

    def test_skipping_every_app_is_green(self):
        code, out = self.run_main(
            ["--skip-app", "stardelt-operator", "--skip-app", "nova", "--rev", "HEAD"]
        )
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), "")

    def test_an_unknown_app_is_refused(self):
        err = io.StringIO()
        with self.assertRaises(SystemExit) as raised, redirect_stderr(err):
            self.run_main(["--skip-app", "stardelt-operatr", "--rev", "HEAD"])
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("unknown --skip-app: stardelt-operatr", err.getvalue())
        self.assertIn("valid:", err.getvalue())

    def test_skip_app_also_filters_the_changed_run(self):
        (self.dir / "nova.yaml").write_text("tag: dev@sha256:" + "c" * 64 + "\n")
        subprocess.run(
            ["git", "-C", str(self.dir), "add", "nova.yaml"], capture_output=True, check=True
        )
        subprocess.run(
            ["git", "-C", str(self.dir), "-c", "user.name=t", "-c", "user.email=t@example.com",
             "commit", "-q", "-m", "move nova pin"],
            capture_output=True, check=True,
        )
        code, out = self.run_main(
            ["--changed", "--base", "HEAD~1", "--rev", "HEAD", "--skip-app", "nova"]
        )
        self.assertEqual(code, 0)
        self.assertIn("no pin file changed", out)
        code, out = self.run_main(["--changed", "--base", "HEAD~1", "--rev", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn("✗ nova", out)


if __name__ == "__main__":
    unittest.main()
