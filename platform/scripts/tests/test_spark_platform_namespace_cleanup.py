"""The make path deletes the platform-namespace Spark leftovers of #1112 slice 7 (#3085).

The operator deletes them on every Lakehouse reconcile (`provision.rs::ensure_spark`); a make-path
install has no Lakehouse, so `make install-spark` runs `scripts/spark-platform-namespace-cleanup.sh`.
These tests run the script against a `kubectl` shim first on `PATH` that records every call.
"""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "spark-platform-namespace-cleanup.sh"
MAKEFILE = REPO_ROOT / "Makefile"


def install_spark_recipe():
    """The cleanup line of `install-spark`, as the shell will read it (`$$` -> `$`)."""
    lines = MAKEFILE.read_text().splitlines()
    index = next(n for n, line in enumerate(lines) if "spark-platform-namespace-cleanup.sh ||" in line)
    recipe = lines[index].lstrip("\t@")
    while recipe.endswith("\\"):
        index += 1
        recipe = recipe[:-1] + lines[index].strip()
    return recipe.replace("$$", "$").replace("$(NAMESPACE)", "stardelt")


SHIM = """#!/usr/bin/env bash
echo "$*" >> "$KUBECTL_LOG"
case "$*" in
  *"get pods"*)
      if [ "${SHIM_DRIVERS_FAIL:-0}" = 1 ]; then echo "shim: driver list failed" >&2; exit 1; fi
      case "$*" in
        *"sparkoperator.k8s.io/connect-name"*) printf '%s' "${SHIM_CONNECT:-}" ;;
        *) printf '%s' "$SHIM_DRIVERS" ;;
      esac ;;
  *"get serviceaccount,role,rolebinding"*)
      if [ "${SHIM_LIST_FAIL:-0}" = 1 ]; then echo "shim: list failed" >&2; exit 1; fi
      if [ "${SHIM_NO_LEFTOVERS:-0}" = 1 ]; then exit 0; fi
      printf '%s\\n' \\
      serviceaccount/spark-cluster-driver-demo \\
      role.rbac.authorization.k8s.io/spark-cluster-driver-roleonly \\
      rolebinding.rbac.authorization.k8s.io/spark-cluster-driver-demo \\
      rolebinding.rbac.authorization.k8s.io/spark-cluster-driver-inert \\
      rolebinding.rbac.authorization.k8s.io/spark-cluster-driver-team.data \\
      serviceaccount/spark-connect-driver \\
      serviceaccount/spark-operator-controller \\
      role.rbac.authorization.k8s.io/spark-operator-webhook ;;
  *"api-resources"*)
      if [ "${SHIM_API_FAIL:-0}" = 1 ]; then echo "shim: discovery failed" >&2; exit 1; fi
      printf '%s\\n' validatingadmissionpolicies.admissionregistration.k8s.io
      if [ "${SHIM_NO_GUARD_API:-0}" != 1 ]; then
        printf '%s\\n' validatingadmissionpolicybindings.admissionregistration.k8s.io
      fi ;;
esac
"""


def run(drivers="", dry_run="0", **extra):
    with tempfile.TemporaryDirectory() as tmp:
        shim = Path(tmp) / "kubectl"
        shim.write_text(SHIM)
        shim.chmod(0o755)
        log = Path(tmp) / "log"
        log.touch()
        env = dict(os.environ, PATH=f"{tmp}:{os.environ['PATH']}", KUBECTL_LOG=str(log),
                   SHIM_DRIVERS=drivers, NAMESPACE="stardelt", DRY_RUN=dry_run, **extra)
        done = subprocess.run(["bash", str(SCRIPT)], capture_output=True, text=True, env=env)
        return done, log.read_text().splitlines()


class Cleanup(unittest.TestCase):
    def test_it_deletes_every_leftover_identity_including_a_group_driver(self):
        done, calls = run()
        self.assertEqual(done.returncode, 0, done.stderr)
        for kind in ("serviceaccount", "role", "rolebinding"):
            line = next(c for c in calls if c.startswith(f"-n stardelt delete {kind} "))
            for name in ("spark-batch-driver", "spark-stream-driver", "spark-cluster-driver",
                         "spark-confmap-janitor", "spark-executor", "airflow-spark-submitter",
                         "spark-cluster-driver-demo", "spark-cluster-driver-inert",
                         "spark-cluster-driver-roleonly", "spark-cluster-driver-team.data",
                         "spark-connect-driver"):
                self.assertIn(f" {name} ", f" {line} ", f"{kind} {name} is not deleted: {line}")
            self.assertNotIn("spark-operator", line, "the Spark operator's own identity stays")
            self.assertTrue(line.endswith("--ignore-not-found"), line)
        self.assertFalse([c for c in calls if "-compute" in c], calls)

    def test_it_deletes_the_janitor_workload_and_the_platform_guard_bindings(self):
        done, calls = run()
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("-n stardelt delete cronjob spark-confmap-janitor --ignore-not-found", calls)
        self.assertIn("-n stardelt delete configmap spark-confmap-janitor spark-confmap-janitor-script "
                      "--ignore-not-found", calls)
        binding = next(c for c in calls if c.startswith("delete validatingadmissionpolicybinding "))
        for name in ("spark-batch-executor-pods-stardelt", "spark-stream-configmaps-stardelt",
                     "spark-cluster-executor-pods-stardelt", "spark-batch-configmaps"):
            self.assertIn(f" {name} ", f" {binding} ")
        self.assertNotIn("-compute", binding, "the compute namespace's guard bindings stay")
        self.assertFalse([c for c in calls if " delete validatingadmissionpolicy " in f" {c} "],
                         "the guard policies themselves stay")

    def test_it_refuses_while_a_driver_still_runs_in_the_platform_namespace(self):
        done, calls = run(drivers="pod/spc-demo-server\n")
        self.assertEqual(done.returncode, 2)
        self.assertIn("upgrade the operator first", done.stderr)
        self.assertFalse([c for c in calls if " delete " in f" {c} "], calls)

    def test_a_dry_run_deletes_nothing_and_does_not_claim_success(self):
        done, calls = run(dry_run="1")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("would run: kubectl -n stardelt delete serviceaccount", done.stdout)
        self.assertIn("dry run — nothing was deleted", done.stdout)
        self.assertNotIn("are gone from stardelt", done.stdout)
        self.assertFalse([c for c in calls if " delete " in f" {c} "], calls)

    def test_it_refuses_only_for_a_live_driver_or_connect_server(self):
        done, calls = run()
        self.assertEqual(done.returncode, 0, done.stderr)
        getting = next(c for c in calls if "get pods" in c)
        self.assertIn("--field-selector=status.phase!=Succeeded,status.phase!=Failed", getting,
                      "a completed or failed driver pod must not block the cleanup forever")

    def test_a_failed_listing_fails_the_cleanup_instead_of_claiming_success(self):
        done, calls = run(**{"SHIM_LIST_FAIL": "1"})
        self.assertNotEqual(done.returncode, 0, "a failed list must not read as 'nothing to delete'")
        self.assertNotIn("are gone from stardelt", done.stdout)
        self.assertFalse([c for c in calls if " delete " in f" {c} "], calls)

    def test_a_fresh_install_with_no_leftovers_still_deletes_the_names(self):
        # The idempotent re-run: an empty list must not expand to an empty `delete`, and the
        # six shared names are always passed (--ignore-not-found makes a second run a no-op).
        done, calls = run(**{"SHIM_NO_LEFTOVERS": "1"})
        self.assertEqual(done.returncode, 0, done.stderr)
        for kind in ("serviceaccount", "role", "rolebinding"):
            line = next(c for c in calls if c.startswith(f"-n stardelt delete {kind} "))
            self.assertIn(" spark-batch-driver ", f" {line} ")
            self.assertIn(" airflow-spark-submitter ", f" {line} ")
            self.assertTrue(line.endswith("--ignore-not-found"), line)

    def test_it_refuses_for_a_connect_server_with_only_the_connect_name_label(self):
        done, calls = run(**{"SHIM_CONNECT": "pod/spc-old-server\n"})
        self.assertEqual(done.returncode, 2, done.stdout + done.stderr)
        self.assertIn("upgrade the operator first", done.stderr)
        self.assertFalse([c for c in calls if " delete " in f" {c} "], calls)

    def test_a_failed_driver_list_stops_before_any_delete(self):
        done, calls = run(**{"SHIM_DRIVERS_FAIL": "1"})
        self.assertNotEqual(done.returncode, 0)
        self.assertNotIn("are gone from stardelt", done.stdout)
        self.assertFalse([c for c in calls if " delete " in f" {c} "], calls)

    def test_a_cluster_without_the_guard_api_type_is_not_an_error(self):
        done, calls = run(**{"SHIM_NO_GUARD_API": "1"})
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("are gone from stardelt", done.stdout)
        self.assertFalse([c for c in calls if "validatingadmissionpolicybinding" in c], calls)

    def test_a_failed_discovery_is_an_error_not_a_skip(self):
        done, calls = run(**{"SHIM_API_FAIL": "1"})
        self.assertEqual(done.returncode, 3, "a failed discovery must not read as 'not served'")
        self.assertIn("cannot list the admissionregistration API resources", done.stderr)
        self.assertNotIn("are gone from stardelt", done.stdout)
        self.assertFalse([c for c in calls if " delete " in f" {c} "],
                         "discovery runs before the first delete, so nothing is half-cleaned")

    def test_install_spark_reports_a_refusal_as_a_skip_and_a_breakage_as_a_failure(self):
        # The wrapper's contract: exit 2 (a driver still runs) is a skip the install survives;
        # anything else is the install failing. Run the Makefile's own line against stubs.
        for status, survives in (("2", True), ("3", False), ("1", False)):
            with self.subTest(cleanup_exit=status), tempfile.TemporaryDirectory() as tmp:
                script = Path(tmp) / "scripts" / "spark-platform-namespace-cleanup.sh"
                script.parent.mkdir()
                script.write_text(
                    f'#!/usr/bin/env bash\nprintf %s "$NAMESPACE" > "$SHIM_NS"\nexit {status}\n')
                script.chmod(0o755)
                seen = Path(tmp) / "ns"
                done = subprocess.run(["bash", "-c", install_spark_recipe()], cwd=tmp,
                                      capture_output=True, text=True, timeout=60,
                                      env=dict(os.environ, SHIM_NS=str(seen)))
                self.assertEqual(seen.read_text(), "stardelt",
                                 "the recipe must pass the platform namespace to the script")
                if survives:
                    self.assertEqual(done.returncode, 0, done.stderr)
                    self.assertIn("platform-namespace Spark cleanup skipped", done.stdout)
                    self.assertIn("make spark-platform-namespace-cleanup", done.stdout)
                else:
                    self.assertEqual(done.returncode, int(status), done.stdout + done.stderr)
                    self.assertNotIn("cleanup skipped", done.stdout)

    def test_install_spark_runs_the_cleanup_and_the_target_stands_alone(self):
        shown = subprocess.run(["make", "-n", "install-spark", "NAMESPACE=stardelt"],
                               cwd=REPO_ROOT, capture_output=True, text=True)
        self.assertEqual(shown.returncode, 0, shown.stderr)
        self.assertIn("bash scripts/spark-platform-namespace-cleanup.sh", shown.stdout)
        self.assertIn("make spark-platform-namespace-cleanup", shown.stdout)
        target = subprocess.run(["make", "-n", "spark-platform-namespace-cleanup", "NAMESPACE=stardelt"],
                                cwd=REPO_ROOT, capture_output=True, text=True)
        self.assertEqual(target.returncode, 0, target.stderr)
        self.assertIn("NAMESPACE=stardelt bash scripts/spark-platform-namespace-cleanup.sh", target.stdout)


if __name__ == "__main__":
    unittest.main()
