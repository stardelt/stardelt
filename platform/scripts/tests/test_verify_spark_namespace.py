"""The platform-namespace Spark gate's exit contract, measured against a kubectl shim (#3502).

Standard library only, like the other verifier tests here: `python3 -m unittest
scripts.tests.test_verify_spark_namespace -v` from `platform/` runs it, and `make lint`'s
`python3 -m unittest discover -s scripts/tests` picks it up.

The point of each assertion is its mutation: drop `unverified()` and a proven leftover becomes
UNVERIFIED when a later list fails; widen the guard-binding pattern and another instance's
binding FAILs this one; accept a failed `api-resources` call as "not served" and a forbidden
discovery skips five checks; narrow the operator exclusion to a prefix and a renamed driver
hides. Each test feeds the shim one fixture and checks the exit code plus the words a reader
sees.
"""

import os
import shutil
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "verify-spark-namespace.sh"
BASH = shutil.which("bash") or "/bin/bash"

# A `kubectl` that answers the seven call shapes the gate makes. Every fixture is an
# environment variable so a test changes one answer without rewriting the shim.
KUBECTL = """\
    #!/usr/bin/env bash
    args="$*"
    case "$args" in
      "get namespace stardelt-compute")
        if [ -n "${FAKE_NAMESPACE_MISSING:-}" ]; then
          echo "Error from server (NotFound): namespaces \\"stardelt-compute\\" not found" >&2
          exit 1
        fi
        echo "namespace/stardelt-compute"; exit 0;;
      "-n stardelt get sa -o name")
        if [ -n "${FAKE_SA_FAIL:-}" ]; then
          echo "Error from server (Forbidden): serviceaccounts is forbidden" >&2; exit 1
        fi
        printf '%s\\n' ${FAKE_PLATFORM_SA:-}; exit 0;;
      "-n stardelt get role -o name")
        if [ -n "${FAKE_ROLE_FAIL:-}" ]; then
          echo "Error from server (Forbidden): roles is forbidden" >&2; exit 1
        fi
        printf '%s\\n' ${FAKE_PLATFORM_ROLE:-}; exit 0;;
      "-n stardelt get rolebinding -o name")
        printf '%s\\n' ${FAKE_PLATFORM_ROLEBINDING:-}; exit 0;;
      api-resources*)
        if [ -n "${FAKE_DISCOVERY_FAIL:-}" ]; then
          echo "Error from server (Forbidden): discovery is forbidden" >&2; exit 1
        fi
        if [ -z "${FAKE_NO_VAP:-}" ]; then
          echo "validatingadmissionpolicies.admissionregistration.k8s.io"
        fi
        exit 0;;
      "get validatingadmissionpolicybinding -o name")
        if [ -n "${FAKE_BINDINGS_FAIL:-}" ]; then
          echo "Error from server (Forbidden): bindings is forbidden" >&2; exit 1
        fi
        printf '%s\\n' "${FAKE_BINDINGS:-validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-stream-executor-pods-stardelt-compute
    validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-stream-configmaps-stardelt-compute
    validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-batch-executor-pods-stardelt-compute
    validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-batch-configmaps-stardelt-compute}"
        exit 0;;
      "get validatingadmissionpolicybinding "*"--ignore-not-found"*)
        set -- $args
        if [ -n "${FAKE_COMPUTE_BINDING_MISSING:-}" ] && [ "$3" = "${FAKE_COMPUTE_BINDING_MISSING}" ]; then
          exit 0
        fi
        echo "validatingadmissionpolicybinding.admissionregistration.k8s.io/$3"; exit 0;;
      "-n stardelt-compute get sa -o name")
        printf '%s\\n' "${FAKE_COMPUTE_SA-serviceaccount/spark-executor}"; exit 0;;
      "auth can-i "*)
        printf '%s\\n' "${FAKE_CANI-no}"; exit 0;;
    esac
    echo "unexpected kubectl call: $args" >&2
    exit 1
"""


class SparkNamespaceGate(unittest.TestCase):
    """Exit codes 0/1/3 and the messages, with no cluster and no credential."""

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shim = self.dir / "kubectl"
        shim.write_text(textwrap.dedent(KUBECTL))
        shim.chmod(0o755)

    def run_gate(self, **fixtures):
        env = dict(
            os.environ,
            PATH=f"{self.dir}:{os.environ['PATH']}",
            NS="stardelt",
            TMPDIR=str(self.dir),
        )
        env.update({name: str(value) for name, value in fixtures.items()})
        return subprocess.run(
            [BASH, str(SCRIPT)], env=env, capture_output=True, text=True
        )

    def test_a_clean_install_passes(self):
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertTrue(
            result.stdout.endswith(
                "verify-spark-namespace: PASS (no platform-namespace Spark driver remains)\n"
            ),
            result.stdout,
        )
        self.assertIn("✓ no platform-namespace spark guard binding remains", result.stdout)

    def test_a_platform_leftover_fails_and_is_named(self):
        result = self.run_gate(
            FAKE_PLATFORM_ROLE="role.rbac.authorization.k8s.io/spark-cluster-driver"
        )
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("✗ 1 spark role(s) remain in namespace stardelt:", result.stdout)
        self.assertIn("role.rbac.authorization.k8s.io/spark-cluster-driver", result.stdout)
        self.assertNotIn("PASS", result.stdout)

    def test_a_forbidden_list_is_unverified_not_a_pass(self):
        result = self.run_gate(FAKE_ROLE_FAIL=1)
        self.assertEqual(3, result.returncode, result.stdout + result.stderr)
        self.assertIn("UNVERIFIED (cannot list role in stardelt)", result.stdout)
        self.assertNotIn("✓ no spark driver/executor/janitor/submitter role", result.stdout)
        self.assertNotIn("PASS", result.stdout)

    def test_a_proven_leftover_beats_a_failed_list(self):
        """A `pods: delete` hole is a FAIL even when the next list cannot be read."""
        result = self.run_gate(
            FAKE_PLATFORM_ROLE="role.rbac.authorization.k8s.io/spark-cluster-driver",
            FAKE_DISCOVERY_FAIL=1,
        )
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("✗ UNVERIFIED (cannot list API resources)", result.stdout)
        self.assertIn("leftover(s) were already proven, so this is a FAIL", result.stdout)

    def test_a_failed_discovery_is_unverified_not_a_skip(self):
        result = self.run_gate(FAKE_DISCOVERY_FAIL=1)
        self.assertEqual(3, result.returncode, result.stdout + result.stderr)
        self.assertIn("UNVERIFIED (cannot list API resources)", result.stdout)
        self.assertNotIn("note: ValidatingAdmissionPolicy API is not served", result.stdout)

    def test_an_old_cluster_skips_the_guard_checks(self):
        result = self.run_gate(FAKE_NO_VAP=1)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn(
            "note: ValidatingAdmissionPolicy API is not served — the five guard checks are skipped",
            result.stdout,
        )
        self.assertNotIn("guard binding ", result.stdout)

    def test_a_platform_cluster_guard_binding_fails(self):
        bindings = "\n".join(
            [
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-cluster-executor-pods-stardelt",
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-stream-executor-pods-stardelt-compute",
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-stream-configmaps-stardelt-compute",
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-batch-executor-pods-stardelt-compute",
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-batch-configmaps-stardelt-compute",
            ]
        )
        result = self.run_gate(FAKE_BINDINGS=bindings)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("✗ 1 platform-namespace spark guard binding(s) remain:", result.stdout)
        self.assertIn("spark-cluster-executor-pods-stardelt", result.stdout)
        self.assertNotIn("PASS", result.stdout)

    def test_an_unsuffixed_pre_3085_binding_fails(self):
        bindings = "\n".join(
            [
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-batch-configmaps",
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-stream-executor-pods-stardelt-compute",
            ]
        )
        result = self.run_gate(FAKE_BINDINGS=bindings)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("spark-batch-configmaps", result.stdout)
        self.assertNotIn("PASS", result.stdout)

    def test_another_instances_binding_is_not_counted(self):
        """`spark-stream-executor-pods-foo-stardelt` belongs to the `foo-stardelt` instance."""
        bindings = "\n".join(
            [
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-stream-executor-pods-foo-stardelt",
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-stream-executor-pods-stardelt-compute",
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-stream-configmaps-stardelt-compute",
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-batch-executor-pods-stardelt-compute",
                "validatingadmissionpolicybinding.admissionregistration.k8s.io/spark-batch-configmaps-stardelt-compute",
            ]
        )
        result = self.run_gate(FAKE_BINDINGS=bindings)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("✓ no platform-namespace spark guard binding remains", result.stdout)

    def test_a_missing_compute_binding_fails(self):
        result = self.run_gate(
            FAKE_COMPUTE_BINDING_MISSING="spark-stream-configmaps-stardelt-compute"
        )
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(
            "✗ guard binding spark-stream-configmaps-stardelt-compute is missing",
            result.stdout,
        )

    def test_the_upstream_operator_identities_are_excluded_by_exact_name(self):
        operator = "serviceaccount/spark-operator-controller serviceaccount/spark-operator-webhook"
        result = self.run_gate(FAKE_PLATFORM_SA=operator)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        renamed = f"{operator} serviceaccount/spark-operator-driver"
        result = self.run_gate(FAKE_PLATFORM_SA=renamed)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("serviceaccount/spark-operator-driver", result.stdout)

    def test_a_can_i_yes_or_an_empty_answer_fails(self):
        for fixture in ({"FAKE_CANI": "yes"}, {"FAKE_CANI": ""}):
            with self.subTest(fixture=fixture):
                result = self.run_gate(**fixture)
                self.assertEqual(1, result.returncode, result.stdout + result.stderr)
                self.assertIn("✗ spark-executor can-i delete pods in stardelt:", result.stdout)

    def test_an_empty_compute_namespace_fails(self):
        result = self.run_gate(FAKE_COMPUTE_SA="")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(
            "✗ no spark/airflow ServiceAccount in namespace stardelt-compute",
            result.stdout,
        )

    def test_a_missing_compute_namespace_is_unverified(self):
        result = self.run_gate(FAKE_NAMESPACE_MISSING=1)
        self.assertEqual(3, result.returncode, result.stdout + result.stderr)
        self.assertIn(
            "UNVERIFIED (namespace stardelt-compute is missing)", result.stdout
        )


if __name__ == "__main__":
    unittest.main()
