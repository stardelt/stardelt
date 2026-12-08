"""The stardelt-compute namespace exists, with the restricted Pod Security floor and the
token-less executor identity; nothing runs in it yet (#1112 slice 1)."""

import pathlib
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MANIFEST = REPO_ROOT / "manifests" / "spark-compute-namespace.yaml"
MAKEFILE = REPO_ROOT / "Makefile"

EXPECTED_LABELS = {
    "app.kubernetes.io/part-of": "stardelt",
    "stardelt.io/compute-for": "stardelt",
    "pod-security.kubernetes.io/enforce": "restricted",
    "pod-security.kubernetes.io/enforce-version": "latest",
    "pod-security.kubernetes.io/audit": "restricted",
    "pod-security.kubernetes.io/audit-version": "latest",
    "pod-security.kubernetes.io/warn": "restricted",
    "pod-security.kubernetes.io/warn-version": "latest",
}


class SparkComputeNamespaceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.docs = [d for d in yaml.safe_load_all(MANIFEST.read_text()) if d]
        cls.namespace = next(d for d in cls.docs if d.get("kind") == "Namespace")
        cls.service_account = next(d for d in cls.docs if d.get("kind") == "ServiceAccount")

    def test_the_manifest_has_exactly_one_namespace_and_one_service_account(self):
        kinds = [d.get("kind") for d in self.docs]
        self.assertEqual(kinds.count("Namespace"), 1)
        self.assertEqual(kinds.count("ServiceAccount"), 1)

    def test_the_namespace_labels_are_the_eight_expected_ones(self):
        self.assertEqual(self.namespace["metadata"]["labels"], EXPECTED_LABELS)

    def test_the_namespace_is_named_stardelt_compute(self):
        self.assertEqual(self.namespace["metadata"]["name"], "stardelt-compute")

    def test_the_service_account_is_spark_executor_in_the_compute_namespace(self):
        self.assertEqual(self.service_account["metadata"]["name"], "spark-executor")
        self.assertEqual(self.service_account["metadata"]["namespace"], "stardelt-compute")
        self.assertFalse(self.service_account.get("automountServiceAccountToken", True))

    def test_the_service_account_carries_the_two_labels(self):
        self.assertEqual(
            self.service_account["metadata"].get("labels"),
            {
                "app.kubernetes.io/name": "spark-executor",
                "app.kubernetes.io/part-of": "stardelt",
            },
        )

    def test_no_role_rolebinding_secret_or_pod_is_in_the_file(self):
        kinds = {d.get("kind") for d in self.docs}
        for forbidden in ("Role", "RoleBinding", "Secret", "Pod"):
            self.assertNotIn(forbidden, kinds)

    def test_install_spark_applies_the_manifest(self):
        makefile = MAKEFILE.read_text()
        install_spark = makefile.split("install-spark:", 1)[1].split("\n\n", 1)[0]
        self.assertIn("kubectl apply -f manifests/spark-compute-namespace.yaml", install_spark)


if __name__ == "__main__":
    unittest.main()