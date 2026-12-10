"""The compute namespace's driver RBAC and guard bindings (#1112 slice 4).

`manifests/spark-compute-rbac.yaml` is the namespaced half of `spark-batch-rbac.yaml` and
`spark-stream-rbac.yaml` in `stardelt-compute`; `manifests/spark-compute-guards.yaml` binds the
four batch and stream guards there. The platform namespace keeps its copies until #1112 slice 7.
"""

import copy
import pathlib
import re
import shutil
import subprocess
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
BATCH_RBAC = REPO_ROOT / "manifests" / "spark-batch-rbac.yaml"
STREAM_RBAC = REPO_ROOT / "manifests" / "spark-stream-rbac.yaml"
COMPUTE_RBAC = REPO_ROOT / "manifests" / "spark-compute-rbac.yaml"
COMPUTE_GUARDS = REPO_ROOT / "manifests" / "spark-compute-guards.yaml"
JANITOR = REPO_ROOT / "manifests" / "spark-confmap-janitor.yaml"
MAKEFILE = REPO_ROOT / "Makefile"

COMPUTE_NAMESPACE = "stardelt-compute"
NAMESPACED_KINDS = {"ServiceAccount", "Role", "RoleBinding"}

EXPECTED_GUARD_POLICIES = sorted(
    [
        "spark-batch-executor-pods",
        "spark-batch-configmaps",
        "spark-stream-executor-pods",
        "spark-stream-configmaps",
    ]
)


def load_docs(path):
    return [d for d in yaml.safe_load_all(path.read_text()) if d]


class SparkComputeRbac(unittest.TestCase):
    def test_every_namespaced_driver_object_has_its_compute_twin(self):
        expected = {}
        for path in (BATCH_RBAC, STREAM_RBAC):
            for doc in load_docs(path):
                if doc.get("kind") not in NAMESPACED_KINDS:
                    continue
                twin = copy.deepcopy(doc)
                twin["metadata"]["namespace"] = COMPUTE_NAMESPACE
                for subject in twin.get("subjects", []) or []:
                    if subject.get("name") == "airflow-worker":
                        continue
                    if "namespace" in subject:
                        subject["namespace"] = COMPUTE_NAMESPACE
                expected[(twin["kind"], twin["metadata"]["name"])] = twin
        actual = {
            (d["kind"], d["metadata"]["name"]): d
            for d in load_docs(COMPUTE_RBAC)
            if d.get("kind") in NAMESPACED_KINDS
        }
        self.assertEqual(sorted(actual), sorted(expected))
        for key, want in expected.items():
            self.assertEqual(actual[key], want, f"{key} differs from its platform-namespace source")

    def test_the_airflow_worker_stays_in_the_platform_namespace(self):
        binding = next(
            d
            for d in load_docs(COMPUTE_RBAC)
            if d.get("kind") == "RoleBinding" and d["metadata"]["name"] == "airflow-spark-submitter"
        )
        self.assertEqual(
            binding["subjects"],
            [{"kind": "ServiceAccount", "name": "airflow-worker", "namespace": "stardelt"}],
        )

    def test_the_four_guards_are_bound_in_the_compute_namespace(self):
        docs = load_docs(COMPUTE_GUARDS)
        self.assertEqual(sorted(d["spec"]["policyName"] for d in docs), EXPECTED_GUARD_POLICIES)
        for doc in docs:
            policy = doc["spec"]["policyName"]
            self.assertEqual(doc["metadata"]["name"], f"{policy}-{COMPUTE_NAMESPACE}")
            self.assertEqual(doc["spec"]["validationActions"], ["Deny"])
            self.assertEqual(
                doc["spec"]["matchResources"],
                {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": COMPUTE_NAMESPACE}}},
            )

    def test_the_janitor_renders_into_the_compute_namespace(self):
        rendered = re.sub(r"(?m)namespace: stardelt$", f"namespace: {COMPUTE_NAMESPACE}", JANITOR.read_text())
        docs = [d for d in yaml.safe_load_all(rendered) if d]
        self.assertGreater(len(docs), 0)
        for doc in docs:
            self.assertEqual(doc["metadata"].get("namespace"), COMPUTE_NAMESPACE, doc["metadata"])
            for subject in doc.get("subjects", []) or []:
                self.assertEqual(subject.get("namespace"), COMPUTE_NAMESPACE, subject)

    def test_install_spark_applies_them_after_the_namespace(self):
        if shutil.which("make") is None:
            self.skipTest("no make on PATH")
        proc = subprocess.run(
            ["make", "-n", "install-spark", "NAMESPACE=stardelt"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = proc.stdout
        namespace_at = out.find("kubectl apply -f manifests/spark-compute-namespace.yaml")
        self.assertGreaterEqual(namespace_at, 0, "install-spark does not apply the compute namespace")
        for fragment in (
            "kubectl apply -f manifests/spark-compute-rbac.yaml",
            "kubectl apply -f manifests/spark-compute-guards.yaml",
            f"namespace: {COMPUTE_NAMESPACE}/' manifests/spark-confmap-janitor.yaml",
        ):
            at = out.find(fragment)
            self.assertGreaterEqual(at, 0, f"install-spark does not apply {fragment}")
            self.assertGreater(at, namespace_at, f"{fragment} comes before the compute namespace")


if __name__ == "__main__":
    unittest.main()
