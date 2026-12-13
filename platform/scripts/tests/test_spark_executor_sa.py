"""The Spark executor runs as a token-less ServiceAccount created by install-spark (#3097)."""

import json
import pathlib
import shutil
import subprocess
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MANIFEST = REPO_ROOT / "manifests" / "spark-executor-serviceaccount.yaml"
RUNTIMES = REPO_ROOT / "chart" / "files" / "spark-runtimes.json"
VERIFY = REPO_ROOT / "scripts" / "verify-compute.sh"


class SparkExecutorServiceAccount(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.docs = [d for d in yaml.safe_load_all(MANIFEST.read_text()) if d]
        cls.doc = cls.docs[0]
        cls.name = cls.doc["metadata"]["name"]

    def test_the_manifest_is_one_token_less_service_account(self):
        self.assertEqual(len(self.docs), 1)
        self.assertEqual(self.doc["kind"], "ServiceAccount")
        self.assertEqual(self.doc["metadata"]["name"], "spark-executor")
        self.assertEqual(self.doc["metadata"]["namespace"], "stardelt-compute")
        self.assertIs(self.doc.get("automountServiceAccountToken"), False)
        self.assertEqual(
            self.doc["metadata"].get("labels"),
            {"app.kubernetes.io/name": "spark-executor",
             "app.kubernetes.io/part-of": "stardelt"},
        )

    def test_it_is_the_name_every_runtime_and_policy_uses(self):
        runtimes = json.loads(RUNTIMES.read_text())
        for runtime_name, entry in runtimes.items():
            self.assertEqual(
                entry.get("serviceAccount"), self.name,
                f"runtime {runtime_name} uses {entry.get('serviceAccount')!r}",
            )

    @unittest.skipUnless(shutil.which("make"), "make not installed")
    def test_install_spark_applies_it(self):
        result = subprocess.run(
            ["make", "-n", "install-spark", "NAMESPACE=stardelt"],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("kubectl apply -f manifests/spark-executor-serviceaccount.yaml",
                      result.stdout)

    def test_verify_compute_checks_it_and_parses(self):
        text = VERIFY.read_text()
        self.assertIn("get serviceaccount spark-executor", text)
        # Slice 5: the server and its guards live in the compute namespace behind a
        # platform alias (stardelt/stardelt#3083).
        self.assertIn('COMPUTE="${NS}-compute"', text)
        self.assertIn("spec.externalName", text)
        self.assertIn('spc-$name-server.${COMPUTE}.svc.cluster.local', text)
        self.assertIn('kubectl -n "$COMPUTE" get sparkconnects.sparkoperator.k8s.io', text)
        self.assertIn('kubectl -n "$COMPUTE" get networkpolicy "spc-$name-ingress"', text)
        result = subprocess.run(
            ["bash", "-n", str(VERIFY)], capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)