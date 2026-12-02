"""`scripts/verify-spark-pipeline.sh` targets a group SparkCluster's Connect server (#2746).

Standard library only, like the other tests here: `python3 -m unittest discover -s scripts/tests`
runs them in CI, and `python3 -m pytest scripts/tests/test_verify_spark_pipeline.py -q` runs the
same tests. No cluster is touched — the files are read as text, and `bash -n` parses the script.

stardelt/stardelt#1829 removed the shared Spark Connect server, so a default naming it left the
`make verify-release` row `UNVERIFIED` for a reason that no longer exists. The Connect server now
belongs to a group SparkCluster: its driver Service is `spc-<cluster>-server`, and the cluster's
owner group must equal the task pod's group label for `spc-<cluster>-ingress` to admit it.
"""

import re
import subprocess
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "verify-spark-pipeline.sh"
MAKEFILE = REPO_ROOT / "Makefile"
SPIKE = REPO_ROOT / "scripts" / "spike-spark-pipeline-dry-run.sh"


class VerifySparkPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = SCRIPT.read_text()
        # Comments explain what was removed; only code may name the deleted server.
        cls.code = "\n".join(line for line in cls.text.splitlines()
                             if not line.lstrip().startswith("#"))

    def test_the_script_exists_and_parses(self):
        self.assertTrue(SCRIPT.is_file(), "scripts/verify-spark-pipeline.sh is missing")
        done = subprocess.run(["bash", "-n", str(SCRIPT)], capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_the_connect_url_names_the_group_clusters_server(self):
        line = next((line for line in self.code.splitlines()
                     if line.startswith("CONNECT_URL=")), None)
        self.assertIsNotNone(line, "the script has no CONNECT_URL default")
        self.assertIn("spc-$CLUSTER-server.$NS.svc.cluster.local:15002", line)
        self.assertNotIn("spark-connect", line)

    def test_the_cluster_defaults_to_the_group(self):
        self.assertIn('CLUSTER="${CLUSTER:-$GROUP}"', self.code,
                      "CLUSTER must default to GROUP so the pod's group label still admits it")

    def test_the_make_target_passes_the_cluster(self):
        recipe = re.search(r"^verify-spark-pipeline:.*\n\t(.+)$",
                           MAKEFILE.read_text(), re.MULTILINE)
        self.assertIsNotNone(recipe, "the Makefile has no verify-spark-pipeline recipe")
        self.assertIn("CLUSTER=$(CLUSTER)", recipe.group(1))

    def test_the_one_off_dry_run_spike_is_gone(self):
        self.assertFalse(SPIKE.exists(),
                         "scripts/spike-spark-pipeline-dry-run.sh still exists (it read the deleted server)")


if __name__ == "__main__":
    unittest.main()
