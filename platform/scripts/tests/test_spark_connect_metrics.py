"""A group SparkCluster's server never exposes the UI or its metrics (#607, platform#1158).

The shared Connect server used to turn `spark.ui.enabled` and `spark.ui.prometheus.enabled`
on because it was the scraped endpoint; it is gone (stardelt/stardelt#1829) and this file
keeps the rule that mattered afterwards: a per-user SparkCluster server reads the runtime
catalogue and stays dark.
"""

import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
CATALOGUE = ROOT / "chart" / "files" / "spark-runtimes.json"


class SparkConnectMetricsTest(unittest.TestCase):
    def test_the_per_user_catalogue_keeps_the_ui_dark(self):
        with open(CATALOGUE, encoding="utf-8") as handle:
            catalogue = yaml.safe_load(handle)
        self.assertEqual(1, len(catalogue), "the catalogue carries exactly one runtime")
        spark_conf = next(iter(catalogue.values()))["sparkConf"]
        self.assertEqual("false", spark_conf.get("spark.ui.enabled"),
                         "per-user SparkCluster servers must not expose a UI")
        self.assertIn(spark_conf.get("spark.ui.prometheus.enabled"), (None, "false"),
                      "per-user SparkCluster servers must not serve Prometheus text")


if __name__ == "__main__":
    unittest.main()
