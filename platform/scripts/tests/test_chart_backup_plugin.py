"""The umbrella chart's Postgres backups are the barman-cloud plugin (platform#1276, #1284).

The bug this pins: CI stayed green while the chart rendered the native
`spec.backup.barmanObjectStore`, because the old shape is valid YAML. The
divergence is semantic, so it needs a test, not a lint.
"""
import pathlib
import re
import shutil
import subprocess
import unittest

import yaml

REPO = pathlib.Path(__file__).resolve().parents[2]
CHART = REPO / "chart"
HELM = shutil.which("helm")


def missing_subcharts():
    """Sub-chart names `chart/Chart.yaml` declares but `chart/charts/` lacks."""
    with open(CHART / "Chart.yaml", encoding="utf-8") as handle:
        deps = yaml.safe_load(handle).get("dependencies") or []
    present = [p.name for p in (CHART / "charts").glob("*.tgz")]
    return [d["name"] for d in deps
            if not any(p.startswith(d["name"] + "-") for p in present)]


class ChartBackupPlugin(unittest.TestCase):
    def test_the_plugin_is_a_pinned_dependency(self):
        chart = (CHART / "Chart.yaml").read_text()
        self.assertIn("name: plugin-barman-cloud", chart)
        self.assertIn("version: 0.9.0", chart)
        self.assertIn("condition: postgres.backup.enabled", chart)

    def test_nova_pg_names_the_plugin_and_not_the_native_store(self):
        template = (CHART / "templates" / "nova-pg.yaml").read_text()
        self.assertNotIn("barmanObjectStore", template)
        self.assertIn("barmanObjectName: nova-pg-backups", template)
        self.assertIn("method: plugin", template)
        self.assertIn("pluginConfiguration:", template)

    def test_the_six_object_stores_render_before_the_clusters_can_name_them(self):
        template = (CHART / "templates" / "cnpg-objectstore.yaml").read_text()
        for cluster in (
            "nova-pg",
            "lakekeeper-pg",
            "openfga-pg",
            "keycloak-pg",
            "superset-pg",
            "airflow-pg",
        ):
            self.assertIn(f'"{cluster}"', template)
        self.assertIn("helm.sh/hook: post-install,post-upgrade", template)

    def test_superset_and_airflow_pg_name_the_plugin_and_not_the_native_store(self):
        for name, cluster in (
            ("superset-pg.yaml", "superset-pg"),
            ("airflow-pg.yaml", "airflow-pg"),
        ):
            template = (CHART / "templates" / name).read_text()
            self.assertNotIn("barmanObjectStore", template, name)
            self.assertIn(f"barmanObjectName: {cluster}-backups", template, name)
            self.assertIn("method: plugin", template, name)
            self.assertIn("pluginConfiguration:", template, name)

    def test_the_chart_installs_the_crd_it_uses(self):
        # A sub-chart's crds/ directory is not installed by Helm; this chart renders its
        # CRD from templates/, which is why the dependency works at all.
        chart = (CHART / "Chart.yaml").read_text()
        self.assertIn("repository: https://cloudnative-pg.github.io/charts", chart)

    def test_lakekeeper_and_keycloak_use_the_plugin(self):
        template = (CHART / "templates" / "cnpg-postgres.yaml").read_text()
        keycloak = (CHART / "templates" / "keycloak.yaml").read_text()
        for name, text in (("cnpg-postgres.yaml", template), ("keycloak.yaml", keycloak)):
            self.assertNotIn("barmanObjectStore", text, name)
            self.assertIn("method: plugin", text, name)
            self.assertIn("pluginConfiguration:", text, name)
        self.assertIn("barmanObjectName: lakekeeper-pg-backups", template)
        self.assertIn("barmanObjectName: keycloak-pg-backups", keycloak)

    def test_every_chart_cluster_pins_the_image_the_manifest_pins(self):
        # The chart is values-only: the templates carry an expression, the image lives in
        # chart/values.yaml, and it must equal the manifest of the same Cluster.
        values = yaml.safe_load((CHART / "values.yaml").read_text())
        cases = [
            # (template, expression it must contain, resolved value, manifest)
            (
                "cnpg-postgres.yaml",
                "{{ .Values.postgres.image }}",
                values["postgres"]["image"],
                "cnpg-postgres.yaml",
            ),
            (
                "keycloak.yaml",
                "{{ $kc.postgres.image }}",
                values["identity"]["keycloak"]["postgres"]["image"],
                "keycloak.yaml",
            ),
            (
                "nova-pg.yaml",
                "{{ .Values.nova.database.image }}",
                values["nova"]["database"]["image"],
                "nova-pg.yaml",
            ),
            (
                "superset-pg.yaml",
                "{{ .Values.superset.database.image }}",
                values["superset"]["database"]["image"],
                "superset-pg.yaml",
            ),
            (
                "airflow-pg.yaml",
                "{{ .Values.airflow.database.image }}",
                values["airflow"]["database"]["image"],
                "airflow-pg.yaml",
            ),
        ]
        for template_name, expression, value, manifest_name in cases:
            template = (CHART / "templates" / template_name).read_text()
            self.assertIn("imageName:", template, template_name)
            self.assertIn(expression, template, template_name)
            manifest = (REPO / "manifests" / manifest_name).read_text()
            pinned = re.findall(r"^\s+imageName:\s*(\S+)\s*$", manifest, re.M)
            self.assertEqual(len(pinned), 1, manifest_name)
            self.assertEqual(value, pinned[0], template_name)
        # 17.x stays on the catalog Cluster on purpose: 17 -> 18 is a dump/restore.
        self.assertIn("17.12-system-trixie", values["postgres"]["image"])

    def test_superset_and_airflow_subcharts_are_not_half_switched_to_cnpg(self):
        # #3644 slice (a) adds the two Clusters and their database blocks, but the
        # umbrella chart's Superset/Airflow subcharts still use bundled Bitnami
        # Postgres (#3644 steps 2-4). A later slice switches them; fail if only one
        # half of that switch lands (postgresql off without CNPG wiring, or CNPG
        # wiring present while postgresql stays on).
        values = yaml.safe_load((CHART / "values.yaml").read_text())
        superset = values["superset"]
        airflow = values["airflow"]
        self.assertTrue(superset["database"]["enabled"], "superset")
        self.assertTrue(airflow["database"]["enabled"], "airflow")
        superset_wired = (
            superset.get("database", {}).get("host") == "superset-pg-rw"
            and any(
                entry.get("name") == "DB_PASS"
                and entry.get("valueFrom", {})
                .get("secretKeyRef", {})
                .get("name") == "superset-pg-app"
                and entry.get("valueFrom", {})
                .get("secretKeyRef", {})
                .get("key") == "password"
                for entry in superset.get("extraEnvRaw", [])
            )
        )
        builtins = airflow.get("enableBuiltInSecretEnvVars", {})
        airflow_wired = (
            airflow.get("data", {}).get("metadataSecretName") == "airflow-pg-app"
            and builtins.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN") is False
            and builtins.get("AIRFLOW_CONN_AIRFLOW_DB") is False
            and {
                (entry.get("envName"), entry.get("secretName"), entry.get("secretKey"))
                for entry in airflow.get("secret", [])
            }
            >= {
                ("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "airflow-pg-app", "uri"),
                ("AIRFLOW_CONN_AIRFLOW_DB", "airflow-pg-app", "uri"),
            }
        )
        for app, wired in (("superset", superset_wired), ("airflow", airflow_wired)):
            bundled = values[app]["postgresql"]["enabled"]
            self.assertNotEqual(
                bundled,
                wired,
                f"{app}: umbrella chart is half-wired "
                f"(postgresql.enabled={bundled}, CNPG wiring={wired}); switch both together",
            )
            template = (CHART / "templates" / f"{app}-pg.yaml").read_text()
            if bundled:
                self.assertIn("not yet switched", template, app)
                self.assertIn("chart/values.yaml", template, app)


class ChartObjectStoreGates(unittest.TestCase):
    """The chart's ObjectStore hook respects each app's `enabled` and `database.enabled`."""

    @classmethod
    def setUpClass(cls):
        if HELM is None:
            raise unittest.SkipTest("helm is not on PATH")
        missing = missing_subcharts()
        if missing:
            print(f"skip: chart/charts/ lacks {', '.join(missing)} "
                  "(run `helm dependency update chart`)")
            raise unittest.SkipTest(f"chart dependencies not fetched: {', '.join(missing)}")

    def object_stores(self, *settings):
        out = subprocess.run(
            [HELM, "template", "stardelt", "chart", "-n", "stardelt", *settings],
            cwd=REPO,
            capture_output=True,
            text=True,
        )
        self.assertEqual(out.returncode, 0, out.stderr[-2000:])
        return {
            doc["metadata"]["name"]
            for doc in yaml.safe_load_all(out.stdout)
            if isinstance(doc, dict) and doc.get("kind") == "ObjectStore"
        }

    def test_defaults_render_the_four_base_object_stores(self):
        stores = self.object_stores()
        self.assertEqual(
            stores,
            {
                "lakekeeper-pg-backups",
                "openfga-pg-backups",
                "keycloak-pg-backups",
                "nova-pg-backups",
            },
        )

    def test_superset_object_store_follows_superset_enabled_and_database_enabled(self):
        with_superset = self.object_stores("--set", "superset.enabled=true")
        self.assertEqual(len(with_superset), 5)
        self.assertIn("superset-pg-backups", with_superset)
        without_database = self.object_stores(
            "--set", "superset.enabled=true", "--set", "superset.database.enabled=false"
        )
        self.assertEqual(len(without_database), 4)
        self.assertNotIn("superset-pg-backups", without_database)

    def test_airflow_object_store_follows_airflow_enabled_and_database_enabled(self):
        with_airflow = self.object_stores("--set", "airflow.enabled=true")
        self.assertEqual(len(with_airflow), 5)
        self.assertIn("airflow-pg-backups", with_airflow)
        without_database = self.object_stores(
            "--set", "airflow.enabled=true", "--set", "airflow.database.enabled=false"
        )
        self.assertEqual(len(without_database), 4)
        self.assertNotIn("airflow-pg-backups", without_database)


if __name__ == "__main__":
    unittest.main()
