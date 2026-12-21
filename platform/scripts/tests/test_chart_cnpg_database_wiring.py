"""The umbrella chart wires Superset and Airflow to their CNPG metadata Clusters.

platform#3275 slice (c): the bundled Bitnami Postgres is off for both sub-charts
and each one reads its metadata database from the CNPG-generated `-pg-app`
Secret. Needs Helm and the sub-charts fetched into `chart/charts/*.tgz`
(gitignored; `helm dependency update chart`). The `lint` job runs `unittest
discover` as well and does not fetch them, so the module skips itself there; the
`helm-lint` job runs it after its dependency step and has both.
"""

import pathlib
import shutil
import subprocess
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]

HELM = shutil.which("helm")

AIRFLOW_DB_VARS = (
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
    "AIRFLOW_CONN_AIRFLOW_DB",
)
AIRFLOW_WORKLOADS = (
    "stardelt-api-server",
    "stardelt-scheduler",
    "stardelt-dag-processor",
    "stardelt-triggerer",
    "stardelt-run-airflow-migrations",
    "stardelt-create-user",
)
AIRFLOW_REF = {"name": "airflow-pg-app", "key": "uri"}
SUPERSET_REF = {"name": "superset-pg-app", "key": "password"}


def missing_subcharts():
    """Sub-chart names `chart/Chart.yaml` declares but `chart/charts/` lacks."""
    with open(REPO_ROOT / "chart" / "Chart.yaml", encoding="utf-8") as handle:
        deps = yaml.safe_load(handle).get("dependencies") or []
    present = [p.name for p in (REPO_ROOT / "chart" / "charts").glob("*.tgz")]
    return [d["name"] for d in deps
            if not any(p.startswith(d["name"] + "-") for p in present)]


def render(*settings):
    return subprocess.run(
        [HELM, "template", "stardelt", "chart", "-n", "stardelt", *settings],
        cwd=REPO_ROOT, capture_output=True, text=True,
    )


def documents(output):
    return [d for d in yaml.safe_load_all(output) if isinstance(d, dict)]


def named(docs, kind, name):
    return [d for d in docs
            if d.get("kind") == kind
            and d.get("metadata", {}).get("name") == name]


class ChartCnpgDatabaseWiringTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if HELM is None:
            raise unittest.SkipTest("helm is not on PATH")
        missing = missing_subcharts()
        if missing:
            print(f"skip: chart/charts/ lacks {', '.join(missing)} "
                  "(run `helm dependency update chart`)")
            raise unittest.SkipTest(f"chart dependencies not fetched: {', '.join(missing)}")

        cls.outputs = {}
        for app in ("superset", "airflow"):
            out = render(f"--set", f"{app}.enabled=true")
            if out.returncode != 0:
                raise AssertionError(out.stderr[-2000:])
            cls.outputs[app] = documents(out.stdout)

    def test_superset_renders_the_cnpg_cluster_and_no_bundled_postgres(self):
        docs = self.outputs["superset"]
        self.assertEqual(len(named(docs, "Cluster", "superset-pg")), 1)
        self.assertEqual(
            [d for d in docs if d.get("metadata", {}).get("name") == "stardelt-postgresql"],
            [], "the bundled Bitnami Postgres must not be rendered")

    def test_superset_env_and_db_pass_point_at_cnpg(self):
        docs = self.outputs["superset"]
        env = named(docs, "Secret", "superset-env")
        self.assertEqual(len(env), 1)
        string_data = env[0].get("stringData") or {}
        self.assertEqual(string_data.get("DB_HOST"), "superset-pg-rw")
        self.assertEqual(str(string_data.get("DB_PORT")), "5432")
        self.assertEqual(string_data.get("DB_USER"), "superset")
        self.assertEqual(string_data.get("DB_NAME"), "superset")

        workloads = (named(docs, "Deployment", "superset")
                     + named(docs, "Deployment", "superset-worker")
                     + named(docs, "Job", "superset-init-db"))
        self.assertEqual(len(workloads), 3)
        for workload in workloads:
            pod = workload["spec"]["template"]["spec"]
            containers = pod.get("containers") or []
            matches = [c for c in containers
                       if any(e.get("name") == "DB_PASS" for e in c.get("env") or [])]
            self.assertTrue(matches, f"{workload['metadata']['name']}: no DB_PASS env")
            for container in matches:
                entry = next(e for e in container["env"] if e.get("name") == "DB_PASS")
                self.assertEqual(
                    entry.get("valueFrom", {}).get("secretKeyRef"), SUPERSET_REF,
                    f"{workload['metadata']['name']}/{container['name']}",
                )

    def test_airflow_renders_the_cnpg_cluster_and_no_bundled_postgres(self):
        docs = self.outputs["airflow"]
        self.assertEqual(len(named(docs, "Cluster", "airflow-pg")), 1)
        self.assertEqual(
            [d for d in docs if d.get("metadata", {}).get("name") == "stardelt-postgresql"],
            [], "the bundled Bitnami Postgres must not be rendered")
        # The chart's own generated metadata Secret carries the Bitnami `connection`
        # key; the CNPG `airflow-pg-app` Secret replaces it.
        self.assertEqual(named(docs, "Secret", "stardelt-metadata"), [])

    def test_airflow_workloads_read_the_airflow_pg_app_uri(self):
        docs = self.outputs["airflow"]
        found = {}
        for doc in docs:
            if doc.get("kind") not in ("Deployment", "StatefulSet", "Job"):
                continue
            name = doc.get("metadata", {}).get("name")
            if name in AIRFLOW_WORKLOADS:
                found[name] = doc
        self.assertEqual(sorted(found), sorted(AIRFLOW_WORKLOADS))
        for name, doc in found.items():
            pod = doc["spec"]["template"]["spec"]
            containers = [c for c in (pod.get("initContainers") or [])
                          + (pod.get("containers") or [])
                          if not c.get("name", "").endswith("-log-groomer")]
            self.assertTrue(containers, f"{name}: no containers")
            for container in containers:
                env = {e.get("name"): e for e in container.get("env") or []}
                for var in AIRFLOW_DB_VARS:
                    self.assertIn(var, env, f"{name}/{container.get('name')}: missing {var}")
                    self.assertEqual(
                        env[var].get("valueFrom", {}).get("secretKeyRef"), AIRFLOW_REF,
                        f"{name}/{container.get('name')}/{var}",
                    )

    def test_enabled_superset_with_database_disabled_fails_clearly(self):
        out = render("--set", "superset.enabled=true",
                     "--set", "superset.database.enabled=false")
        self.assertNotEqual(out.returncode, 0)
        self.assertNotIn("kind: Cluster", out.stdout)
        self.assertIn("superset.database.enabled", out.stderr)
        self.assertIn("superset-pg", out.stderr)

    def test_enabled_airflow_with_database_disabled_fails_clearly(self):
        out = render("--set", "airflow.enabled=true",
                     "--set", "airflow.database.enabled=false")
        self.assertNotEqual(out.returncode, 0)
        self.assertNotIn("kind: Cluster", out.stdout)
        self.assertIn("airflow.database.enabled", out.stderr)
        self.assertIn("airflow-pg", out.stderr)

    def test_disabled_app_with_database_disabled_still_renders(self):
        out = render("--set", "superset.enabled=false",
                     "--set", "superset.database.enabled=false")
        self.assertEqual(out.returncode, 0, out.stderr[-2000:])
        docs = documents(out.stdout)
        self.assertEqual(named(docs, "Cluster", "superset-pg"), [])

    def test_superset_and_airflow_still_collide_on_enabled(self):
        out = render("--set", "superset.enabled=true", "--set", "airflow.enabled=true")
        self.assertEqual(out.returncode, 1)
        # Helm <= 3.18 spells the refused key `airflow.enabled`; 3.19 and newer
        # use the JSON pointer `/airflow/enabled`. Both must name the key.
        self.assertRegex(out.stderr, r"airflow[./]enabled")


if __name__ == "__main__":
    unittest.main()
