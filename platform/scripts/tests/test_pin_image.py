"""The pin script: which deployment it targets and which image form it writes.

``scripts/pin-image.sh`` resolves a tag to a digest and pins the object that runs it
(a Deployment for most apps, the Spark runtime ConfigMap for Spark). Two things about it
are easy to get wrong and expensive when they are: the object an app actually runs in,
and the form of the reference it writes — the manifests carry ``repo:dev@sha256:…``, and
a live Deployment written as ``repo@sha256:…`` disagrees with them, so the next
``kubectl apply`` flips the pod spec and rolls the pods for nothing (platform#414).

The script is exercised against a fake ``kubectl`` and a fake ``curl``, the pattern the
other script tests use.
"""

import os
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "pin-image.sh"

DIGEST = "sha256:" + "ab" * 32
OTHER_DIGEST = "sha256:" + "cd" * 32

FAKE_KUBECTL = '''#!/usr/bin/env python3
import os
import sys

args = sys.argv[1:]
log = os.environ.get("FAKE_LOG")
if log:
    with open(log, "a") as handle:
        handle.write(" ".join(args) + "\\n")

if "set" in args and "image" in args:
    print([a for a in args if "=" in a and not a.startswith("-")][-1])
    sys.exit(0)

if "set" in args and "env" in args:
    names = [a.split("/", 1)[1] for a in args if a.startswith("deploy/")]
    print("deployment.apps/" + " updated, deployment.apps/".join(names) + " updated")
    sys.exit(0)

if "rollout" in args:
    print('deployment "app" successfully rolled out')
    sys.exit(0)

if "get" in args and "deploy" in args:
    name = args[args.index("deploy") + 1]
    missing = [m for m in os.environ.get("FAKE_MISSING", "").split(",") if m]
    if name in missing:
        print(
            'Error from server (NotFound): deployments.apps "%s" not found' % name,
            file=sys.stderr,
        )
        sys.exit(1)
    if any("].image}" in a for a in args):
        print(os.environ.get("FAKE_CURRENT_IMAGE", ""))
        sys.exit(0)
    print(os.environ.get("FAKE_CONTAINER") or "app")
    sys.exit(0)

if "get" in args and "cronjob" in args:
    name = args[args.index("cronjob") + 1]
    missing = [m for m in os.environ.get("FAKE_MISSING", "").split(",") if m]
    if name in missing:
        print(
            'Error from server (NotFound): cronjobs.batch "%s" not found' % name,
            file=sys.stderr,
        )
        sys.exit(1)
    print("sync")
    sys.exit(0)

if "get" in args and "configmap" in args:
    print("configmap/stardelt-spark-runtimes")
    sys.exit(0)

if "apply" in args:
    payload = sys.stdin.read()
    if log:
        with open(log, "a") as handle:
            handle.write("apply " + payload.replace("\\n", " ") + "\\n")
    print("configmap/stardelt-spark-runtimes created")
    sys.exit(0)

print("fake kubectl: unsupported: " + " ".join(args), file=sys.stderr)
sys.exit(96)
'''

FAKE_CURL = '''#!/usr/bin/env python3
import os
import sys

args = " ".join(sys.argv[1:])
if "/v2/" in args:
    print("docker-content-digest: " + os.environ.get("FAKE_DIGEST", "sha256:" + "00" * 32))
else:
    print('{"token": "fake-token"}')
'''

# The operator pin asks helm for the release status when `helm` exists; a fake that reports
# no release keeps the test off a real kubeconfig and lets the chart-sync step skip.
FAKE_HELM = '''#!/usr/bin/env python3
import sys
sys.exit(1)
'''


class PinImageTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="pin-image-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        for name, body in (("kubectl", FAKE_KUBECTL), ("curl", FAKE_CURL), ("helm", FAKE_HELM)):
            path = self.bin / name
            path.write_text(body)
            path.chmod(0o755)
        self.log = self.tmp / "kubectl.log"
        self.work = self.tmp / "work"
        (self.work / "manifests").mkdir(parents=True)
        # The script resolves manifests/, helm-values/ and chart/files/ from its own directory
        # (`dirname "$0"/..`), not from the caller's cwd, so it is copied into the fixture tree
        # and run from there.
        self.scripts = self.work / "scripts"
        self.scripts.mkdir()
        shutil.copy(SCRIPT, self.scripts / SCRIPT.name)
        shutil.copy(
            REPO / "scripts" / "sync-operator-chart.sh",
            self.scripts / "sync-operator-chart.sh",
        )
        self.script = self.scripts / SCRIPT.name
        self.manifest = self.work / "manifests" / "nova-deployment.yaml"
        self.manifest.write_text(
            "    containers:\n"
            "      - name: app\n"
            "        image: ghcr.io/stardelt/nova:dev@sha256:" + "00" * 32 + "\n"
        )

    def run_pin(
        self, app="nova", current="", digest=DIGEST, missing="", env=None, container=""
    ):
        env = dict(os.environ, **(env or {}))
        env["PATH"] = str(self.bin) + os.pathsep + env["PATH"]
        env["FAKE_LOG"] = str(self.log)
        env["FAKE_DIGEST"] = digest
        env["FAKE_CURRENT_IMAGE"] = current
        env["FAKE_MISSING"] = missing
        env["FAKE_CONTAINER"] = container
        return subprocess.run(
            ["bash", str(self.script), app],
            cwd=self.work,
            env=env,
            capture_output=True,
            text=True,
        )

    def fixture(self, relative, text):
        """Write a fixture file under the work tree, creating its directory."""
        path = self.work / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        return path

    def calls(self):
        return self.log.read_text() if self.log.exists() else ""

    def test_the_reference_keeps_the_tag_like_the_manifests(self):
        self.run_pin("nova", current="ghcr.io/stardelt/nova:dev@sha256:" + "00" * 32)
        self.assertIn("app=ghcr.io/stardelt/nova:dev@" + DIGEST, self.calls())
        # the manifest carries the same form, so the next apply is a no-op
        self.assertIn("ghcr.io/stardelt/nova:dev@" + DIGEST, self.manifest.read_text())

    def test_a_tagless_current_image_is_already_pinned(self):
        proc = self.run_pin("nova", current="ghcr.io/stardelt/nova@" + DIGEST)
        self.assertIn("already pinned", proc.stdout)
        self.assertNotIn("set image", self.calls())

    def test_the_same_digest_with_the_tag_is_already_pinned(self):
        proc = self.run_pin("nova", current="ghcr.io/stardelt/nova:dev@" + DIGEST)
        self.assertIn("already pinned", proc.stdout)
        self.assertNotIn("set image", self.calls())

    def test_a_different_digest_is_set_in_the_readable_form(self):
        proc = self.run_pin("nova", current="ghcr.io/stardelt/nova:dev@sha256:" + "00" * 32)
        self.assertNotIn("already pinned", proc.stdout)
        self.assertIn("app=ghcr.io/stardelt/nova:dev@" + DIGEST, self.calls())

    def test_the_manifest_is_written_relative_to_the_script_not_the_caller(self):
        # The repository-root invocation (`./platform/scripts/pin-image.sh nova`) must write
        # platform/manifests/nova-deployment.yaml, not a path under the caller's cwd — and must
        # not die after moving the Deployment (platform#156).
        env = dict(os.environ)
        env["PATH"] = str(self.bin) + os.pathsep + env["PATH"]
        env["FAKE_LOG"] = str(self.log)
        env["FAKE_DIGEST"] = DIGEST
        env["FAKE_CURRENT_IMAGE"] = "ghcr.io/stardelt/nova:dev@sha256:" + "00" * 32
        proc = subprocess.run(
            ["bash", str(self.script), "nova"],
            cwd=self.tmp,
            env=env,
            capture_output=True,
            text=True,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("ghcr.io/stardelt/nova:dev@" + DIGEST, self.manifest.read_text())

    def test_a_missing_deployment_fails_loudly(self):
        proc = self.run_pin("nova", missing="nova")
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("NotFound", proc.stderr)

    def spark_fixtures(self):
        """The three files a spark pin writes: the catalogue, the pod-guard fixture and the loader."""
        zero = "00" * 32
        catalogue = self.work / "chart" / "files" / "spark-runtimes.json"
        catalogue.parent.mkdir(parents=True, exist_ok=True)
        catalogue.write_text(
            '{"spark-4.1-py3.13": {"image": "ghcr.io/stardelt/spark:dev@sha256:'
            + zero
            + '"}}\n'
        )
        # The measured executor shape of scripts/verify-spark-pod-guard.sh: that check compares
        # this file with the manifest, so the pin has to move it too (#209).
        fixture = self.fixture(
            "scripts/fixtures/spark-executor-pod.yaml",
            "  containers:\n"
            "    - name: spark-kubernetes-executor\n"
            "      image: ghcr.io/stardelt/spark:dev@sha256:" + zero + "\n",
        )
        # A `spark-pipeline` task's pod runs the same image through the loader's environment;
        # `scripts/check-spark-image-pin.sh` refuses the two when they differ (#1083).
        loader = self.fixture(
            "helm-values/airflow.yaml",
            "      - name: PIPELINE_SPARK_IMAGE\n"
            "        value: ghcr.io/stardelt/spark:dev@sha256:" + zero + "\n",
        )
        return catalogue, fixture, loader

    def apply_payloads(self):
        return [
            line[len("apply ") :]
            for line in self.calls().splitlines()
            if line.startswith("apply ")
        ]

    def test_a_spark_pin_applies_the_runtime_catalogue_configmap(self):
        catalogue, fixture, loader = self.spark_fixtures()
        self.run_pin("spark", current="ghcr.io/stardelt/spark:dev@sha256:" + "00" * 32)
        calls = self.calls()
        self.assertIn("get configmap stardelt-spark-runtimes", calls)
        self.assertNotIn("set image", calls, "there is no shared Deployment left to roll (#1829)")
        payloads = self.apply_payloads()
        self.assertEqual(len(payloads), 1, calls)
        document = json.loads(payloads[0])
        self.assertEqual(document["kind"], "ConfigMap")
        self.assertEqual(document["metadata"]["name"], "stardelt-spark-runtimes")
        self.assertTrue(
            json.loads(document["data"]["spark-4.1-py3.13"])["image"].endswith(
                "@" + DIGEST
            )
        )
        # the cluster half comes after the file was written, not instead of it
        self.assertIn(DIGEST, catalogue.read_text())
        # the pod-guard fixture follows the pin, or its executor-shape case drifts (#209)
        self.assertIn("ghcr.io/stardelt/spark:dev@" + DIGEST, fixture.read_text())
        # the loader's spark-pipeline pod follows the pin, or check-spark-image-pin fails (#1083)
        self.assertIn("ghcr.io/stardelt/spark:dev@" + DIGEST, loader.read_text())

    def test_a_spark_pin_without_a_cluster_writes_no_configmap(self):
        catalogue, fixture, _ = self.spark_fixtures()
        self.run_pin(
            "spark",
            current="ghcr.io/stardelt/spark:dev@sha256:" + "00" * 32,
            env={"WRITE_MANIFEST_ONLY": "1"},
        )
        self.assertEqual(self.apply_payloads(), [], self.calls())
        self.assertEqual(self.calls().count("get configmap"), 0, self.calls())
        self.assertIn(DIGEST, catalogue.read_text())

    def test_dev_refresh_spark_applies_the_resolved_digest_and_leaves_files_alone(self):
        """`make dev-refresh APP=spark` moves the live ConfigMap, not the tracked pins.

        The cluster ConfigMap must get the resolved digest even though WRITE_MANIFEST=0
        leaves `chart/files/spark-runtimes.json` untouched; rendering the on-disk file would
        apply the previous digest and undo the refresh.
        """
        catalogue, fixture, loader = self.spark_fixtures()
        before = (catalogue.read_text(), fixture.read_text(), loader.read_text())
        proc = self.run_pin("spark", env={"WRITE_MANIFEST": "0"})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        payloads = self.apply_payloads()
        self.assertEqual(len(payloads), 1, self.calls())
        document = json.loads(payloads[0])
        image = json.loads(document["data"]["spark-4.1-py3.13"])["image"]
        self.assertTrue(image.endswith("@" + DIGEST), image)
        self.assertNotIn("00" * 32, image)
        self.assertEqual(
            (catalogue.read_text(), fixture.read_text(), loader.read_text()), before
        )

    def test_dev_refresh_spark_refuses_an_ambiguous_or_digestless_catalogue(self):
        """The live ConfigMap rewrite must move exactly one spark image, not guess."""
        zero = "00" * 32
        cases = {
            "second runtime entry": (
                '{"spark-4.1-py3.13": {"image": "ghcr.io/stardelt/spark:dev@sha256:' + zero + '"},'
                ' "spark-4.2": {"image": "ghcr.io/stardelt/spark:dev@sha256:' + zero + '"}}\n'
            ),
            "digestless image": (
                '{"spark-4.1-py3.13": {"image": "ghcr.io/stardelt/spark:dev"}}\n'
            ),
        }
        for name, text in cases.items():
            with self.subTest(case=name):
                if self.log.exists():
                    self.log.unlink()
                catalogue, _, _ = self.spark_fixtures()
                catalogue.write_text(text)
                proc = self.run_pin("spark", env={"WRITE_MANIFEST": "0"})
                self.assertNotEqual(proc.returncode, 0, proc.stdout)
                self.assertIn("expected exactly one ghcr.io/stardelt/spark image", proc.stderr)
                self.assertEqual(self.apply_payloads(), [], self.calls())
                self.assertNotIn("image set to", proc.stdout)
                self.assertEqual(catalogue.read_text(), text)

    def test_dev_refresh_spark_leaves_a_foreign_image_untouched(self):
        zero = "00" * 32
        catalogue, _, _ = self.spark_fixtures()
        catalogue.write_text(
            '{"spark-4.1-py3.13": {"image": "ghcr.io/stardelt/spark:dev@sha256:' + zero + '"},'
            ' "other": {"image": "ghcr.io/example/spark:dev@sha256:' + zero + '"}}\n'
        )
        proc = self.run_pin("spark", env={"WRITE_MANIFEST": "0"})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        document = json.loads(self.apply_payloads()[0])
        self.assertTrue(
            json.loads(document["data"]["spark-4.1-py3.13"])["image"].endswith("@" + DIGEST)
        )
        self.assertEqual(
            json.loads(document["data"]["other"])["image"],
            "ghcr.io/example/spark:dev@sha256:" + zero,
        )

    def airflow_fixtures(self):
        """The two files an airflow pin writes: helm-values/airflow.yaml and the group-roles CronJob."""
        zero = "00" * 32
        values = self.fixture(
            "helm-values/airflow.yaml",
            "# stardelt-owned image with DAGs baked in\n"
            "images:\n"
            "  airflow:\n"
            "    repository: ghcr.io/stardelt/airflow\n"
            "    tag: demo\n"
            "    digest: sha256:" + zero + "\n"
            "    pullPolicy: IfNotPresent\n"
            "\n"
            "  # KubernetesExecutor task pods: the executor builds their image as\n"
            "  # `<repository>:<tag>` from these two settings, which override the pod template.\n"
            "  - name: AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_REPOSITORY\n"
            "    value: ghcr.io/stardelt/airflow\n"
            "  - name: AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_TAG\n"
            '    value: "demo@sha256:' + zero + '"\n'
            # The dbt task image has the same `:demo@sha256:` shape; an airflow pin must not move it.
            "  - name: PIPELINE_DBT_IMAGE\n"
            "    value: ghcr.io/stardelt/dbt:demo@sha256:" + "cd" * 32 + "\n",
        )
        roles = self.fixture(
            "manifests/airflow-group-roles.yaml",
            "apiVersion: batch/v1\n"
            "kind: CronJob\n"
            "metadata:\n"
            "  name: airflow-group-roles\n"
            "spec:\n"
            "  jobTemplate:\n"
            "    spec:\n"
            "      template:\n"
            "        spec:\n"
            "          containers:\n"
            "            - name: sync\n"
            "              image: ghcr.io/stardelt/airflow:demo@sha256:" + zero + "\n",
        )
        return values, roles

    def test_airflow_moves_all_four_deployments(self):
        values, roles = self.airflow_fixtures()
        self.run_pin(
            "airflow",
            current="ghcr.io/stardelt/airflow:demo@sha256:" + "00" * 32,
            container="airflow",
        )
        calls = self.calls()
        # The API server runs DAGs for a request; the scheduler imports them and builds every
        # task pod. Moving the first alone leaves schedules on the old code (platform#1460).
        for expected in (
            "set image deploy/airflow-api-server airflow=ghcr.io/stardelt/airflow:demo@",
            "set image deploy/airflow-scheduler scheduler=ghcr.io/stardelt/airflow:demo@",
            "set image deploy/airflow-dag-processor dag-processor=ghcr.io/stardelt/airflow:demo@",
            "set image deploy/airflow-triggerer triggerer=ghcr.io/stardelt/airflow:demo@",
        ):
            self.assertIn(expected + DIGEST, calls)
        # the loop's order is an implementation detail; only "after the api-server" is not
        api_server = calls.index("set image deploy/airflow-api-server")
        for name in ("airflow-scheduler", "airflow-dag-processor", "airflow-triggerer"):
            self.assertGreater(calls.index("set image deploy/" + name), api_server)
        self.assertIn(DIGEST, values.read_text())
        self.assertIn("ghcr.io/stardelt/dbt:demo@" + OTHER_DIGEST, values.read_text())
        self.assertIn(DIGEST, roles.read_text())

    def test_airflow_moves_the_task_pod_image_too(self):
        self.airflow_fixtures()
        self.run_pin(
            "airflow",
            current="ghcr.io/stardelt/airflow:demo@sha256:" + "00" * 32,
            container="airflow",
        )
        lines = [line for line in self.calls().splitlines() if "set env" in line]
        # One call per Deployment, and `--containers=` limits each to the container that
        # launches task pods: a bare `set env` also writes the `*-log-groomer` sidecar, and a
        # later `helm upgrade` leaves that stale digest there (#2374).
        self.assertEqual(len(lines), 4, self.calls())
        for name, container in (
            ("airflow-api-server", "api-server"),
            ("airflow-scheduler", "scheduler"),
            ("airflow-dag-processor", "dag-processor"),
            ("airflow-triggerer", "triggerer"),
        ):
            matching = [
                line
                for line in lines
                if "deploy/" + name in line and "--containers=" + container in line
            ]
            self.assertEqual(len(matching), 1, self.calls())
            self.assertIn(
                "AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_TAG=demo@" + DIGEST,
                matching[0],
            )

    def test_tool_image_pin_rewrites_only_its_own_value_line(self):
        digests = {
            "delta-snapshot": "11" * 32,
            "delta-copy": "22" * 32,
            "dbt": "33" * 32,
            "agent": "44" * 32,
        }
        markers = {
            "delta-snapshot": ("PIPELINE_DELTA_SNAPSHOT_IMAGE", "demo"),
            "delta-copy": ("PIPELINE_DELTA_COPY_IMAGE", "demo"),
            "dbt": ("PIPELINE_DBT_IMAGE", "demo"),
            "agent": ("PIPELINE_AGENT_IMAGE", "dev"),
        }
        loader_digest = "ee" * 32
        for app, (marker, tag) in markers.items():
            block = (
                "images:\n"
                "  airflow:\n"
                "    digest: sha256:" + loader_digest + "\n"
                "env:\n"
                + "".join(
                    "  - name: {}\n".format(m)
                    + "    value: ghcr.io/stardelt/{}:{}@sha256:{}\n".format(
                        name, t, digests[name]
                    )
                    for name, (m, t) in markers.items()
                )
            )
            values = self.fixture("helm-values/airflow.yaml", block)
            proc = self.run_pin(app)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            text = values.read_text()
            self.assertIn(
                "ghcr.io/stardelt/{}:{}@".format(app, tag) + DIGEST, text
            )
            for other, (other_marker, other_tag) in markers.items():
                if other == app:
                    continue
                self.assertIn(
                    "ghcr.io/stardelt/{}:{}@sha256:{}".format(
                        other, other_tag, digests[other]
                    ),
                    text,
                )
            self.assertIn("digest: sha256:" + loader_digest, text)
            self.assertEqual(self.calls(), "")

    def test_dev_refresh_moves_the_cluster_without_touching_tracked_files(self):
        """`make dev-refresh` (WRITE_MANIFEST=0) must leave every committed pin alone."""
        zero = "00" * 32
        self.fixture(
            "manifests/nova-deployment.yaml",
            "    containers:\n"
            "      - name: app\n"
            "        image: ghcr.io/stardelt/nova:dev@sha256:" + zero + "\n",
        )
        values, roles = self.airflow_fixtures()
        operator = self.fixture(
            "helm-values/operator.yaml",
            "image:\n"
            "  repository: ghcr.io/stardelt/stardelt-operator\n"
            "  tag: dev@sha256:" + zero + "\n",
        )
        before = {
            "nova": (self.work / "manifests" / "nova-deployment.yaml").read_text(),
            "airflow": values.read_text(),
            "roles": roles.read_text(),
            "operator": operator.read_text(),
        }

        for app, current in (
            ("nova", "ghcr.io/stardelt/nova:dev@sha256:" + zero),
            ("airflow", "ghcr.io/stardelt/airflow:demo@sha256:" + zero),
            ("stardelt-operator", "ghcr.io/stardelt/stardelt-operator:dev@sha256:" + zero),
        ):
            with self.subTest(app=app):
                proc = self.run_pin(
                    app, current=current, env={"WRITE_MANIFEST": "0"}, container="app"
                )
                self.assertEqual(proc.returncode, 0, proc.stderr)

        self.assertEqual(
            (self.work / "manifests" / "nova-deployment.yaml").read_text(), before["nova"]
        )
        self.assertEqual(values.read_text(), before["airflow"])
        self.assertEqual(roles.read_text(), before["roles"])
        self.assertEqual(operator.read_text(), before["operator"])
        calls = self.calls()
        self.assertIn("set image deploy/nova", calls)
        self.assertIn("set image deploy/airflow-api-server", calls)
        self.assertIn("set image deploy/stardelt-operator", calls)

    def test_make_dev_refresh_includes_the_demo_loader_with_its_own_tag(self):
        env = dict(os.environ)
        env.pop("APP", None)
        env.pop("TAG", None)
        all_apps = subprocess.run(
            ["make", "-n", "dev-refresh"], cwd=REPO, env=env,
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(all_apps.returncode, 0, all_apps.stderr)
        self.assertIn("get deploy airflow-api-server", all_apps.stdout)
        self.assertIn("APP=airflow", all_apps.stdout)

        loader = subprocess.run(
            ["make", "-n", "dev-refresh", "APP=airflow"], cwd=REPO, env=env,
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(loader.returncode, 0, loader.stderr)
        self.assertIn("APP=airflow", loader.stdout)
        self.assertIn("TAG= ", loader.stdout, "airflow must resolve :demo, not the global dev tag")
        self.assertNotIn("DEPLOY=airflow", loader.stdout, "airflow's Deployment is airflow-api-server")

        pinned = subprocess.run(
            ["make", "-n", "dev-refresh", "APP=airflow", "TAG=sha-1234567"], cwd=REPO, env=env,
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(pinned.returncode, 0, pinned.stderr)
        self.assertIn("TAG=sha-1234567", pinned.stdout)

    def test_make_dev_refresh_uses_the_spark_configmap_and_operator_chart_sync(self):
        env = dict(os.environ)
        env.pop("APP", None)
        env.pop("TAG", None)
        all_apps = subprocess.run(
            ["make", "-n", "dev-refresh"], cwd=REPO, env=env,
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(all_apps.returncode, 0, all_apps.stderr)
        self.assertIn("get configmap stardelt-spark-runtimes", all_apps.stdout)
        self.assertNotIn("deploy spark-connect", all_apps.stdout,
                         "spark runs from the runtime catalogue ConfigMap, not spark-connect (#1829)")
        self.assertIn("for app in nova stardelt-operator", all_apps.stdout)
        self.assertIn("get deploy superset", all_apps.stdout)
        self.assertIn("APP=superset", all_apps.stdout)
        self.assertIn("no live object", all_apps.stdout,
                      "the claim must name which images need the weekly rollup / helm upgrade")

        spark = subprocess.run(
            ["make", "-n", "dev-refresh", "APP=spark"], cwd=REPO, env=env,
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(spark.returncode, 0, spark.stderr)
        self.assertIn("APP=spark", spark.stdout)
        self.assertIn("WRITE_MANIFEST=0", spark.stdout)
        self.assertNotIn("DEPLOY=spark-connect", spark.stdout)
        self.assertNotIn("DEPLOY=", spark.stdout)

    def test_superset_moves_the_worker_and_the_group_roles_job(self):
        zero = "00" * 32
        values = self.fixture(
            "helm-values/superset.yaml",
            "image:\n"
            "  repository: ghcr.io/stardelt/superset\n"
            '  tag: "dev@sha256:' + zero + '"\n'
            "  pullPolicy: IfNotPresent\n",
        )
        roles = self.fixture(
            "manifests/superset-group-roles.yaml",
            "apiVersion: batch/v1\n"
            "kind: CronJob\n"
            "metadata:\n"
            "  name: superset-group-roles\n"
            "spec:\n"
            "  jobTemplate:\n"
            "    spec:\n"
            "      template:\n"
            "        spec:\n"
            "          containers:\n"
            "            - name: sync\n"
            "              image: ghcr.io/stardelt/superset:dev@sha256:" + zero + "\n",
        )
        self.run_pin(
            "superset",
            current="ghcr.io/stardelt/superset:dev@sha256:" + "00" * 32,
            container="superset",
        )
        calls = self.calls()
        # One image serves three objects: the web Deployment, the Celery worker and the
        # group-roles CronJob. A pin that moves the web pod alone leaves the rest behind
        # (platform#902).
        self.assertIn(
            "set image deploy/superset-worker superset=ghcr.io/stardelt/superset:dev@"
            + DIGEST,
            calls,
        )
        self.assertIn(
            "set image cronjob/superset-group-roles sync=ghcr.io/stardelt/superset:dev@"
            + DIGEST,
            calls,
        )
        self.assertIn(DIGEST, values.read_text())
        self.assertIn(DIGEST, roles.read_text())


if __name__ == "__main__":
    unittest.main()
