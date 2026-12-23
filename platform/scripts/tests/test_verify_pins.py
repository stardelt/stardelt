"""scripts/verify-pins.sh reads the three helper CronJobs, not only the Deployments (platform#1567).

Standard library only, like the other tests here: `python3 -m unittest discover -s scripts/tests -v`
runs them in CI. `kubectl` is a shell shim first on PATH that answers `get cronjob <name>` from the
environment and records every call, so no cluster is touched.

Why: platform#1563 pinned two helper images by digest in three manifests, and at 12:00Z the live
CronJobs still ran the bare tags while `make verify-pins` answered PASS. Nothing read those
manifests, so a pin that was never applied stayed invisible to every check.
"""

import base64
import json
import os
import re
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "verify-pins.sh"

# The real values file: the hub image (4.4.5@…) comes before the spawn image (dev@…), which
# is exactly the order that made the unanchored `hub` regex read the wrong digest (#1605).
JUPYTER_VALUES = (REPO / "helm-values" / "jupyterhub.yaml").read_text()
SPAWN_DIGEST = re.search(r'tag:\s*"dev@(sha256:[0-9a-f]{64})"', JUPYTER_VALUES).group(1)
HUB_DIGEST = re.search(r'tag:\s*"4\.4\.5@(sha256:[0-9a-f]{64})"', JUPYTER_VALUES).group(1)

# The CNPG operator, the barman-cloud plugin and Reloader: three Deployments pinned in #1615 and
# read by no row until #1616. The digests come from the values files, as the notebook ones do, so
# a pin change does not need a test edit and a stale literal cannot pass.
CNPG_VALUES = (REPO / "helm-values" / "cnpg.yaml").read_text()
BARMAN_VALUES = (REPO / "helm-values" / "barman-cloud.yaml").read_text()
RELOADER_VALUES = (REPO / "helm-values" / "reloader.yaml").read_text()
CNPG_DIGEST = re.search(r'tag:\s*"1\.30\.1@(sha256:[0-9a-f]{64})"', CNPG_VALUES).group(1)
BARMAN_DIGEST = re.search(r'tag:\s*"v0\.16\.0@(sha256:[0-9a-f]{64})"', BARMAN_VALUES).group(1)
RELOADER_DIGEST = re.search(r'tag:\s*"v1\.4\.24@(sha256:[0-9a-f]{64})"', RELOADER_VALUES).group(1)
CNPG_ROWS = "cnpg-operator,barman-cloud,reloader"

AWS_CLI = "amazon/aws-cli:2.17.0"
AWS_CLI_PINNED = (
    "amazon/aws-cli:2.17.0"
    "@sha256:643507c10ada7964ca6157b3d799f030b90577643da9955d319a77399ed80d73"
)
PYTHON_PINNED = (
    "python:3.13.16-slim-bookworm"
    "@sha256:73aa5faee130c60da030e105ec971ccf57473fbd22ce73bd6fc9ba99a40b838d"
)
ALPINE_PINNED = (
    "alpine/k8s:1.37.1"
    "@sha256:712dc5385d1c1a3f83b747fa9e40f64d433a97f72ff42f9755ff7dd1f62846e4"
)
KEYCLOAK_PINNED = (
    "quay.io/keycloak/keycloak:26.8.2"
    "@sha256:c68e286cacd87b942ac1939a0a1481461109d6acd3a57dc496969a319a76bbf0"
)
KEYCLOAK = "quay.io/keycloak/keycloak:26.8.2"

ROWS = (
    "access-sync,demo-reset,lakehouse-backup,openbao-group-policies,"
    "spark-confmap-janitor,keycloak"
)
CORE_ROWS = "lakekeeper,trino,seaweedfs-s3,openfga,airflow-statsd"

LAKEKEEPER_PINNED = (
    "quay.io/lakekeeper/catalog:v0.15.1"
    "@sha256:22dcb6044c106a962c242b70051bd226bd50c9134c763121d8713c37fe9a70ec"
)
TRINO_PINNED = (
    "trinodb/trino:484"
    "@sha256:2704eb53935af5e582d63d6033e9bf99d20c325e9b0e30b1016ef59a4773979f"
)
SEAWEEDFS_PINNED = (
    "chrislusf/seaweedfs:4.55"
    "@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9"
)
OPENFGA_PINNED = (
    "openfga/openfga:v1.22.1"
    "@sha256:b852071314f1fda1194d341a6ebac0a4f619b3cd87a6626d2ccc7048af4ec671"
)
STATSD_PINNED = (
    "quay.io/prometheus/statsd-exporter:v0.30.0"
    "@sha256:378cb79c4ac7d6941e5ed71b1f3cd6f4707cf42c72c104ffe81fa4d9026ef659"
)
STATSD = "quay.io/prometheus/statsd-exporter:v0.30.0"

OPENBAO_PINNED = "quay.io/openbao/openbao:2.7.3" "@sha256:ba4b133eb9586630024e71a617e66f37f29cc3534cdd46a6233e098ceded8dc9"
SUPERSET_REDIS_PINNED = "docker.io/bitnamilegacy/redis:7.0.10-debian-11-r4" "@sha256:224a79826b42869bdc72a70933efd840c5a5f10a70caafca68e57be6901e36fb"
PAUSE_PINNED = "registry.k8s.io/pause:3.10.1" "@sha256:278fb9dbcca9518083ad1e11276933a2e96f23de604a3a08cc3c80002767d24c"
HUB_PINNED = "quay.io/jupyterhub/k8s-hub:4.4.5" "@sha256:6ce210488f5598e2dd5130d82e84d9f74b72538b66895861240bd84926ec50bd"
PROXY_PINNED = "quay.io/jupyterhub/configurable-http-proxy:5.4.0" "@sha256:7977d796d372642aa9eb962ff36590b3019f8f24493fcf9f1d07d2c81e8e6080"
SCHEDULER_PINNED = "registry.k8s.io/kube-scheduler:v1.30.14" "@sha256:74a5cf9cfa9fcc2246f68c650f1f5c7add20da2145f13800fd97ba1d69fc06c8"
CHART_ROWS = (
    "superset-redis-master,openbao,user-placeholder,"
    "continuous-image-puller,hub-image,proxy,user-scheduler"
)

STRIMZI_OPERATOR_PINNED = (
    "quay.io/strimzi/operator:1.3.1"
    "@sha256:55f43849559a0d151be473c588c89e9d72649ecadf088c8b9d92d37654a5e5eb"
)
STRIMZI_OPERATOR_BARE = "quay.io/strimzi/operator:1.3.1"
KAFKA_BROKER_PINNED = (
    "quay.io/strimzi/kafka:1.3.1-kafka-4.3.2"
    "@sha256:9cea505e434a53cea40941d2c6e9aa5896792fe9c9380feb1d7adea3867a3a0b"
)
KAFKA_BROKER_BARE = "quay.io/strimzi/kafka:1.3.1-kafka-4.3.2"
KAFKA_ROWS = "kafka-broker,kafka-entity-operator"

SHIM = """#!/usr/bin/env bash
set -euo pipefail
# Fake kubectl: every call is appended to FAKE_LOG and answered from FAKE_IMAGES_<name>.
echo "$*" >>"$FAKE_LOG"
args=()
while [ "$#" -gt 0 ]; do
  case "$1" in
    -n | --namespace) shift 2 ;;
    *) args+=("$1"); shift ;;
  esac
done
if [ "${args[0]-}" = get ] && { [ "${args[1]-}" = clusters.postgresql.cnpg.io ] || [ "${args[1]-}" = cluster ]; }; then
  name="$(printf '%s' "${args[2]-}" | tr '-' '_' | tr '[:lower:]' '[:upper:]')"
  var="FAKE_CLUSTER_${name}"
  value="${!var-}"
  if [ -z "$value" ]; then
    exit 1
  fi
  printf '%s\\n' "$value"
  exit 0
fi
if [ "${args[0]-}" = get ] && [ "${args[1]-}" = cronjob ]; then
  name="$(printf '%s' "${args[2]-}" | tr '-' '_' | tr '[:lower:]' '[:upper:]')"
  var="FAKE_IMAGES_${name}"
  value="${!var-}"
  if [ -z "$value" ]; then
    exit 1
  fi
  printf '%s\\n' "$value"
  exit 0
fi
if [ "${args[0]-}" = get ] && [ "${args[1]-}" = deploy ] && [ "${args[2]-}" = -o ] && [ "${args[3]-}" = json ]; then
  if [ -n "${FAKE_DEPLOY_JSON-}" ]; then printf '%s\\n' "$FAKE_DEPLOY_JSON"; else printf '%s\\n' '{"items":[]}'; fi
  exit 0
fi
if [ "${args[0]-}" = get ] && [ "${args[1]-}" = deploy ]; then
  name="$(printf '%s' "${args[2]-}" | tr '-' '_' | tr '[:lower:]' '[:upper:]')"
  var="FAKE_DEPLOY_${name}"
  value="${!var-}"
  if [ -z "$value" ]; then
    exit 1
  fi
  printf '%s\\n' "$value"
  exit 0
fi
if [ "${args[0]-}" = get ] && [ "${args[1]-}" = secret ]; then
  printf '%s' "${FAKE_SECRET_HUB-}"
  exit 0
fi
if [ "${args[0]-}" = get ] && [ "${args[1]-}" = sts ]; then
  name="$(printf '%s' "${args[2]-}" | tr '-' '_' | tr '[:lower:]' '[:upper:]')"
  var="FAKE_STS_${name}"
  value="${!var-}"
  if [ -z "$value" ]; then
    exit 1
  fi
  printf '%s\\n' "$value"
  exit 0
fi
if [ "${args[0]-}" = get ] && [ "${args[1]-}" = ds ]; then
  name="$(printf '%s' "${args[2]-}" | tr '-' '_' | tr '[:lower:]' '[:upper:]')"
  var="FAKE_DS_${name}"
  value="${!var-}"
  if [ -z "$value" ]; then
    exit 1
  fi
  printf '%s\\n' "$value"
  exit 0
fi
if [ "${args[0]-}" = get ] && [ "${args[1]-}" = pod ]; then
  name="$(printf '%s' "${args[2]-}" | tr '-' '_' | tr '[:lower:]' '[:upper:]')"
  var="FAKE_POD_${name}"
  value="${!var-}"
  if [ -z "$value" ]; then
    exit 1
  fi
  printf '%s\\n' "$value"
  exit 0
fi
exit 0
"""


class VerifyPins(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shim = self.dir / "kubectl"
        shim.write_text(SHIM)
        shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
        self.log = self.dir / "kubectl.log"
        self.log.write_text("")

    def run_script(
        self,
        images,
        deploys=None,
        rows: str = ROWS,
        secret_hub: str | None = None,
        statefulsets=None,
        daemonsets=None,
        pods=None,
        deploys_json: str | None = None,
        clusters: list[str] | None = None,
    ):
        """images maps CronJob name -> list of image strings the cluster reports.

        deploys maps Deployment name -> the single image string the cluster reports.
        secret_hub is the plain values.yaml the Secret `hub` carries; the shim base64-encodes it.
        statefulsets and daemonsets map StatefulSet/DaemonSet name -> that single image string.
        pods maps Pod name -> that single image string (the Kafka broker is a StrimziPodSet pod).
        """
        env = dict(
            os.environ,
            PATH=f"{self.dir}:{os.environ['PATH']}",
            NAMESPACE="stardelt",
            ROWS=rows,
            FAKE_LOG=str(self.log),
        )
        for name, values in images.items():
            env["FAKE_IMAGES_" + name.upper().replace("-", "_")] = "\n".join(values)
        for name, value in (deploys or {}).items():
            env["FAKE_DEPLOY_" + name.upper().replace("-", "_")] = value
        if secret_hub is not None:
            env["FAKE_SECRET_HUB"] = base64.b64encode(secret_hub.encode()).decode()
        for name, value in (statefulsets or {}).items():
            env["FAKE_STS_" + name.upper().replace("-", "_")] = value
        for name, value in (daemonsets or {}).items():
            env["FAKE_DS_" + name.upper().replace("-", "_")] = value
        for name, value in (pods or {}).items():
            env["FAKE_POD_" + name.upper().replace("-", "_")] = value
        if deploys_json is not None:
            env["FAKE_DEPLOY_JSON"] = deploys_json
        for name in clusters or []:
            env["FAKE_CLUSTER_" + name.upper().replace("-", "_")] = "cluster"
        return subprocess.run(
            ["bash", str(SCRIPT)], cwd=REPO, env=env, capture_output=True, text=True, timeout=60
        )

    def calls(self):
        return [line for line in self.log.read_text().splitlines() if line]

    def assert_read_only(self):
        self.assertTrue(self.calls(), "the shim recorded nothing")
        for call in self.calls():
            verb = call.split()
            for mutating in ("apply", "set", "patch", "delete", "create", "edit", "scale"):
                self.assertNotIn(mutating, verb, call)

    def test_pinned_images_pass(self):
        done = self.run_script(
            {
                "access-sync": [PYTHON_PINNED, PYTHON_PINNED],
                "demo-reset": [PYTHON_PINNED],
                "lakehouse-backup": [AWS_CLI_PINNED],
                "openbao-group-policies": [ALPINE_PINNED],
                "spark-confmap-janitor": [ALPINE_PINNED],
            },
            deploys={"keycloak": KEYCLOAK_PINNED},
        )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("PASS", done.stdout)
        self.assertIn(
            "✓ access-sync        2 image(s) match manifests/access-sync.yaml", done.stdout
        )
        self.assertIn(
            "✓ demo-reset         1 image(s) match manifests/demo-reset.yaml", done.stdout
        )
        self.assertIn(
            "✓ lakehouse-backup   1 image(s) match manifests/object-store-backup.yaml",
            done.stdout,
        )
        self.assertIn("1 image(s) match manifests/openbao-group-policies.yaml", done.stdout)
        self.assertIn("1 image(s) match manifests/spark-confmap-janitor.yaml", done.stdout)
        self.assertIn("matches manifests/keycloak.yaml", done.stdout)
        self.assertNotIn("✗", done.stdout)
        # #1112 slice 7 / make install-spark applies the janitor in <namespace>-compute.
        self.assertTrue(
            any(
                call.startswith("-n stardelt-compute get cronjob spark-confmap-janitor ")
                for call in self.calls()
            ),
            self.calls(),
        )
        self.assert_read_only()

    def _airflow_worker_json(self, tag: str, groomer: str = "") -> str:
        """One airflow Deployment; the main container carries `tag`, the groomer `groomer`."""
        pinned = re.search(
            r'value:\s*"demo@(sha256:[0-9a-f]{64})"',
            (REPO / "helm-values" / "airflow.yaml").read_text(),
        ).group(1)
        stale = "sha256:e22ab4e381a17d9b01504b324d5fbd91482f90ef2894bb11a6d5528fdf3faeaf"
        values = {"pinned": f"demo@{pinned}", "stale": f"demo@{stale}"}
        value = values[groomer or tag]
        return json.dumps(
            {
                "items": [
                    {
                        "metadata": {"name": "airflow-scheduler"},
                        "spec": {
                            "template": {
                                "spec": {
                                    "containers": [
                                        {
                                            "name": "scheduler",
                                            "env": [
                                                {
                                                    "name": "AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_TAG",
                                                    "value": values[tag],
                                                }
                                            ],
                                        },
                                        {
                                            "name": "scheduler-log-groomer",
                                            "env": [
                                                {
                                                    "name": "AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_TAG",
                                                    "value": value,
                                                }
                                            ],
                                        },
                                    ]
                                }
                            }
                        },
                    }
                ]
            }
        )

    def test_the_airflow_worker_tag_passes_when_every_container_carries_it(self):
        done = self.run_script(
            {
                "access-sync": [PYTHON_PINNED, PYTHON_PINNED],
                "demo-reset": [PYTHON_PINNED],
                "lakehouse-backup": [AWS_CLI_PINNED],
                "openbao-group-policies": [ALPINE_PINNED],
                "spark-confmap-janitor": [ALPINE_PINNED],
            },
            deploys={"keycloak": KEYCLOAK_PINNED},
            deploys_json=self._airflow_worker_json("pinned"),
        )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("✓ airflow-worker-tag every container carries sha256:", done.stdout)

    def test_the_airflow_worker_tag_ignores_the_log_groomer(self):
        # The groomer launches no task pod. An older bare `kubectl set env` wrote the tag into
        # every container; Helm kept that stale digest and failed the gate for nothing (#2374).
        done = self.run_script(
            {
                "access-sync": [PYTHON_PINNED, PYTHON_PINNED],
                "demo-reset": [PYTHON_PINNED],
                "lakehouse-backup": [AWS_CLI_PINNED],
                "openbao-group-policies": [ALPINE_PINNED],
                "spark-confmap-janitor": [ALPINE_PINNED],
            },
            deploys={"keycloak": KEYCLOAK_PINNED},
            deploys_json=self._airflow_worker_json("pinned", groomer="stale"),
        )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("✓ airflow-worker-tag", done.stdout)
        self.assertNotIn("✗", done.stdout)

    def test_the_airflow_worker_tag_catches_a_stale_main_container(self):
        done = self.run_script(
            {
                "access-sync": [PYTHON_PINNED, PYTHON_PINNED],
                "demo-reset": [PYTHON_PINNED],
                "lakehouse-backup": [AWS_CLI_PINNED],
                "openbao-group-policies": [ALPINE_PINNED],
                "spark-confmap-janitor": [ALPINE_PINNED],
            },
            deploys={"keycloak": KEYCLOAK_PINNED},
            deploys_json=self._airflow_worker_json("stale", groomer="pinned"),
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn(
            "✗ airflow-worker-tag other worker tag: airflow-scheduler/scheduler "
            "e22ab4e381a17d9b01504b324d5fbd91482f90ef2894bb11a6d5528fdf3faeaf",
            done.stdout,
        )

    def test_a_manifest_pin_that_was_never_applied_fails(self):
        done = self.run_script(
            {
                "access-sync": [PYTHON_PINNED, PYTHON_PINNED],
                "demo-reset": [PYTHON_PINNED],
                # The pre-#1563 bare tag: the manifest was pinned, the CronJob was not applied.
                "lakehouse-backup": [AWS_CLI],
                "openbao-group-policies": [ALPINE_PINNED],
                "spark-confmap-janitor": [ALPINE_PINNED],
            },
            deploys={"keycloak": KEYCLOAK_PINNED},
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("FAIL", done.stdout + done.stderr)
        self.assertIn(AWS_CLI, done.stdout)
        self.assertIn("kubectl apply -f manifests/object-store-backup.yaml", done.stdout)
        self.assert_read_only()

    def test_keycloak_left_on_the_bare_tag_fails(self):
        """A keycloak Deployment that was never applied: quay.io is not ghcr.io/stardelt, so the
        image kind cannot read it and pin-image.sh has no keycloak app to send a reader to."""
        done = self.run_script(
            {
                "access-sync": [PYTHON_PINNED, PYTHON_PINNED],
                "demo-reset": [PYTHON_PINNED],
                "lakehouse-backup": [AWS_CLI_PINNED],
                "openbao-group-policies": [ALPINE_PINNED],
                "spark-confmap-janitor": [ALPINE_PINNED],
            },
            deploys={"keycloak": KEYCLOAK},
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("FAIL", done.stdout + done.stderr)
        self.assertIn("kubectl apply -f manifests/keycloak.yaml", done.stdout)
        self.assert_read_only()

    def test_notebook_row_reads_the_spawn_image_not_the_hub_image(self):
        """#1605/#1608 pinned the chart's own hub image above the singleuser tag; the unanchored
        `hub` regex then read the hub digest and the row could never pass."""
        done = self.run_script(
            {}, rows="notebook", secret_hub=f"singleuser:\n  image:\n    tag: dev@{SPAWN_DIGEST}\n"
        )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("✓ notebook", done.stdout)
        self.assertIn(SPAWN_DIGEST[:19], done.stdout)
        self.assertNotIn(HUB_DIGEST[:19], done.stdout)

    def test_a_spawn_image_that_is_not_the_pin_fails(self):
        other = "sha256:" + "0" * 64
        done = self.run_script(
            {}, rows="notebook", secret_hub=f"singleuser:\n  image:\n    tag: dev@{other}\n"
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("FAIL", done.stdout + done.stderr)
        self.assertIn("make install-notebooks", done.stdout)

    def _core_deploys(self):
        return {
            "lakekeeper": LAKEKEEPER_PINNED,
            "trino_coordinator": TRINO_PINNED,
            "seaweedfs_s3": SEAWEEDFS_PINNED,
            "openfga": OPENFGA_PINNED,
            "airflow_statsd": STATSD_PINNED,
        }

    def test_core_service_rows_read_their_own_tag(self):
        """The five core services are pinned by digest in helm-values (platform#1587, #1594); a
        tag: row names the tag it means, because lakekeeper's file also carries the OPA sidecar."""
        done = self.run_script({}, deploys=self._core_deploys(), rows=CORE_ROWS)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("verify-pins: PASS", done.stdout)
        self.assertIn("matches helm-values/lakekeeper.yaml", done.stdout)
        self.assertIn("matches helm-values/trino.yaml", done.stdout)
        self.assertIn("matches helm-values/seaweedfs.yaml", done.stdout)
        self.assertIn("matches helm-values/openfga.yaml", done.stdout)
        self.assertIn("matches helm-values/airflow.yaml", done.stdout)
        self.assertNotIn("✗", done.stdout)
        self.assert_read_only()

    def test_statsd_left_on_the_bare_tag_names_its_rollout(self):
        """If the #1594 airflow rollout is skipped, its Deployment runs the bare tag, and the
        failing row must name `make step-airflow`, not a pin-image.sh app that does not exist."""
        deploys = self._core_deploys()
        deploys["airflow_statsd"] = STATSD
        done = self.run_script({}, deploys=deploys, rows=CORE_ROWS, clusters=["airflow-pg"])
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("FAIL", done.stdout + done.stderr)
        self.assertIn("make step-airflow", done.stdout)
        self.assert_read_only()

    def test_pre_cutover_airflow_rows_point_at_the_runbook(self):
        """Before #3275 the group-roles manifest and the Airflow pin are post-cutover: the
        hints must point at the runbook, never at step-airflow or pin-image.sh."""
        old = "ghcr.io/stardelt/airflow:demo@sha256:" + "0" * 64
        done = self.run_script(
            {"airflow-group-roles": [old]},
            deploys={"airflow-api-server": old, "airflow-dag-processor": old},
            rows="airflow,notebook-task,group-roles",
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        combined = done.stdout + done.stderr
        self.assertIn("pre-cutover (#3275)", combined)
        self.assertEqual(
            done.stdout.count("pre-cutover: see platform/docs/metadata-db.md"), 3, done.stdout
        )
        self.assertIn("✗ airflow ", done.stdout)
        self.assertIn("✗ notebook-task ", done.stdout)
        self.assertIn("✗ group-roles ", done.stdout)
        self.assertNotIn("make step-airflow", combined)
        self.assertNotIn("pin-image.sh airflow", combined)
        self.assert_read_only()

    def test_post_cutover_airflow_hints_are_unchanged(self):
        old = "ghcr.io/stardelt/airflow:demo@sha256:" + "0" * 64
        done = self.run_script(
            {"airflow-group-roles": [old]},
            deploys={"airflow-api-server": old, "airflow-dag-processor": old},
            rows="airflow,notebook-task,group-roles",
            clusters=["airflow-pg"],
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("make step-airflow", done.stdout)
        self.assertIn("./scripts/pin-image.sh airflow", done.stdout)
        self.assertNotIn("pre-cutover: see platform/docs/metadata-db.md", done.stdout)

    def test_chart_images_pass(self):
        """#1604 and #1605 pinned the chart-default images by digest: three StatefulSets, the
        continuous-image-puller DaemonSet and the three JupyterHub Deployments. Nothing read
        them, so a rollback to a floating tag stayed green (the #1594 class, one step on)."""
        done = self.run_script(
            {},
            deploys={"hub": HUB_PINNED, "proxy": PROXY_PINNED, "user-scheduler": SCHEDULER_PINNED},
            statefulsets={
                "openbao": OPENBAO_PINNED,
                "superset-redis-master": SUPERSET_REDIS_PINNED,
                "user-placeholder": PAUSE_PINNED,
            },
            daemonsets={"continuous-image-puller": PAUSE_PINNED},
            rows=CHART_ROWS,
        )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("verify-pins: PASS", done.stdout)
        self.assertIn("matches helm-values/superset.yaml", done.stdout)
        self.assertIn("matches helm-values/openbao.yaml", done.stdout)
        self.assertIn("matches helm-values/jupyterhub.yaml", done.stdout)
        # One ✓ per row: three files, seven rows, plus the ungated airflow-worker-tag row.
        self.assertEqual(done.stdout.count("✓"), 8, done.stdout)
        self.assertNotIn("✗", done.stdout)
        self.assert_read_only()

    def test_openbao_left_on_the_bare_tag_fails(self):
        """The OpenBao StatefulSet before the #1604 rollout runs the bare tag; its row must fail
        and name `make openbao`, not a pin-image.sh app that does not exist."""
        done = self.run_script(
            {},
            deploys={"hub": HUB_PINNED, "proxy": PROXY_PINNED, "user-scheduler": SCHEDULER_PINNED},
            statefulsets={
                "openbao": "quay.io/openbao/openbao:2.7.3",
                "superset-redis-master": SUPERSET_REDIS_PINNED,
                "user-placeholder": PAUSE_PINNED,
            },
            daemonsets={"continuous-image-puller": PAUSE_PINNED},
            rows=CHART_ROWS,
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("FAIL", done.stdout + done.stderr)
        self.assertIn("make openbao", done.stdout)

    def test_cnpg_family_rows_read_their_deployments(self):
        done = self.run_script(
            {},
            deploys={
                "cnpg-cloudnative-pg": "ghcr.io/cloudnative-pg/cloudnative-pg:1.30.1@" + CNPG_DIGEST,
                "barman-cloud-plugin-barman-cloud": "ghcr.io/cloudnative-pg/plugin-barman-cloud:v0.16.0@" + BARMAN_DIGEST,
                "reloader-reloader": "ghcr.io/stakater/reloader:v1.4.24@" + RELOADER_DIGEST,
            },
            rows=CNPG_ROWS,
        )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("PASS", done.stdout)
        self.assertIn("✓ cnpg-operator", done.stdout)
        self.assertIn("✓ barman-cloud", done.stdout)
        self.assertIn("✓ reloader", done.stdout)
        self.assertNotIn("✗", done.stdout)
        self.assert_read_only()

    def test_reloader_left_on_the_bare_tag_fails_and_names_the_rollout(self):
        done = self.run_script(
            {},
            deploys={
                "cnpg-cloudnative-pg": "ghcr.io/cloudnative-pg/cloudnative-pg:1.30.1@" + CNPG_DIGEST,
                "barman-cloud-plugin-barman-cloud": "ghcr.io/cloudnative-pg/plugin-barman-cloud:v0.16.0@" + BARMAN_DIGEST,
                "reloader-reloader": "ghcr.io/stakater/reloader:v1.4.24",
            },
            rows=CNPG_ROWS,
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("✗ reloader", done.stdout)
        self.assertIn("make step-reloader", done.stdout)

    def test_the_kafka_bus_rows_read_the_broker_pod_and_both_entity_containers(self):
        done = self.run_script(
            {},
            pods={"kafka-kafka-0": KAFKA_BROKER_PINNED},
            deploys={
                "kafka_entity_operator": STRIMZI_OPERATOR_PINNED
                + "\n"
                + STRIMZI_OPERATOR_PINNED
            },
            rows=KAFKA_ROWS,
        )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("verify-pins: PASS", done.stdout)
        self.assertEqual(done.stdout.count("matches manifests/kafka.yaml"), 2)
        self.assertNotIn("✗", done.stdout)
        self.assert_read_only()

    def test_a_broker_pod_left_on_the_bare_tag_fails(self):
        done = self.run_script(
            {},
            pods={"kafka-kafka-0": KAFKA_BROKER_BARE},
            deploys={
                "kafka_entity_operator": STRIMZI_OPERATOR_PINNED
                + "\n"
                + STRIMZI_OPERATOR_PINNED
            },
            rows=KAFKA_ROWS,
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("kubectl apply -f manifests/kafka.yaml", done.stdout)

    def test_one_entity_operator_container_on_the_bare_tag_fails(self):
        done = self.run_script(
            {},
            pods={"kafka-kafka-0": KAFKA_BROKER_PINNED},
            deploys={
                "kafka_entity_operator": STRIMZI_OPERATOR_PINNED
                + "\n"
                + STRIMZI_OPERATOR_BARE
            },
            rows=KAFKA_ROWS,
        )
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn(STRIMZI_OPERATOR_BARE, done.stdout)


if __name__ == "__main__":
    unittest.main()
