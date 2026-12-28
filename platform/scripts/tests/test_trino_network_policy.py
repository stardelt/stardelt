"""Trino's coordinator and worker ingress policies (stardelt/stardelt#4129, #3098 slice 1).

The coordinator listens on 8080 (HTTP) and 8443 (HTTPS); workers listen on 8080 and
should accept only the coordinator and peer workers. ``trino-coordinator-ingress`` and
``trino-worker-ingress`` exist in ``manifests/trino-network-policy.yaml`` (the Makefile
path), the umbrella chart's ``templates/trino-network-policy.yaml``, and the operator
(``network_policy.rs::trino_coordinator_ingress`` / ``trino_worker_ingress``, tested in
Rust). This module pins the manifest and chart shapes and keeps the two install paths
equal.

Needs Helm and the sub-charts in ``chart/charts/*.tgz`` (``helm dependency update chart``);
without them the module skips itself, like test_nova_network_policy.py.
"""

import pathlib
import re
import shutil
import subprocess
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
HELM = shutil.which("helm")
MANIFEST = REPO_ROOT / "manifests" / "trino-network-policy.yaml"
MAKEFILE = REPO_ROOT / "Makefile"
VERIFY_TLS = REPO_ROOT / "scripts" / "verify-trino-tls.sh"
COORDINATOR = "trino-coordinator-ingress"
WORKER = "trino-worker-ingress"

EXPECTED_8080 = [
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "trino"}}},
    {
        "namespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "ingress-nginx"}
        }
    },
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "nova"}}},
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "superset"}}},
]
EXPECTED_8443 = [
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "nova"}}},
    {"podSelector": {"matchLabels": {"component": "singleuser-server"}}},
    {
        "podSelector": {
            "matchLabels": {"release": "airflow", "component": "worker"}
        }
    },
    {
        "podSelector": {
            "matchExpressions": [
                {
                    "key": "app.kubernetes.io/name",
                    "operator": "In",
                    "values": [
                        "pipeline-notebook",
                        "pipeline-spark-pipeline",
                        "pipeline-python",
                        "pipeline-dbt",
                    ],
                }
            ]
        }
    },
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "demo-reset"}}},
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "superset"}}},
]
EXPECTED_WORKER_8080 = [
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "trino"}}},
]


def missing_subcharts():
    with open(REPO_ROOT / "chart" / "Chart.yaml", encoding="utf-8") as handle:
        deps = yaml.safe_load(handle).get("dependencies") or []
    present = [p.name for p in (REPO_ROOT / "chart" / "charts").glob("*.tgz")]
    return [
        d["name"]
        for d in deps
        if not any(p.startswith(d["name"] + "-") for p in present)
    ]


def manifest_policies():
    documents = [
        d for d in yaml.safe_load_all(MANIFEST.read_text(encoding="utf-8")) if d
    ]
    return {
        d["metadata"]["name"]: d
        for d in documents
        if d.get("kind") == "NetworkPolicy"
    }


def manifest_policy(name):
    policies = manifest_policies()
    assert name in policies, f"expected a {name} NetworkPolicy in the manifest"
    return policies[name]


def render_policies(*settings):
    cmd = [HELM, "template", "stardelt", "chart", "-n", "stardelt", *settings]
    out = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    if out.returncode != 0:
        raise AssertionError(out.stderr[-2000:])
    docs = [d for d in yaml.safe_load_all(out.stdout) if d]
    return {
        d["metadata"]["name"]: d
        for d in docs
        if d.get("kind") == "NetworkPolicy"
        and d["metadata"]["name"] in (COORDINATOR, WORKER)
    }


def recipe(target):
    lines = MAKEFILE.read_text(encoding="utf-8").splitlines()
    out, inside = [], False
    for line in lines:
        if re.match(rf"^{re.escape(target)}:", line):
            inside = True
            continue
        if inside:
            if line.startswith("\t"):
                out.append(line)
            else:
                break
    assert out, f"Makefile has no recipe for {target}"
    return "\n".join(out)


class ShapeTest(unittest.TestCase):
    def test_the_two_policies_select_coordinator_and_worker_and_are_ingress_only(self):
        policies = manifest_policies()
        self.assertEqual(set(policies), {COORDINATOR, WORKER})
        coordinator = policies[COORDINATOR]
        self.assertEqual(coordinator["metadata"]["namespace"], "stardelt")
        self.assertEqual(
            coordinator["metadata"]["labels"],
            {"app.kubernetes.io/part-of": "stardelt"},
        )
        self.assertEqual(
            coordinator["spec"]["podSelector"],
            {
                "matchLabels": {
                    "app.kubernetes.io/name": "trino",
                    "app.kubernetes.io/component": "coordinator",
                }
            },
        )
        self.assertEqual(coordinator["spec"]["policyTypes"], ["Ingress"])
        self.assertNotIn("egress", coordinator["spec"])

        worker = policies[WORKER]
        self.assertEqual(worker["metadata"]["namespace"], "stardelt")
        self.assertEqual(
            worker["metadata"]["labels"],
            {"app.kubernetes.io/part-of": "stardelt"},
        )
        self.assertEqual(
            worker["spec"]["podSelector"],
            {
                "matchLabels": {
                    "app.kubernetes.io/name": "trino",
                    "app.kubernetes.io/component": "worker",
                }
            },
        )
        self.assertEqual(worker["spec"]["policyTypes"], ["Ingress"])
        self.assertNotIn("egress", worker["spec"])

    def test_coordinator_rules_admit_exactly_the_named_peers_and_ports(self):
        ingress = manifest_policy(COORDINATOR)["spec"]["ingress"]
        self.assertEqual(len(ingress), 2, ingress)
        self.assertEqual(ingress[0]["from"], EXPECTED_8080)
        self.assertEqual(ingress[0]["ports"], [{"protocol": "TCP", "port": 8080}])
        self.assertEqual(ingress[1]["from"], EXPECTED_8443)
        self.assertEqual(ingress[1]["ports"], [{"protocol": "TCP", "port": 8443}])

    def test_8443_has_no_other_peer_than_the_named_clients(self):
        ingress = manifest_policy(COORDINATOR)["spec"]["ingress"]
        peers = [
            peer
            for rule in ingress
            if 8443 in [p["port"] for p in rule.get("ports", [])]
            for peer in rule.get("from", [])
        ]
        self.assertEqual(peers, EXPECTED_8443)

    def test_worker_admits_only_trino_pods_on_8080(self):
        ingress = manifest_policy(WORKER)["spec"]["ingress"]
        self.assertEqual(len(ingress), 1, ingress)
        self.assertEqual(ingress[0]["from"], EXPECTED_WORKER_8080)
        self.assertEqual(ingress[0]["ports"], [{"protocol": "TCP", "port": 8080}])


@unittest.skipIf(HELM is None, "helm is not installed")
@unittest.skipIf(HELM is not None and missing_subcharts(), "sub-charts not fetched")
class ChartTest(unittest.TestCase):
    def test_default_chart_is_the_manifest(self):
        rendered = render_policies()
        self.assertEqual(set(rendered), {COORDINATOR, WORKER})
        for name in (COORDINATOR, WORKER):
            manifest = manifest_policy(name)
            self.assertEqual(
                rendered[name]["spec"], manifest["spec"], f"{name}: chart and manifest drifted"
            )
            self.assertEqual(
                rendered[name]["metadata"]["namespace"],
                manifest["metadata"]["namespace"],
            )
            self.assertEqual(
                rendered[name]["metadata"]["labels"], manifest["metadata"]["labels"]
            )

    def test_controller_namespace_value_reaches_the_coordinator_policy(self):
        rendered = render_policies("--set", "ingress.controllerNamespace=proxy-system")
        self.assertEqual(
            rendered[COORDINATOR]["spec"]["ingress"][0]["from"][1],
            {
                "namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": "proxy-system"}
                }
            },
        )

    def test_traefik_class_defaults_to_the_traefik_namespace(self):
        rendered = render_policies("--set", "ingress.className=traefik")
        self.assertEqual(
            rendered[COORDINATOR]["spec"]["ingress"][0]["from"][1],
            {
                "namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": "traefik"}
                }
            },
        )

    def test_chart_omits_the_policies_when_trino_is_disabled(self):
        rendered = render_policies("--set", "trino.enabled=false")
        self.assertEqual(rendered, {})


class WiringTest(unittest.TestCase):
    def test_makefile_applies_the_manifest_before_the_trino_release(self):
        trino = recipe("trino")
        apply = "kubectl apply -f manifests/trino-network-policy.yaml"
        self.assertIn(apply, trino)
        self.assertLess(
            trino.index(apply),
            trino.index("helm upgrade --install trino"),
            "the policy must be applied before the Helm upgrade",
        )

    def test_makefile_uninstall_deletes_the_manifest(self):
        uninstall = " ".join(recipe("uninstall").split())
        self.assertIn(
            "kubectl delete -f manifests/trino-network-policy.yaml --ignore-not-found",
            uninstall,
        )

    def test_makefile_registers_verify_trino_ports(self):
        self.assertIn("bash scripts/verify-trino-ports.sh", recipe("verify-trino-ports"))

    def test_trino_tls_probes_carry_the_admitted_nova_label(self):
        text = VERIFY_TLS.read_text(encoding="utf-8")
        self.assertIn(
            '"metadata": {"labels": {"app.kubernetes.io/name": "nova"}}',
            text,
            "every Trino TLS probe must carry app.kubernetes.io/name=nova",
        )


if __name__ == "__main__":
    unittest.main()
