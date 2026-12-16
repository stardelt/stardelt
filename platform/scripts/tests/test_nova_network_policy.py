"""Nova's ingress policy: the public port trusts only the proxy and named in-cluster callers.

The Delta Sharing `allowedIps` check trusts the last `X-Forwarded-For` entry, so any pod or
port-forward that reaches Nova on 8080 could spoof an allowed address unless the network
admits only the ingress controller and the in-cluster callers that speak to Nova directly
(stardelt/stardelt#3720). `nova-ingress` exists in `manifests/nova-deployment.yaml` (the
Makefile path), the umbrella chart's `templates/nova.yaml`, and the operator
(`network_policy.rs::nova_ingress`, tested in Rust). This module pins the manifest and chart
shapes and keeps the two install paths equal.

Needs Helm and the sub-charts in `chart/charts/*.tgz` (`helm dependency update chart`);
without them the module skips itself, like test_pipeline_notebook_egress.py.
"""

import pathlib
import shutil
import subprocess
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
HELM = shutil.which("helm")
MANIFEST = REPO_ROOT / "manifests" / "nova-deployment.yaml"
NAME = "nova-ingress"

EXPECTED_8080 = [
    {
        "namespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "ingress-nginx"}
        }
    },
    {"podSelector": {"matchLabels": {"component": "singleuser-server"}}},
    {
        "podSelector": {
            "matchExpressions": [
                {"key": "stardelt.io/agent-pod", "operator": "Exists"}
            ]
        }
    },
]
EXPECTED_8081 = [
    {
        "podSelector": {
            "matchLabels": {
                "app.kubernetes.io/name": "trino",
                "app.kubernetes.io/component": "coordinator",
            }
        }
    },
    {
        "namespaceSelector": {},
        "podSelector": {
            "matchLabels": {"app.kubernetes.io/name": "prometheus"}
        },
    },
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


def manifest_policy():
    documents = [
        d
        for d in yaml.safe_load_all(MANIFEST.read_text(encoding="utf-8"))
        if d
    ]
    policies = [
        d for d in documents if d.get("kind") == "NetworkPolicy" and d["metadata"]["name"] == NAME
    ]
    assert len(policies) == 1, f"expected one {NAME} NetworkPolicy, found {len(policies)}"
    return policies[0]


def render(*settings):
    cmd = [HELM, "template", "stardelt", "chart", "-n", "stardelt", *settings]
    out = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    if out.returncode != 0:
        raise AssertionError(out.stderr[-2000:])
    docs = [d for d in yaml.safe_load_all(out.stdout) if d]
    policies = [
        d for d in docs if d.get("kind") == "NetworkPolicy" and d["metadata"]["name"] == NAME
    ]
    assert len(policies) == 1, f"expected one {NAME} NetworkPolicy, found {len(policies)}"
    return policies[0]


class ShapeTest(unittest.TestCase):
    def test_manifest_policy_selects_nova_and_is_ingress_only(self):
        policy = manifest_policy()
        self.assertEqual(policy["metadata"]["namespace"], "stardelt")
        self.assertEqual(
            policy["spec"]["podSelector"],
            {"matchLabels": {"app.kubernetes.io/name": "nova"}},
        )
        self.assertEqual(policy["spec"]["policyTypes"], ["Ingress"])
        self.assertNotIn("egress", policy["spec"])

    def test_the_two_rules_admit_exactly_the_named_peers_and_ports(self):
        ingress = manifest_policy()["spec"]["ingress"]
        self.assertEqual(len(ingress), 2, ingress)
        self.assertEqual(ingress[0]["from"], EXPECTED_8080)
        self.assertEqual(ingress[0]["ports"], [{"protocol": "TCP", "port": 8080}])
        self.assertEqual(ingress[1]["from"], EXPECTED_8081)
        self.assertEqual(ingress[1]["ports"], [{"protocol": "TCP", "port": 8081}])

    def test_8081_has_no_other_peer(self):
        ingress = manifest_policy()["spec"]["ingress"]
        peers = [
            peer for rule in ingress if 8081 in [p["port"] for p in rule.get("ports", [])]
            for peer in rule.get("from", [])
        ]
        self.assertEqual(peers, EXPECTED_8081)


@unittest.skipIf(HELM is None, "helm is not installed")
@unittest.skipIf(HELM is not None and missing_subcharts(), "sub-charts not fetched")
class ChartTest(unittest.TestCase):
    def test_default_chart_is_the_manifest(self):
        rendered = render()
        manifest = manifest_policy()
        self.assertEqual(rendered["spec"], manifest["spec"], "chart and manifest drifted")
        self.assertEqual(
            rendered["metadata"]["namespace"], manifest["metadata"]["namespace"]
        )
        self.assertEqual(rendered["metadata"]["labels"], manifest["metadata"]["labels"])

    def test_controller_namespace_value_reaches_the_policy(self):
        rendered = render("--set", "ingress.controllerNamespace=proxy-system")
        self.assertEqual(
            rendered["spec"]["ingress"][0]["from"][0],
            {
                "namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": "proxy-system"}
                }
            },
        )

    def test_traefik_class_defaults_to_the_traefik_namespace(self):
        rendered = render("--set", "ingress.className=traefik")
        self.assertEqual(
            rendered["spec"]["ingress"][0]["from"][0],
            {
                "namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": "traefik"}
                }
            },
        )


if __name__ == "__main__":
    unittest.main()
