"""The compute namespace's default NetworkPolicy allows only its listed egress peers and
same-namespace ingress (#1112 slice 8), including the Kubernetes API's ClusterIP and the
`default/kubernetes` Endpoints address (#4020)."""

import json
import pathlib
import shutil
import subprocess
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MANIFEST = REPO_ROOT / "manifests" / "spark-compute-network-policy.yaml"
RENDER = REPO_ROOT / "scripts" / "render-compute-network-policy.py"

PLACEHOLDER_CIDR = "__KUBERNETES_SERVICE_CLUSTER_IP__/32"
CLUSTER_IP = "10.43.0.1"
ENDPOINTS = {
    "apiVersion": "v1",
    "kind": "Endpoints",
    "metadata": {"name": "kubernetes", "namespace": "default"},
    "subsets": [
        {
            "addresses": [{"ip": "192.168.178.135"}],
            "ports": [{"name": "https", "port": 6443, "protocol": "TCP"}],
        }
    ],
}


def labels_of(peer):
    return (
        peer.get("podSelector", {}).get("matchLabels", {})
        if peer.get("podSelector")
        else {}
    )


class SparkComputeNetworkPolicyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.raw = MANIFEST.read_text()
        rendered = subprocess.run(
            [
                "python3",
                str(RENDER),
                "--cluster-ip",
                CLUSTER_IP,
                str(MANIFEST),
            ],
            input=json.dumps(ENDPOINTS),
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        cls.docs = [d for d in yaml.safe_load_all(rendered) if d]
        cls.policies = [d for d in cls.docs if d.get("kind") == "NetworkPolicy"]
        cls.policy = cls.policies[0]
        cls.spec = cls.policy["spec"]

    def test_the_manifest_has_exactly_one_network_policy(self):
        self.assertEqual(len(self.policies), 1)
        self.assertEqual(len(self.docs), 1)

    def test_the_policy_is_named_and_placed(self):
        self.assertEqual(self.policy["metadata"]["name"], "compute-default")
        self.assertEqual(self.policy["metadata"]["namespace"], "stardelt-compute")
        self.assertEqual(
            self.policy["metadata"].get("labels"),
            {"app.kubernetes.io/part-of": "stardelt"},
        )

    def test_the_policy_selects_every_pod_and_both_directions(self):
        self.assertEqual(self.spec["podSelector"], {})
        self.assertIn("Ingress", self.spec["policyTypes"])
        self.assertIn("Egress", self.spec["policyTypes"])

    def test_ingress_admits_only_the_same_namespace(self):
        ingress = self.spec["ingress"]
        self.assertEqual(len(ingress), 1)
        self.assertEqual(ingress[0]["from"], [{"podSelector": {}}])
        self.assertNotIn("ports", ingress[0])

    def test_egress_reaches_only_the_nine_listed_peers(self):
        egress = self.spec["egress"]
        self.assertEqual(len(egress), 9)

        # DNS: kube-system plus the three private ranges, ports 53 TCP and UDP.
        dns = egress[0]
        to = dns["to"]
        self.assertEqual(len(to), 4)
        self.assertEqual(
            to[0]["namespaceSelector"]["matchLabels"],
            {"kubernetes.io/metadata.name": "kube-system"},
        )
        self.assertEqual(
            sorted(peer["ipBlock"]["cidr"] for peer in to[1:]),
            ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"],
        )
        self.assertEqual(
            sorted((p["port"], p["protocol"]) for p in dns["ports"]),
            [(53, "TCP"), (53, "UDP")],
        )

        # Same namespace, any port.
        self.assertEqual(egress[1]["to"], [{"podSelector": {}}])
        self.assertNotIn("ports", egress[1])

        expected = [
            (
                8181,
                {
                    "app.kubernetes.io/name": "lakekeeper",
                },
            ),
            (
                8080,
                {
                    "app.kubernetes.io/name": "keycloak",
                },
            ),
            (
                8333,
                {
                    "app.kubernetes.io/name": "seaweedfs",
                    "app.kubernetes.io/component": "s3",
                },
            ),
            (
                9092,
                {
                    "app.kubernetes.io/name": "kafka",
                },
            ),
        ]
        for offset, (port, labels) in enumerate(expected):
            rule = egress[2 + offset]
            self.assertEqual(len(rule["to"]), 1)
            peer = rule["to"][0]
            self.assertEqual(
                peer["namespaceSelector"]["matchLabels"],
                {"kubernetes.io/metadata.name": "stardelt"},
            )
            self.assertEqual(labels_of(peer), labels)
            self.assertEqual(rule["ports"], [{"protocol": "TCP", "port": port}])

        # Rule 6: the Kubernetes API ClusterIP on 443.
        api = egress[6]
        self.assertEqual(api["to"], [{"ipBlock": {"cidr": f"{CLUSTER_IP}/32"}}])
        self.assertEqual(api["ports"], [{"protocol": "TCP", "port": 443}])

        # Rule 7: the apiserver Endpoints address on its endpoint port.
        endpoint = egress[7]
        self.assertEqual(
            endpoint["to"], [{"ipBlock": {"cidr": "192.168.178.135/32"}}]
        )
        self.assertEqual(endpoint["ports"], [{"protocol": "TCP", "port": 6443}])

        # Rule 8: the public internet, never a private range or the metadata address.
        public = egress[8]
        self.assertEqual(len(public["to"]), 1)
        block = public["to"][0]["ipBlock"]
        self.assertEqual(block["cidr"], "0.0.0.0/0")
        self.assertEqual(
            block["except"],
            ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16"],
        )
        self.assertNotIn("ports", public)

    def test_the_manifest_has_no_literal_cluster_ip(self):
        self.assertIn(PLACEHOLDER_CIDR, self.raw)
        self.assertNotIn("10.43.0.1", self.raw)

    def test_rendering_a_two_address_endpoints_adds_exactly_two_api_peers(self):
        endpoints = {
            "apiVersion": "v1",
            "kind": "Endpoints",
            "metadata": {"name": "kubernetes", "namespace": "default"},
            "subsets": [
                {
                    "addresses": [
                        {"ip": "192.168.178.135"},
                        {"ip": "192.168.178.136"},
                    ],
                    "ports": [
                        {"name": "http", "port": 8080, "protocol": "TCP"},
                        {"name": "https", "port": 6443, "protocol": "TCP"},
                    ],
                }
            ],
        }
        rendered = subprocess.run(
            ["python3", str(RENDER), "--cluster-ip", CLUSTER_IP, str(MANIFEST)],
            input=json.dumps(endpoints),
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        policy = next(
            d
            for d in yaml.safe_load_all(rendered)
            if d and d.get("kind") == "NetworkPolicy"
        )
        egress = policy["spec"]["egress"]
        self.assertEqual(len(egress), 10)
        api_peers = egress[6:9]
        cidrs = [rule["to"][0]["ipBlock"]["cidr"] for rule in api_peers]
        self.assertIn(f"{CLUSTER_IP}/32", cidrs)
        endpoint_cidrs = [c for c in cidrs if c.startswith("192.168.")]
        self.assertEqual(
            sorted(endpoint_cidrs),
            ["192.168.178.135/32", "192.168.178.136/32"],
        )
        for rule in api_peers[1:]:
            self.assertEqual(rule["ports"], [{"protocol": "TCP", "port": 6443}])
        # Rule 9 is still the public internet last.
        self.assertEqual(
            egress[9]["to"][0]["ipBlock"]["cidr"], "0.0.0.0/0"
        )

    def test_rendering_an_endpoints_with_no_address_fails(self):
        endpoints = {
            "apiVersion": "v1",
            "kind": "Endpoints",
            "metadata": {"name": "kubernetes", "namespace": "default"},
            "subsets": [{"ports": [{"name": "https", "port": 6443}]}],
        }
        result = subprocess.run(
            ["python3", str(RENDER), "--cluster-ip", CLUSTER_IP, str(MANIFEST)],
            input=json.dumps(endpoints),
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("no apiserver address", result.stderr)
        self.assertEqual(result.stdout, "")

    @unittest.skipUnless(shutil.which("make"), "make is not installed")
    def test_install_spark_applies_the_policy_after_the_namespace(self):
        shown = subprocess.run(
            ["make", "-n", "install-spark", "NAMESPACE=stardelt"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        self.assertIn("kubectl get svc kubernetes -n default", shown)
        self.assertIn("kubectl get endpoints kubernetes -n default", shown)
        self.assertIn("render-compute-network-policy.py", shown)
        namespace_at = shown.index("manifests/spark-compute-namespace.yaml")
        policy_at = shown.index("manifests/spark-compute-network-policy.yaml")
        self.assertLess(namespace_at, policy_at)


if __name__ == "__main__":
    unittest.main()
