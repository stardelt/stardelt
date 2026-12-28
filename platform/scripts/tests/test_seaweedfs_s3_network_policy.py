"""The S3 gateway's ingress gate (stardelt/stardelt#4148, #3098 slice 5).

SeaweedFS's internal ports are closed by ``seaweedfs-internal`` (platform#1100),
but the S3 gateway (``seaweedfs-s3:8333``) and its Prometheus exporter (9327)
still accepted connections from every pod in the cluster. ``seaweedfs-s3-ingress``
selects ``{ app.kubernetes.io/name: seaweedfs, app.kubernetes.io/component: s3 }``
and admits:

- 9327: Prometheus from any namespace;
- 8333: the named platform callers (Lakekeeper, Trino, Nova, Airflow, pipeline
  tasks, backup Jobs, bucket-init pods, CloudNative-PG, SeaweedFS itself), the
  compute namespace's Spark/Connect/Stream pods, the public demo's Spark sandbox
  and the CNPG restore proof.

Port 9101 stays closed and JupyterHub's single-user pods, Superset, Keycloak,
OpenFGA, OpenBao and AgentPods are not peers. The policy exists in
``manifests/seaweedfs-s3-network-policy.yaml`` (the Makefile path), the umbrella
chart's ``templates/seaweedfs-s3-network-policy.yaml`` (gated on the SeaweedFS
dependency) and the operator (``network_policy.rs::seaweedfs_s3_ingress``). This
module pins the manifest and chart shapes and keeps the two install paths equal.

Needs Helm and the sub-charts in ``chart/charts/*.tgz``; without them the chart
tests skip themselves, like test_cnpg_network_policy.py.
"""

import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
HELM = shutil.which("helm")
MANIFEST = REPO_ROOT / "manifests" / "seaweedfs-s3-network-policy.yaml"
MAKEFILE = REPO_ROOT / "Makefile"
VERIFY_RELEASE = REPO_ROOT / "scripts" / "verify-release.sh"
VERIFY_BACKUPS = REPO_ROOT / "scripts" / "verify-backups.sh"
OBJECT_STORE_BACKUP = REPO_ROOT / "manifests" / "object-store-backup.yaml"
OFFSITE_BACKUP = REPO_ROOT / "manifests" / "offsite-backup.yaml"
BUCKET_SCRIPTS = (
    REPO_ROOT / "scripts" / "create-notebooks-bucket.sh",
    REPO_ROOT / "scripts" / "create-plain-bucket.sh",
    REPO_ROOT / "scripts" / "verify-s3-sts.sh",
)
S3_GATEWAY = {
    "app.kubernetes.io/name": "seaweedfs",
    "app.kubernetes.io/component": "s3",
}
PIPELINE_NAMES = [
    "pipeline-notebook",
    "pipeline-spark-pipeline",
    "pipeline-python",
    "pipeline-dbt",
    "pipeline-delta-snapshot",
    "pipeline-delta-copy",
    "lakehouse-backup",
    "offsite-backup",
    "superset-pg-dump",
    "airflow-pg-dump",
    "s3-bucket-init",
]
SAME_NAMESPACE_PEERS = [
    {
        "podSelector": {
            "matchLabels": {
                "app.kubernetes.io/name": "lakekeeper",
                "app.kubernetes.io/component": "catalog",
            }
        }
    },
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "trino"}}},
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "nova"}}},
    {"podSelector": {"matchLabels": {"tier": "airflow"}}},
    {
        "podSelector": {
            "matchExpressions": [
                {"key": "app.kubernetes.io/name", "operator": "In", "values": PIPELINE_NAMES}
            ]
        }
    },
    {
        "podSelector": {
            "matchLabels": {"app.kubernetes.io/managed-by": "cloudnative-pg"}
        }
    },
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "seaweedfs"}}},
]
CROSS_NAMESPACE_PEERS = [
    {
        "namespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "stardelt-compute"}
        },
        "podSelector": {
            "matchExpressions": [{"key": "spark-role", "operator": "Exists"}]
        },
    },
    {
        "namespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "stardelt-compute"}
        },
        "podSelector": {"matchLabels": {"stardelt.io/component": "stream"}},
    },
    {
        "namespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "stardelt-compute"}
        },
        "podSelector": {
            "matchExpressions": [
                {"key": "sparkoperator.k8s.io/connect-name", "operator": "Exists"}
            ]
        },
    },
    {
        "namespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "stardelt-demo-spark"}
        },
        "podSelector": {"matchLabels": {"app.kubernetes.io/name": "spark-demo"}},
    },
    {
        "namespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "stardelt-restore"}
        },
        "podSelector": {
            "matchLabels": {"app.kubernetes.io/managed-by": "cloudnative-pg"}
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
        d for d in yaml.safe_load_all(MANIFEST.read_text(encoding="utf-8")) if d
    ]
    policies = [d for d in documents if d.get("kind") == "NetworkPolicy"]
    assert len(policies) == 1, "expected one NetworkPolicy in the manifest"
    return policies[0]


def render_policies(*settings, release="stardelt", namespace="stardelt"):
    cmd = [
        HELM,
        "template",
        release,
        "chart",
        "-n",
        namespace,
        "--show-only",
        "templates/seaweedfs-s3-network-policy.yaml",
        *settings,
    ]
    out = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    if out.returncode != 0:
        raise AssertionError(out.stderr[-2000:])
    return {
        d["metadata"]["name"]: d
        for d in yaml.safe_load_all(out.stdout)
        if d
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
            elif line.strip() in ("",) or line.startswith("#"):
                continue
            else:
                break
    assert out, f"Makefile has no recipe for {target}"
    return "\n".join(out)


def rule_for_port(policy, port):
    rules = [
        rule
        for rule in policy["spec"]["ingress"]
        if any(p["port"] == port for p in rule["ports"])
    ]
    assert len(rules) == 1, f"port {port} in {len(rules)} rules"
    assert rules[0]["ports"] == [{"protocol": "TCP", "port": port}]
    return rules[0]


class ShapeTest(unittest.TestCase):
    def test_policy_selects_the_s3_gateway(self):
        policy = manifest_policy()
        self.assertEqual(policy["metadata"]["name"], "seaweedfs-s3-ingress")
        self.assertEqual(policy["metadata"]["namespace"], "stardelt")
        self.assertEqual(
            policy["metadata"]["labels"],
            {"app.kubernetes.io/part-of": "stardelt"},
        )
        self.assertEqual(policy["spec"]["podSelector"], {"matchLabels": S3_GATEWAY})
        self.assertEqual(policy["spec"]["policyTypes"], ["Ingress"])
        self.assertNotIn("egress", policy["spec"])
        self.assertEqual(len(policy["spec"]["ingress"]), 2)

    def test_prometheus_reaches_9327_from_any_namespace(self):
        rule = rule_for_port(manifest_policy(), 9327)
        self.assertEqual(
            rule["from"],
            [
                {
                    "namespaceSelector": {},
                    "podSelector": {
                        "matchLabels": {"app.kubernetes.io/name": "prometheus"}
                    },
                }
            ],
        )

    def test_8333_admits_exactly_the_s3_callers(self):
        rule = rule_for_port(manifest_policy(), 8333)
        self.assertEqual(
            rule["from"],
            SAME_NAMESPACE_PEERS + CROSS_NAMESPACE_PEERS,
        )
        self.assertNotIn("ipBlock", MANIFEST.read_text(encoding="utf-8"))

    def test_9101_stays_closed_and_excluded_components_are_not_peers(self):
        ports = [
            entry["port"]
            for rule in manifest_policy()["spec"]["ingress"]
            for entry in rule.get("ports", [])
        ]
        self.assertEqual(ports, [9327, 8333], "9101 must stay closed")
        peers = [
            peer
            for rule in manifest_policy()["spec"]["ingress"]
            for peer in rule.get("from", [])
        ]
        for peer in peers:
            selector = peer.get("podSelector") or {}
            values = set((selector.get("matchLabels") or {}).values())
            for expression in selector.get("matchExpressions") or []:
                values.add(expression["key"])
                values.update(expression.get("values") or [])
            for excluded in (
                "singleuser-server",
                "superset",
                "keycloak",
                "openfga",
                "openbao",
                "stardelt.io/agent-pod",
            ):
                self.assertNotIn(excluded, values, peer)

    def test_backup_manifests_carry_the_names_the_policy_admits(self):
        for path, name in (
            (OBJECT_STORE_BACKUP, "lakehouse-backup"),
            (OFFSITE_BACKUP, "offsite-backup"),
        ):
            docs = [
                d for d in yaml.safe_load_all(path.read_text(encoding="utf-8")) if d
            ]
            job = next(d for d in docs if d["metadata"]["name"] == name)
            labels = job["spec"]["jobTemplate"]["spec"]["template"]["metadata"][
                "labels"
            ]
            self.assertEqual(labels["app.kubernetes.io/name"], name, path.name)
            self.assertEqual(labels["app.kubernetes.io/part-of"], "stardelt", path.name)

    def test_bucket_scripts_carry_the_bucket_init_name(self):
        for path in BUCKET_SCRIPTS:
            text = path.read_text(encoding="utf-8")
            self.assertIn("app.kubernetes.io/name: s3-bucket-init", text, path.name)
            self.assertIn("app.kubernetes.io/part-of: stardelt", text, path.name)

    def test_verify_backups_listing_pod_carries_the_bucket_init_name(self):
        text = VERIFY_BACKUPS.read_text(encoding="utf-8")
        self.assertIn('"app.kubernetes.io/name": "s3-bucket-init"', text)
        self.assertIn('"app.kubernetes.io/part-of": "stardelt"', text)


@unittest.skipIf(HELM is None, "helm is not installed")
@unittest.skipIf(HELM is not None and missing_subcharts(), "sub-charts not fetched")
class ChartTest(unittest.TestCase):
    def test_chart_renders_the_manifest_policy(self):
        rendered = render_policies()
        self.assertIn("seaweedfs-s3-ingress", rendered)
        policy = rendered["seaweedfs-s3-ingress"]
        manifest = manifest_policy()
        self.assertEqual(policy["spec"], manifest["spec"])
        self.assertEqual(
            policy["metadata"]["labels"], manifest["metadata"]["labels"]
        )
        self.assertEqual(policy["metadata"]["namespace"], "stardelt")

    def test_chart_uses_the_release_namespace_for_the_compute_peer(self):
        rendered = render_policies(namespace="other")
        policy = rendered["seaweedfs-s3-ingress"]
        self.assertEqual(policy["metadata"]["namespace"], "other")
        rule = rule_for_port(policy, 8333)
        namespaces = [
            peer["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"]
            for peer in rule["from"]
            if "namespaceSelector" in peer
            and "kubernetes.io/metadata.name" in peer["namespaceSelector"].get(
                "matchLabels", {}
            )
        ]
        self.assertIn("other-compute", namespaces)
        self.assertNotIn("stardelt-compute", namespaces)

    def test_policy_is_gated_on_seaweedfs_enabled(self):
        self.assertNotIn(
            "seaweedfs-s3-ingress",
            render_policies("--set", "seaweedfs.enabled=false"),
        )
        self.assertIn("seaweedfs-s3-ingress", render_policies())


class WiringTest(unittest.TestCase):
    def test_makefile_applies_the_manifest_in_step_storage_and_install_core(self):
        apply = "kubectl apply -f manifests/seaweedfs-s3-network-policy.yaml"
        for target in ("step-storage", "install-core"):
            body = recipe(target)
            self.assertIn(apply, body, target)
            self.assertLess(
                body.index(apply),
                body.index("helm upgrade --install seaweedfs"),
                f"{target}: the policy must be applied before SeaweedFS starts",
            )
        storage = recipe("step-storage")
        self.assertLess(
            storage.index(apply),
            storage.index("notebooks-bucket"),
            "the policy must exist before the bucket init pods run",
        )

    def test_makefile_uninstall_deletes_the_manifest(self):
        uninstall = " ".join(recipe("uninstall").split())
        self.assertIn(
            "kubectl delete -f manifests/seaweedfs-s3-network-policy.yaml --ignore-not-found",
            uninstall,
        )

    def test_makefile_registers_verify_seaweedfs_ports(self):
        self.assertIn(
            "bash scripts/verify-seaweedfs-ports.sh",
            recipe("verify-seaweedfs-ports"),
        )

    def test_verify_release_runs_verify_seaweedfs_ports(self):
        text = VERIFY_RELEASE.read_text(encoding="utf-8")
        self.assertIn(
            "[verify-seaweedfs-ports]='bash scripts/verify-seaweedfs-ports.sh'",
            text,
        )
        defaults = re.search(r'^default_targets="([^"]*)"', text, re.M | re.S)
        self.assertIsNotNone(defaults)
        self.assertIn("verify-seaweedfs-ports", defaults.group(1).split())


class VerifyPortsTest(unittest.TestCase):
    def run_verify_ports(self, shim):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = pathlib.Path(tmp) / "bin"
            bin_dir.mkdir()
            fake = bin_dir / "kubectl"
            fake.write_text("#!/bin/sh\n" + shim, encoding="utf-8")
            fake.chmod(0o755)
            env = os.environ.copy()
            env["PATH"] = f"{bin_dir}:{env['PATH']}"
            env["NS"] = "stardelt"
            return subprocess.run(
                ["bash", str(REPO_ROOT / "scripts" / "verify-seaweedfs-ports.sh")],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
            )

    def test_a_missing_policy_exits_3_unverified(self):
        result = self.run_verify_ports(
            'case "$*" in *get\\ networkpolicy\\ seaweedfs-s3-ingress*) exit 1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn(
            "UNVERIFIED (NetworkPolicy seaweedfs-s3-ingress is not installed",
            result.stdout,
        )

    def test_an_unlabelled_pod_that_reaches_8333_fails_and_nova_passes(self):
        result = self.run_verify_ports('case "$*" in *" exec "*) exit 0;; esac\nexit 0\n')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "✗ S3 gateway (unlabelled pod): seaweedfs-s3:8333 answered from a pod the policy does not admit",
            result.stdout,
        )
        self.assertIn(
            "✓ Nova-labelled pod -> S3 gateway: seaweedfs-s3:8333 answers",
            result.stdout,
        )
        self.assertIn("FAIL (4 problem(s))", result.stdout)

    def test_a_nova_pod_cut_off_from_8333_fails_the_check(self):
        result = self.run_verify_ports('case "$*" in *" exec "*) exit 1;; esac\nexit 0\n')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "✗ Nova-labelled pod -> S3 gateway: seaweedfs-s3:8333 does not answer",
            result.stdout,
        )
        self.assertIn(
            "✓ S3 gateway (unlabelled pod): seaweedfs-s3:8333 is closed",
            result.stdout,
        )
        self.assertIn("FAIL (6 problem(s))", result.stdout)


if __name__ == "__main__":
    unittest.main()
