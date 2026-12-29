"""The control plane's ingress policies (stardelt/stardelt#4207, #3098 slice 6).

The cluster-scoped and control-plane pods — CNPG, External Secrets, Spark Operator,
Strimzi, Reloader, the stardelt operator and barman-cloud — answer on ports any pod in
the namespace could reach. Each policy selects its pods by label and gates every
serving port:

- webhook ports (CNPG 9443, External Secrets 10250, Spark Operator 9443) are port-only
  rules: the kube-apiserver calls from a node address no peer selector can name across
  CNIs;
- Prometheus (any namespace) scrapes the metrics ports (and External Secrets' ready
  port);
- barman-cloud's gRPC server (9090) admits the CNPG instance pods and operator only.

The policies exist in ``manifests/control-plane-network-policy.yaml`` (the Makefile
path), the umbrella chart's ``templates/control-plane-network-policy.yaml`` (only the
components the chart itself installs: CNPG and barman-cloud) and the operator
(``network_policy.rs``, tested in Rust). This module pins the manifest and chart
shapes and keeps the install paths wired.

Needs Helm and the sub-charts in ``chart/charts/*.tgz``; without them the chart tests
skip themselves, like test_cnpg_network_policy.py.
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
MANIFEST = REPO_ROOT / "manifests" / "control-plane-network-policy.yaml"
MAKEFILE = REPO_ROOT / "Makefile"
VERIFY_RELEASE = REPO_ROOT / "scripts" / "verify-release.sh"
VERIFY_SCRIPT = REPO_ROOT / "scripts" / "verify-control-plane-ports.sh"

PROMETHEUS = {
    "namespaceSelector": {},
    "podSelector": {"matchLabels": {"app.kubernetes.io/name": "prometheus"}},
}

POLICIES = {
    "cnpg-operator-ingress": {
        "selector": {"app.kubernetes.io/name": "cloudnative-pg"},
        "port_only": 9443,
        "prometheus": [8080],
    },
    "external-secrets-ingress": {
        "selector": {"app.kubernetes.io/instance": "external-secrets"},
        "port_only": 10250,
        "prometheus": [8080, 8081],
    },
    "spark-operator-ingress": {
        "selector": {"app.kubernetes.io/instance": "spark-operator"},
        "port_only": 9443,
        "prometheus": [8080],
    },
    "strimzi-operator-ingress": {
        "selector": {
            "name": "strimzi-cluster-operator",
            "strimzi.io/kind": "cluster-operator",
        },
        "port_only": None,
        "prometheus": [8080],
    },
    "stardelt-operator-ingress": {
        "selector": {"app": "stardelt-operator"},
        "port_only": None,
        "prometheus": [8082],
    },
    "reloader-ingress": {
        "selector": {"app.kubernetes.io/name": "reloader"},
        "port_only": None,
        "prometheus": [9090],
    },
    "barman-cloud-ingress": {
        "selector": {"app.kubernetes.io/name": "plugin-barman-cloud"},
        "port_only": None,
        "prometheus": [],
    },
}


def missing_subcharts():
    with open(REPO_ROOT / "chart" / "Chart.yaml", encoding="utf-8") as handle:
        deps = yaml.safe_load(handle).get("dependencies") or []
    present = [p.name for p in (REPO_ROOT / "chart" / "charts").glob("*.tgz")]
    return [
        d["name"]
        for d in deps
        if not any(p.startswith(d["name"] + "-") for p in present)
    ]


def policies_in(path):
    documents = [d for d in yaml.safe_load_all(path.read_text(encoding="utf-8")) if d]
    return {
        d["metadata"]["name"]: d
        for d in documents
        if d.get("kind") == "NetworkPolicy"
    }


def manifest_policies():
    return policies_in(MANIFEST)


def render_policies(*settings, release="stardelt"):
    cmd = [
        HELM,
        "template",
        release,
        "chart",
        "-n",
        "stardelt",
        "--show-only",
        "templates/control-plane-network-policy.yaml",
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
    assert len(rules) == 1, f"{policy['metadata']['name']}: port {port} in {len(rules)} rules"
    return rules[0]


class ShapeTest(unittest.TestCase):
    def test_seven_policies_have_the_common_envelope(self):
        policies = manifest_policies()
        self.assertEqual(set(policies), set(POLICIES))
        for name, policy in policies.items():
            self.assertEqual(policy["metadata"]["namespace"], "stardelt", name)
            self.assertEqual(
                policy["metadata"]["labels"],
                {"app.kubernetes.io/part-of": "stardelt"},
                name,
            )
            self.assertEqual(policy["spec"]["policyTypes"], ["Ingress"], name)
            self.assertNotIn("egress", policy["spec"], name)

    def test_each_policy_selects_its_pods(self):
        for name, expected in POLICIES.items():
            policy = manifest_policies()[name]
            self.assertEqual(
                policy["spec"]["podSelector"],
                {"matchLabels": expected["selector"]},
                name,
            )

    def test_webhooks_are_port_only_rules(self):
        for name, expected in POLICIES.items():
            policy = manifest_policies()[name]
            port = expected["port_only"]
            if port is None:
                continue
            rule = rule_for_port(policy, port)
            self.assertNotIn("from", rule, name)
            self.assertEqual(rule["ports"], [{"protocol": "TCP", "port": port}], name)

    def test_prometheus_scrapes_the_metrics_ports_from_any_namespace(self):
        for name, expected in POLICIES.items():
            if not expected["prometheus"]:
                continue
            policy = manifest_policies()[name]
            rules = [
                rule
                for rule in policy["spec"]["ingress"]
                if rule.get("from") == [PROMETHEUS]
            ]
            self.assertEqual(len(rules), 1, name)
            ports = [p["port"] for p in rules[0]["ports"]]
            self.assertEqual(ports, expected["prometheus"], name)
            for p in rules[0]["ports"]:
                self.assertEqual(p["protocol"], "TCP", name)

    def test_no_rule_has_an_ipblock_peer(self):
        for name, policy in manifest_policies().items():
            for rule in policy["spec"]["ingress"]:
                for peer in rule.get("from") or []:
                    self.assertNotIn("ipBlock", peer, name)

    def test_barman_cloud_admits_the_cnpg_instance_pods_and_operator(self):
        rule = rule_for_port(manifest_policies()["barman-cloud-ingress"], 9090)
        self.assertEqual(
            rule["from"],
            [
                {
                    "podSelector": {
                        "matchLabels": {"app.kubernetes.io/managed-by": "cloudnative-pg"}
                    }
                },
                {
                    "podSelector": {
                        "matchLabels": {"app.kubernetes.io/name": "cloudnative-pg"}
                    }
                },
            ],
        )
        for peer in rule["from"]:
            self.assertNotIn("namespaceSelector", peer)

    def test_reloader_has_no_webhook_rule(self):
        policy = manifest_policies()["reloader-ingress"]
        self.assertEqual(len(policy["spec"]["ingress"]), 1)
        self.assertEqual(
            rule_for_port(policy, 9090)["from"],
            [PROMETHEUS],
        )

    def test_each_policy_has_exactly_the_expected_rules(self):
        for name, expected in POLICIES.items():
            if name == "barman-cloud-ingress":
                count = 1
            else:
                count = int(expected["port_only"] is not None) + int(
                    bool(expected["prometheus"])
                )
            rules = manifest_policies()[name]["spec"]["ingress"]
            self.assertEqual(len(rules), count, name)
            for rule in rules:
                if rule.get("from") == [PROMETHEUS]:
                    continue
                if (
                    expected["port_only"] is not None
                    and "from" not in rule
                    and rule.get("ports")
                    == [{"protocol": "TCP", "port": expected["port_only"]}]
                ):
                    continue
                if name == "barman-cloud-ingress":
                    continue
                self.fail(f"{name}: unexpected ingress rule {rule!r}")


@unittest.skipIf(HELM is None, "helm is not installed")
@unittest.skipIf(HELM is not None and missing_subcharts(), "sub-charts not fetched")
class ChartTest(unittest.TestCase):
    def assert_matches_manifest(self, rendered, names):
        manifest = manifest_policies()
        for name in names:
            self.assertIn(name, rendered)
            self.assertEqual(
                rendered[name]["spec"], manifest[name]["spec"], f"{name}: drifted"
            )
            self.assertEqual(rendered[name]["metadata"]["namespace"], "stardelt")
            self.assertEqual(
                rendered[name]["metadata"]["labels"],
                manifest[name]["metadata"]["labels"],
            )

    def test_default_chart_renders_cnpg_and_barman_cloud(self):
        rendered = render_policies()
        self.assertEqual(set(rendered), {"cnpg-operator-ingress", "barman-cloud-ingress"})
        self.assert_matches_manifest(
            rendered, ["cnpg-operator-ingress", "barman-cloud-ingress"]
        )

    def test_each_policy_is_gated_on_its_component(self):
        rendered = render_policies("--set", "cloudnative-pg.enabled=false")
        self.assertNotIn("cnpg-operator-ingress", rendered)
        self.assertIn("barman-cloud-ingress", rendered)

        rendered = render_policies("--set", "postgres.backup.enabled=false")
        self.assertIn("cnpg-operator-ingress", rendered)
        self.assertNotIn("barman-cloud-ingress", rendered)

        rendered = render_policies(
            "--set",
            "cloudnative-pg.enabled=false",
            "--set",
            "postgres.backup.enabled=false",
        )
        self.assertEqual(rendered, {})


class WiringTest(unittest.TestCase):
    APPLY = "kubectl apply -f manifests/control-plane-network-policy.yaml"

    def test_makefile_applies_the_manifest_in_the_component_targets(self):
        for target in (
            "step-reloader",
            "step-cnpg",
            "step-barman-cloud-plugin",
            "external-secrets",
            "install-spark-operator",
            "install-kafka",
            "install-operator",
            "install-core",
        ):
            self.assertIn(self.APPLY, recipe(target), target)

    def test_makefile_installs_through_the_component_targets_without_a_duplicate_apply(self):
        body = recipe("install")
        for step in ("step-reloader", "step-cnpg", "step-barman-cloud-plugin"):
            self.assertIn(step, body)
        self.assertNotIn(self.APPLY, body)

    def test_makefile_applies_after_the_namespace_exists(self):
        core = recipe("install-core")
        self.assertLess(
            core.index("helm upgrade --install reloader"), core.index(self.APPLY)
        )
        operator = recipe("install-operator")
        self.assertLess(
            operator.index("manifests/namespace.yaml"), operator.index(self.APPLY)
        )

    def test_makefile_uninstall_deletes_the_manifest(self):
        uninstall = " ".join(recipe("uninstall").split())
        self.assertIn(
            "kubectl delete -f manifests/control-plane-network-policy.yaml --ignore-not-found",
            uninstall,
        )

    def test_makefile_registers_verify_control_plane_ports(self):
        self.assertIn(
            "bash scripts/verify-control-plane-ports.sh",
            recipe("verify-control-plane-ports"),
        )

    def test_verify_release_runs_verify_control_plane_ports(self):
        text = VERIFY_RELEASE.read_text(encoding="utf-8")
        self.assertIn(
            "[verify-control-plane-ports]='bash scripts/verify-control-plane-ports.sh'",
            text,
        )
        defaults = re.search(r'^default_targets="([^"]*)"', text, re.M | re.S)
        self.assertIsNotNone(defaults)
        self.assertIn("verify-control-plane-ports", defaults.group(1).split())

    def test_verify_script_is_executable(self):
        self.assertTrue(os.access(VERIFY_SCRIPT, os.X_OK))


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
                ["bash", str(VERIFY_SCRIPT)],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
            )

    def test_no_installed_service_exits_3_unverified(self):
        result = self.run_verify_ports(
            'case "$*" in *" get service "*) exit 1;; *" get pods "*) exit 1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn("UNVERIFIED (no control-plane Service", result.stdout)

    def test_a_missing_networkpolicy_exits_3_unverified_naming_it(self):
        result = self.run_verify_ports(
            'case "$*" in *" get networkpolicy "*cnpg-operator-ingress*) exit 1;; '\
            '*" get pods "*) echo 10.0.0.1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn("UNVERIFIED (NetworkPolicy missing: cnpg-operator-ingress", result.stdout)

    def test_a_missing_strimzi_policy_exits_3_unverified_naming_it(self):
        result = self.run_verify_ports(
            'case "$*" in *" get networkpolicy "*strimzi-operator-ingress*) exit 1;; '\
            '*" get pods "*) echo 10.0.0.1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn(
            "UNVERIFIED (NetworkPolicy missing: strimzi-operator-ingress", result.stdout
        )

    def test_missing_kubectl_exits_3_unverified(self):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = pathlib.Path(tmp) / "bin"
            bin_dir.mkdir()
            (bin_dir / "dirname").symlink_to(shutil.which("dirname"))
            env = os.environ.copy()
            env["PATH"] = str(bin_dir)
            env["NS"] = "stardelt"
            result = subprocess.run(
                [shutil.which("bash"), str(VERIFY_SCRIPT)],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
            )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn("UNVERIFIED (kubectl not found)", result.stdout)

    def test_a_strimzi_only_cluster_exits_3_unverified(self):
        result = self.run_verify_ports(
            'case "$*" in\n'
            '  *" get service "*) exit 1;;\n'
            '  *" get networkpolicy "*) exit 0;;\n'
            '  *" get pods -l name=strimzi-cluster-operator"*)\n'
            '    echo pod/strimzi-cluster-operator-0;;\n'
            '  *" get pods "*) exit 0;;\n'
            'esac\n'
            'exit 0\n'
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn("UNVERIFIED (no control-plane port check ran)", result.stdout)

    def test_a_missing_service_is_skipped(self):
        result = self.run_verify_ports(
            'case "$*" in\n'
            '  *" get service reloader-reloader") exit 1;;\n'
            '  *" get pods "*) echo 10.0.0.1;;\n'
            '  *" exec control-plane-port-probe "*)\n'
            '    case "$*" in *" 443"*|*" 9443"*) exit 0;; *) exit 1;; esac;;\n'
            'esac\n'
            'exit 0\n'
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PASS (11 of 11)", result.stdout)
        self.assertNotIn("reloader-reloader", result.stdout)

    def test_a_clean_cluster_passes(self):
        result = self.run_verify_ports(
            'case "$*" in\n'
            '  *" get pods "*) echo 10.0.0.1;;\n'
            '  *" exec control-plane-port-probe "*)\n'
            '    case "$*" in *" 443"*|*" 9443"*) exit 0;; *) exit 1;; esac;;\n'
            'esac\n'
            'exit 0\n'
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PASS (13 of 13)", result.stdout)

    def test_an_unlabelled_pod_that_reaches_the_ports_fails_the_check(self):
        result = self.run_verify_ports(
            'case "$*" in *" get pods "*) echo 10.0.0.1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("unlabelled pod -> cnpg-cloudnative-pg:8080: 10.0.0.1:8080 answered", result.stdout)
        self.assertIn("unlabelled pod -> stardelt-operator-metrics:8082: stardelt-operator-metrics:8082 answered", result.stdout)
        self.assertIn("unlabelled pod -> reloader-reloader:9090: reloader-reloader:9090 answered", result.stdout)
        self.assertIn("unlabelled pod -> spark-operator-metrics:8080: spark-operator-metrics:8080 answered", result.stdout)
        self.assertIn("unlabelled pod -> barman-cloud:9090: barman-cloud:9090 answered", result.stdout)
        self.assertIn("FAIL (5 problem(s))", result.stdout)

    def test_an_admitted_caller_that_is_blocked_fails_the_check(self):
        result = self.run_verify_ports(
            'case "$*" in *" exec "*) exit 1;; *" get pods "*) echo 10.0.0.1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "Prometheus-labelled pod -> cnpg-cloudnative-pg:8080: 10.0.0.1:8080 does not answer",
            result.stdout,
        )
        self.assertIn(
            "app.kubernetes.io/managed-by=cloudnative-pg pod -> barman-cloud:9090: barman-cloud:9090 does not answer",
            result.stdout,
        )
        self.assertIn(
            "unlabelled pod -> cnpg-webhook-service:443: cnpg-webhook-service:443 does not answer",
            result.stdout,
        )
        self.assertIn("FAIL (8 problem(s))", result.stdout)


if __name__ == "__main__":
    unittest.main()
