"""The namespace-wide default-deny ingress policy (stardelt/stardelt#4208, #3098 slice 7).

Every other NetworkPolicy in ``manifests/`` selects its own pods and admits named
callers and ports. This policy selects every pod in the namespace and admits no
ingress at all, so a pod without an allow rule accepts no in-cluster traffic. The
component policies stay additive.

The policy exists in ``manifests/default-deny-ingress-network-policy.yaml`` (the
Makefile path), the umbrella chart's ``templates/default-deny-ingress-network-policy.yaml``
(gated on ``platform.defaultDenyIngress``) and the operator
(``network_policy.rs::default_deny_ingress``, tested in Rust). This module pins the
manifest and chart shapes, keeps the install paths wired and tests the verify script
against a fake ``kubectl``.

Needs Helm and the sub-charts in ``chart/charts/*.tgz``; without them the chart tests
skip themselves, like test_control_plane_network_policy.py.
"""

import json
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
MANIFEST = REPO_ROOT / "manifests" / "default-deny-ingress-network-policy.yaml"
TEMPLATE = "templates/default-deny-ingress-network-policy.yaml"
VALUES = REPO_ROOT / "chart" / "values.yaml"
MAKEFILE = REPO_ROOT / "Makefile"
VERIFY_RELEASE = REPO_ROOT / "scripts" / "verify-release.sh"
VERIFY_SCRIPT = REPO_ROOT / "scripts" / "verify-default-deny-ingress.sh"

POLICY_NAMES_WITH_INGRESS_CONTROLLER = (
    "nova-ingress",
    "trino-coordinator-ingress",
    "superset-ingress",
    "airflow-api-server-ingress",
)

DENIED_TARGETS = (
    "nova:8080",
    "nova:8081",
    "hub:8081",
    "trino:8080",
    "trino:8443",
    "trino-worker:8080",
    "superset:8088",
    "keycloak:9000",
    "lakekeeper:8181",
    "lakekeeper:9000",
    "lakekeeper-opa:8282",
    "openfga:8080",
    "openfga:8081",
    "openbao:8200",
    "seaweedfs-s3:8333",
    "airflow-api-server:8080",
    "airflow-triggerer:8794",
    "stardelt-operator-metrics:8082",
    "reloader-reloader:9090",
    "spark-operator-metrics:8080",
    "barman-cloud:9090",
)

PORT_ONLY_TARGETS = (
    "keycloak:8080",
    "proxy-public:80",
    "kafka-kafka-bootstrap:9092",
    "cnpg-webhook-service:443",
    "external-secrets-webhook:443",
    "spark-operator-webhook-svc:9443",
)

ALLOWED_PATHS = (
    ("prometheus", "app.kubernetes.io/name=prometheus", ("nova:8081", "keycloak:9000", "hub:8081", "openfga:2112")),
    ("nova", "app.kubernetes.io/name=nova", ("hub:8081", "trino:8080", "superset:8088", "lakekeeper:8181")),
    ("singleuser", "component=singleuser-server", ("nova:8080", "trino:8443")),
)

TARGET_SERVICES = sorted(
    {target.split(":")[0] for target in DENIED_TARGETS + PORT_ONLY_TARGETS}
    | {
        target.split(":")[0]
        for _, _, targets in ALLOWED_PATHS
        for target in targets
    }
)


def missing_subcharts():
    with open(REPO_ROOT / "chart" / "Chart.yaml", encoding="utf-8") as handle:
        deps = yaml.safe_load(handle).get("dependencies") or []
    charts = REPO_ROOT / "chart" / "charts"
    present = [p.name for p in charts.glob("*.tgz")] if charts.exists() else []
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
    assert len(policies) == 1, f"expected one NetworkPolicy, got {len(policies)}"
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
        TEMPLATE,
        *settings,
    ]
    out = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    if out.returncode != 0:
        if "could not find template" in out.stderr:
            return {}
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


class ShapeTest(unittest.TestCase):
    def test_manifest_selects_every_pod_and_admits_no_ingress(self):
        policy = manifest_policy()
        self.assertEqual(policy["metadata"]["name"], "default-deny-ingress")
        self.assertEqual(policy["metadata"]["namespace"], "stardelt")
        self.assertEqual(
            policy["metadata"]["labels"],
            {"app.kubernetes.io/part-of": "stardelt"},
        )
        spec = policy["spec"]
        self.assertEqual(spec["podSelector"], {})
        self.assertEqual(spec["policyTypes"], ["Ingress"])
        self.assertFalse(spec.get("ingress"), "no ingress rule may be admitted")
        self.assertNotIn("egress", spec)

    def test_manifest_header_shows_the_debug_delete(self):
        text = MANIFEST.read_text(encoding="utf-8")
        self.assertIn(
            "kubectl delete networkpolicy default-deny-ingress -n stardelt", text
        )

    def test_no_network_policy_manifest_has_an_ipblock_ingress_peer(self):
        paths = sorted((REPO_ROOT / "manifests").glob("*network-policy*.yaml"))
        self.assertIn(MANIFEST, paths)
        for path in paths:
            for document in yaml.safe_load_all(path.read_text(encoding="utf-8")):
                if not document or document.get("kind") != "NetworkPolicy":
                    continue
                for rule in document["spec"].get("ingress") or []:
                    for peer in rule.get("from") or []:
                        self.assertNotIn(
                            "ipBlock",
                            peer,
                            f"{path.name}: {document['metadata']['name']}",
                        )


@unittest.skipIf(HELM is None, "helm is not installed")
@unittest.skipIf(HELM is not None and missing_subcharts(), "sub-charts not fetched")
class ChartTest(unittest.TestCase):
    def test_chart_renders_the_manifest_policy_by_default(self):
        rendered = render_policies()
        self.assertEqual(set(rendered), {"default-deny-ingress"})
        policy = rendered["default-deny-ingress"]
        manifest = manifest_policy()
        self.assertEqual(policy["spec"], manifest["spec"])
        self.assertEqual(policy["metadata"]["namespace"], "stardelt")
        self.assertEqual(
            policy["metadata"]["labels"], manifest["metadata"]["labels"]
        )

    def test_chart_uses_the_release_namespace(self):
        rendered = render_policies(namespace="data")
        self.assertIn("default-deny-ingress", rendered)
        self.assertEqual(
            rendered["default-deny-ingress"]["metadata"]["namespace"], "data"
        )

    def test_chart_can_turn_the_policy_off(self):
        self.assertIn(
            "default-deny-ingress",
            render_policies("--set", "platform.defaultDenyIngress=true"),
        )
        self.assertEqual(
            render_policies("--set", "platform.defaultDenyIngress=false"), {}
        )


class WiringTest(unittest.TestCase):
    APPLY = "kubectl apply -f manifests/default-deny-ingress-network-policy.yaml"

    def test_values_defaults_default_deny_on(self):
        values = yaml.safe_load(VALUES.read_text(encoding="utf-8"))
        self.assertIs(values["platform"]["defaultDenyIngress"], True)

    def test_makefile_applies_the_manifest_after_the_component_policies(self):
        for target in ("install-core", "install", "step-apps"):
            self.assertIn(self.APPLY, recipe(target), target)
        core = recipe("install-core")
        self.assertLess(
            core.index("manifests/nova-deployment.yaml"), core.index(self.APPLY)
        )
        install = recipe("install")
        self.assertLess(install.index("step-nova"), install.index(self.APPLY))

    def test_makefile_does_not_apply_the_manifest_in_individual_steps(self):
        for target in (
            "step-reloader",
            "step-cnpg",
            "step-cnpg-cluster",
            "step-storage",
            "step-lakekeeper",
            "step-trino",
            "step-airflow",
            "step-superset",
            "step-pgdump",
            "step-nova",
        ):
            self.assertNotIn(self.APPLY, recipe(target), target)

    def test_makefile_uninstall_deletes_the_manifest(self):
        uninstall = " ".join(recipe("uninstall").split())
        self.assertIn(
            "kubectl delete -f manifests/default-deny-ingress-network-policy.yaml --ignore-not-found",
            uninstall,
        )

    def test_makefile_registers_verify_default_deny_ingress(self):
        body = recipe("verify-default-deny-ingress")
        self.assertIn("bash scripts/verify-default-deny-ingress.sh", body)
        phony = [
            line
            for line in MAKEFILE.read_text(encoding="utf-8").splitlines()
            if line.startswith(".PHONY:")
        ]
        self.assertIn(
            "verify-default-deny-ingress",
            [word for line in phony for word in line.split()],
        )

    def test_verify_release_runs_verify_default_deny_ingress(self):
        text = VERIFY_RELEASE.read_text(encoding="utf-8")
        self.assertIn(
            "[verify-default-deny-ingress]='bash scripts/verify-default-deny-ingress.sh'",
            text,
        )
        defaults = re.search(r'^default_targets="([^"]*)"', text, re.M | re.S)
        self.assertIsNotNone(defaults)
        self.assertIn("verify-default-deny-ingress", defaults.group(1).split())

    def test_verify_script_is_executable(self):
        self.assertTrue(os.access(VERIFY_SCRIPT, os.X_OK))


class VerifyPortsTest(unittest.TestCase):
    def run_verify_script(self, shim):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = pathlib.Path(tmp) / "bin"
            bin_dir.mkdir()
            fake = bin_dir / "kubectl"
            fake.write_text(shim, encoding="utf-8")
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

    def verify_policies(self, missing_ingress_controller=()):
        policies = {}
        for name in POLICY_NAMES_WITH_INGRESS_CONTROLLER:
            ingress = []
            if name not in missing_ingress_controller:
                ingress.append(
                    {
                        "from": [
                            {
                                "namespaceSelector": {
                                    "matchLabels": {
                                        "kubernetes.io/metadata.name": "ingress-nginx"
                                    }
                                }
                            }
                        ],
                        "ports": [{"port": 8080, "protocol": "TCP"}],
                    }
                )
            policies[name] = {
                "metadata": {"name": name},
                "spec": {"policyTypes": ["Ingress"], "ingress": ingress},
            }
        return policies

    def make_shim(
        self,
        *,
        log=None,
        missing_services=(),
        nginx_pods="",
        policies=None,
        must_fail_answers=False,
        port_only_blocked=False,
        allowed_blocked=False,
    ):
        if policies is None:
            policies = self.verify_policies()
        lines = ["#!/bin/sh"]
        if log is not None:
            lines.append(f"printf '%s\\n' \"$*\" >> '{log}'")
        lines.append('case "$*" in')
        lines.append('  *" get networkpolicy default-deny-ingress"*) exit 0;;')
        for service in missing_services:
            lines.append(f'  *" get service {service}"*) exit 1;;')
        for name, document in policies.items():
            payload = json.dumps(document)
            lines.append(
                f"  *\" get networkpolicy {name}\"*) printf '%s\\n' '{payload}';;"
            )
        if nginx_pods:
            lines.append(
                f"  *\" ingress-nginx get pods \"*) echo '{nginx_pods}';;"
            )
        else:
            lines.append('  *" ingress-nginx get pods "*) exit 0;;')
        for target in PORT_ONLY_TARGETS:
            service, port = target.split(":")
            code = 1 if port_only_blocked else 0
            lines.append(
                f'  *"exec default-deny-probe -- timeout 3 nc -z -w 2 {service} {port}"*) exit {code};;'
            )
        code = 0 if must_fail_answers else 1
        for target in DENIED_TARGETS:
            service, port = target.split(":")
            lines.append(
                f'  *"exec default-deny-probe -- timeout 3 nc -z -w 2 {service} {port}"*) exit {code};;'
            )
        lines.append(
            f'  *" exec "*) exit {1 if allowed_blocked else 0};;'
        )
        lines.append('  *" get service "*) exit 0;;')
        lines.append("esac")
        lines.append("exit 0")
        return "\n".join(lines) + "\n"

    def test_missing_default_deny_exits_3_unverified(self):
        result = self.run_verify_script(
            '#!/bin/sh\ncase "$*" in\n'
            '  *" get networkpolicy default-deny-ingress"*) exit 1;;\n'
            "esac\nexit 0\n"
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn(
            "UNVERIFIED (default-deny-ingress not installed)", result.stdout
        )

    def test_no_target_service_exits_3_unverified(self):
        result = self.run_verify_script(
            '#!/bin/sh\ncase "$*" in\n'
            '  *" get networkpolicy default-deny-ingress"*) exit 0;;\n'
            '  *" get service "*) exit 1;;\n'
            "esac\nexit 0\n"
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn("UNVERIFIED (no target Service", result.stdout)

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

    def test_clean_cluster_passes_and_checks_every_present_target(self):
        result = self.run_verify_script(self.make_shim())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PASS (37 of 37)", result.stdout)
        for target in DENIED_TARGETS:
            self.assertIn(f"✓ unlabelled pod -> {target}:", result.stdout)
        for target in PORT_ONLY_TARGETS:
            self.assertIn(
                f"✓ unlabelled pod -> {target} (port-only):", result.stdout
            )
        for _, label, targets in ALLOWED_PATHS:
            for target in targets:
                self.assertIn(f"{label} pod -> {target}:", result.stdout)

    def test_missing_service_is_skipped(self):
        result = self.run_verify_script(
            self.make_shim(missing_services=("reloader-reloader",))
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PASS (36 of 36)", result.stdout)
        self.assertNotIn("reloader-reloader:9090", result.stdout)

    def test_absent_port_only_service_is_skipped(self):
        result = self.run_verify_script(
            self.make_shim(missing_services=("proxy-public",))
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PASS (36 of 36)", result.stdout)
        self.assertNotIn("proxy-public:80", result.stdout)

    def test_unlabelled_pod_reaching_the_ports_fails_the_check(self):
        result = self.run_verify_script(self.make_shim(must_fail_answers=True))
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "unlabelled pod -> nova:8080: nova:8080 answered from an unlabelled pod",
            result.stdout,
        )
        self.assertIn(
            "unlabelled pod -> barman-cloud:9090: barman-cloud:9090 answered from an unlabelled pod",
            result.stdout,
        )
        self.assertIn("FAIL (21 problem(s))", result.stdout)

    def test_a_closed_port_only_port_fails_the_check(self):
        result = self.run_verify_script(self.make_shim(port_only_blocked=True))
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "unlabelled pod -> keycloak:8080 (port-only): keycloak:8080 does not answer",
            result.stdout,
        )
        self.assertIn("FAIL (6 problem(s))", result.stdout)

    def test_admitted_caller_that_is_blocked_fails_the_check(self):
        result = self.run_verify_script(self.make_shim(allowed_blocked=True))
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "app.kubernetes.io/name=prometheus pod -> nova:8081: nova:8081 does not answer",
            result.stdout,
        )
        self.assertIn(
            "app.kubernetes.io/name=nova pod -> hub:8081: hub:8081 does not answer",
            result.stdout,
        )
        self.assertIn(
            "component=singleuser-server pod -> nova:8080: nova:8080 does not answer",
            result.stdout,
        )
        self.assertIn("FAIL (10 problem(s))", result.stdout)

    def test_ingress_controller_peers_pass_when_present(self):
        result = self.run_verify_script(
            self.make_shim(nginx_pods="pod/ingress-nginx-controller-abc")
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PASS (41 of 41)", result.stdout)
        for policy in POLICY_NAMES_WITH_INGRESS_CONTROLLER:
            self.assertIn(
                f"✓ {policy} admits the ingress-nginx namespace", result.stdout
            )

    def test_a_policy_without_the_ingress_controller_peer_fails_naming_it(self):
        result = self.run_verify_script(
            self.make_shim(
                nginx_pods="pod/ingress-nginx-controller-abc",
                policies=self.verify_policies(
                    missing_ingress_controller=("superset-ingress",)
                ),
            )
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "✗ superset-ingress lost the ingress-nginx namespace peer "
            "(kubernetes.io/metadata.name: ingress-nginx)",
            result.stdout,
        )
        self.assertIn("FAIL (1 problem(s))", result.stdout)

    def test_probe_pods_are_deleted_on_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = pathlib.Path(tmp) / "calls.log"
            result = self.run_verify_script(
                self.make_shim(must_fail_answers=True, log=log)
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            calls = log.read_text(encoding="utf-8")
        self.assertIn(
            "delete pod default-deny-probe default-deny-probe-prometheus "
            "default-deny-probe-nova default-deny-probe-singleuser",
            calls,
        )


if __name__ == "__main__":
    unittest.main()
