"""Airflow's and OpenBao's ingress policies (stardelt/stardelt#4146, #3098 slice 3).

Airflow's API server answers on 8080, statsd listens on UDP 9125 (metrics ingest) and
TCP 9102 (its exporter), and the triggerer on 8794; OpenBao's sandbox store answers on
8200 (API) and 8201 (cluster port). Before these policies any pod in the namespace could
reach all of them. ``airflow-api-server-ingress`` admits the ingress controller
namespace, Nova and same-namespace ``tier: airflow`` pods; ``airflow-statsd-ingress``
admits ``tier: airflow`` on UDP 9125 and a Prometheus scraper from any namespace on TCP
9102; ``airflow-triggerer-ingress`` admits only the api-server pod; ``openbao-ingress``
admits External Secrets, Nova, JupyterHub single-user notebooks and Prometheus on 8200
and only OpenBao's own server pods on 8201. The Airflow policies exist in
``manifests/airflow-network-policy.yaml`` (the Makefile path), the umbrella chart's
``templates/airflow-network-policy.yaml``, and the operator
(``network_policy.rs::airflow_*_ingress``), tested in Rust. OpenBao's manifest is the
only install path (it is not in ``chart/Chart.yaml``). This module pins the manifest and
chart shapes and keeps the two Airflow install paths equal.

Needs Helm and the sub-charts in ``chart/charts/*.tgz`` (``helm dependency update chart``);
without them the module skips itself, like test_superset_network_policy.py.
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
AIRFLOW_MANIFEST = REPO_ROOT / "manifests" / "airflow-network-policy.yaml"
OPENBAO_MANIFEST = REPO_ROOT / "manifests" / "openbao-network-policy.yaml"
MAKEFILE = REPO_ROOT / "Makefile"
VERIFY_RELEASE = REPO_ROOT / "scripts" / "verify-release.sh"
API = "airflow-api-server-ingress"
STATSD = "airflow-statsd-ingress"
TRIGGERER = "airflow-triggerer-ingress"
OPENBAO = "openbao-ingress"
AIRFLOW_POLICIES = (API, STATSD, TRIGGERER)

EXPECTED_API_8080 = [
    {
        "namespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "ingress-nginx"}
        }
    },
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "nova"}}},
    {"podSelector": {"matchLabels": {"tier": "airflow"}}},
]
EXPECTED_STATSD_UDP_9125 = [
    {"podSelector": {"matchLabels": {"tier": "airflow"}}},
]
EXPECTED_STATSD_TCP_9102 = [
    {
        "namespaceSelector": {},
        "podSelector": {"matchLabels": {"app.kubernetes.io/name": "prometheus"}},
    }
]
EXPECTED_TRIGGERER_8794 = [
    {
        "podSelector": {
            "matchLabels": {"tier": "airflow", "component": "api-server"}
        }
    }
]
EXPECTED_OPENBAO_8200 = [
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "external-secrets"}}},
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "nova"}}},
    {"podSelector": {"matchLabels": {"component": "singleuser-server"}}},
    {
        "namespaceSelector": {},
        "podSelector": {"matchLabels": {"app.kubernetes.io/name": "prometheus"}},
    },
]
EXPECTED_OPENBAO_8201 = [
    {
        "podSelector": {
            "matchLabels": {"app.kubernetes.io/name": "openbao", "component": "server"}
        }
    }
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


def policies_in(path):
    documents = [
        d for d in yaml.safe_load_all(path.read_text(encoding="utf-8")) if d
    ]
    return {
        d["metadata"]["name"]: d
        for d in documents
        if d.get("kind") == "NetworkPolicy"
    }


def airflow_manifest():
    return policies_in(AIRFLOW_MANIFEST)


def openbao_manifest():
    return policies_in(OPENBAO_MANIFEST)


def render_documents(*settings, release="stardelt"):
    cmd = [
        HELM,
        "template",
        release,
        "chart",
        "-n",
        "stardelt",
        "--set",
        "airflow.enabled=true",
        *settings,
    ]
    out = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    if out.returncode != 0:
        raise AssertionError(out.stderr[-2000:])
    return [d for d in yaml.safe_load_all(out.stdout) if d]


def render_policies(*settings, release="stardelt"):
    docs = render_documents(*settings, release=release)
    return {
        d["metadata"]["name"]: d
        for d in docs
        if d.get("kind") == "NetworkPolicy"
        and d["metadata"]["name"] in AIRFLOW_POLICIES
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
    def test_airflow_policies_select_api_server_statsd_and_triggerer(self):
        policies = airflow_manifest()
        self.assertEqual(set(policies), set(AIRFLOW_POLICIES))
        expected_selectors = {
            API: {"tier": "airflow", "component": "api-server"},
            STATSD: {"tier": "airflow", "component": "statsd"},
            TRIGGERER: {"tier": "airflow", "component": "triggerer"},
        }
        for name, labels in expected_selectors.items():
            policy = policies[name]
            self.assertEqual(policy["metadata"]["namespace"], "stardelt")
            self.assertEqual(
                policy["metadata"]["labels"],
                {"app.kubernetes.io/part-of": "stardelt"},
            )
            self.assertEqual(
                policy["spec"]["podSelector"], {"matchLabels": labels}
            )
            self.assertNotIn("release", policy["spec"]["podSelector"]["matchLabels"])
            self.assertEqual(policy["spec"]["policyTypes"], ["Ingress"])
            self.assertNotIn("egress", policy["spec"])

    def test_api_server_admits_controller_nova_and_airflow_on_8080(self):
        ingress = airflow_manifest()[API]["spec"]["ingress"]
        self.assertEqual(len(ingress), 1, ingress)
        self.assertEqual(ingress[0]["from"], EXPECTED_API_8080)
        self.assertEqual(ingress[0]["ports"], [{"protocol": "TCP", "port": 8080}])

    def test_statsd_admits_airflow_on_udp_9125_and_prometheus_on_tcp_9102(self):
        ingress = airflow_manifest()[STATSD]["spec"]["ingress"]
        self.assertEqual(len(ingress), 2, ingress)
        self.assertEqual(ingress[0]["from"], EXPECTED_STATSD_UDP_9125)
        self.assertEqual(ingress[0]["ports"], [{"protocol": "UDP", "port": 9125}])
        self.assertEqual(ingress[1]["from"], EXPECTED_STATSD_TCP_9102)
        self.assertEqual(ingress[1]["ports"], [{"protocol": "TCP", "port": 9102}])

    def test_triggerer_admits_only_the_api_server_on_8794(self):
        ingress = airflow_manifest()[TRIGGERER]["spec"]["ingress"]
        self.assertEqual(len(ingress), 1, ingress)
        self.assertEqual(ingress[0]["from"], EXPECTED_TRIGGERER_8794)
        self.assertEqual(ingress[0]["ports"], [{"protocol": "TCP", "port": 8794}])

    def test_openbao_policy_selects_server_and_keeps_8202_closed(self):
        policies = openbao_manifest()
        self.assertEqual(set(policies), {OPENBAO})
        policy = policies[OPENBAO]
        self.assertEqual(policy["metadata"]["namespace"], "stardelt")
        self.assertEqual(
            policy["metadata"]["labels"], {"app.kubernetes.io/part-of": "stardelt"}
        )
        self.assertEqual(
            policy["spec"]["podSelector"],
            {"matchLabels": {"app.kubernetes.io/name": "openbao", "component": "server"}},
        )
        self.assertEqual(policy["spec"]["policyTypes"], ["Ingress"])
        self.assertNotIn("egress", policy["spec"])
        ingress = policy["spec"]["ingress"]
        self.assertEqual(len(ingress), 2, ingress)
        self.assertEqual(ingress[0]["from"], EXPECTED_OPENBAO_8200)
        self.assertEqual(ingress[0]["ports"], [{"protocol": "TCP", "port": 8200}])
        self.assertEqual(ingress[1]["from"], EXPECTED_OPENBAO_8201)
        self.assertEqual(ingress[1]["ports"], [{"protocol": "TCP", "port": 8201}])
        ports = [
            port["port"]
            for rule in ingress
            for port in rule["ports"]
        ]
        self.assertNotIn(8202, ports)


@unittest.skipIf(HELM is None, "helm is not installed")
@unittest.skipIf(HELM is not None and missing_subcharts(), "sub-charts not fetched")
class ChartTest(unittest.TestCase):
    def test_default_chart_renders_the_airflow_manifest(self):
        rendered = render_policies()
        self.assertEqual(set(rendered), set(AIRFLOW_POLICIES))
        for name in AIRFLOW_POLICIES:
            manifest = airflow_manifest()[name]
            self.assertEqual(
                rendered[name]["spec"],
                manifest["spec"],
                f"{name}: chart and manifest drifted",
            )
            self.assertEqual(
                rendered[name]["metadata"]["namespace"],
                manifest["metadata"]["namespace"],
            )
            self.assertEqual(
                rendered[name]["metadata"]["labels"],
                manifest["metadata"]["labels"],
            )

    def test_rendered_policies_select_the_rendered_airflow_pods(self):
        docs = render_documents()
        expected_selectors = {
            "stardelt-api-server": API,
            "stardelt-statsd": STATSD,
            "stardelt-triggerer": TRIGGERER,
        }
        rendered = render_policies()
        for deployment_name, policy_name in expected_selectors.items():
            deployment = next(
                d
                for d in docs
                if d.get("kind") == "Deployment"
                and d["metadata"]["name"] == deployment_name
            )
            labels = deployment["spec"]["template"]["metadata"]["labels"]
            self.assertEqual(
                rendered[policy_name]["spec"]["podSelector"]["matchLabels"],
                {
                    "tier": labels["tier"],
                    "component": labels["component"],
                },
            )
            # The umbrella chart stamps release={{ .Release.Name }}; selecting it would
            # break `make step-airflow` where the release is named `airflow`.
            self.assertEqual(labels["release"], "stardelt")
            self.assertNotIn("release", rendered[policy_name]["spec"]["podSelector"]["matchLabels"])

    def test_controller_namespace_value_reaches_the_api_server_policy(self):
        rendered = render_policies("--set", "ingress.controllerNamespace=proxy-system")
        self.assertEqual(
            rendered[API]["spec"]["ingress"][0]["from"][0],
            {
                "namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": "proxy-system"}
                }
            },
        )

    def test_traefik_class_defaults_to_the_traefik_namespace(self):
        rendered = render_policies("--set", "ingress.className=traefik")
        self.assertEqual(
            rendered[API]["spec"]["ingress"][0]["from"][0],
            {
                "namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": "traefik"}
                }
            },
        )

    def test_chart_omits_the_policies_when_airflow_is_disabled(self):
        rendered = render_policies("--set", "airflow.enabled=false")
        self.assertEqual(rendered, {})


class WiringTest(unittest.TestCase):
    def test_makefile_applies_the_airflow_manifest_before_the_release(self):
        airflow = recipe("step-airflow")
        apply = "kubectl apply -f manifests/airflow-network-policy.yaml"
        self.assertIn(apply, airflow)
        self.assertLess(
            airflow.index(apply),
            airflow.index("helm upgrade --install airflow"),
            "the policy must be applied before the Helm upgrade",
        )

    def test_makefile_applies_the_openbao_manifest_before_the_release(self):
        openbao = recipe("openbao")
        apply = "kubectl apply -f manifests/openbao-network-policy.yaml"
        self.assertIn(apply, openbao)
        self.assertLess(
            openbao.index(apply),
            openbao.index("helm upgrade --install openbao"),
            "the policy must be applied before the Helm upgrade",
        )

    def test_makefile_uninstall_deletes_both_manifests(self):
        uninstall = " ".join(recipe("uninstall").split())
        for name in ("airflow-network-policy", "openbao-network-policy"):
            self.assertIn(
                f"kubectl delete -f manifests/{name}.yaml --ignore-not-found",
                uninstall,
            )

    def test_makefile_registers_verify_airflow_openbao_ports(self):
        self.assertIn(
            "bash scripts/verify-airflow-openbao-ports.sh",
            recipe("verify-airflow-openbao-ports"),
        )

    def test_verify_release_runs_verify_airflow_openbao_ports(self):
        text = VERIFY_RELEASE.read_text(encoding="utf-8")
        self.assertIn(
            "[verify-airflow-openbao-ports]='bash scripts/verify-airflow-openbao-ports.sh'",
            text,
        )
        defaults = re.search(r'^default_targets="([^"]*)"', text, re.M | re.S)
        self.assertIsNotNone(defaults)
        self.assertIn(
            "verify-airflow-openbao-ports", defaults.group(1).split()
        )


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
                ["bash", str(REPO_ROOT / "scripts" / "verify-airflow-openbao-ports.sh")],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
            )

    def test_missing_policy_exits_3_unverified(self):
        result = self.run_verify_ports(
            'case "$1 $2" in "get networkpolicy") exit 1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn(
            "UNVERIFIED (NetworkPolicy airflow-api-server-ingress is not installed",
            result.stdout,
        )

    def test_an_unlabelled_pod_that_reaches_the_ports_fails_the_check(self):
        result = self.run_verify_ports("exit 0\n")
        self.assertEqual(result.returncode, 1, result.stderr)
        for target, port in (
            ("airflow-api-server", 8080),
            ("airflow-statsd", 9102),
            ("airflow-triggerer", 8794),
            ("openbao", 8200),
            ("openbao", 8201),
        ):
            self.assertIn(f"{target}:{port} answered", result.stdout)
        self.assertIn("FAIL (5 problem(s))", result.stdout)

    def test_an_admitted_caller_that_is_blocked_fails_the_check(self):
        # Let the precondition and pod lifecycle succeed, but every `exec` fails.
        result = self.run_verify_ports(
            'for arg in "$@"; do [ "$arg" = "exec" ] && exit 1; done\nexit 0\n'
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "✗ Nova-labelled pod -> Airflow API server: airflow-api-server:8080 does not answer",
            result.stdout,
        )
        self.assertIn(
            "✗ Prometheus-labelled pod -> OpenBao API: openbao:8200 does not answer",
            result.stdout,
        )
        self.assertIn(
            "✗ OpenBao server pod -> OpenBao cluster port: openbao:8201 does not answer",
            result.stdout,
        )
        self.assertIn("FAIL (8 problem(s))", result.stdout)


if __name__ == "__main__":
    unittest.main()
