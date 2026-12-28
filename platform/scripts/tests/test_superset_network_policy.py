"""Superset's web and Redis ingress policies (stardelt/stardelt#4130, #3098 slice 2).

Superset web listens on 8088 and its bundled Redis on 6379 (with
``ALLOW_EMPTY_PASSWORD=yes``); before this policy any pod in the namespace could reach
both. ``superset-ingress`` admits only the ingress controller namespace and Nova;
``superset-redis-ingress`` admits only Superset's own pods (the web/worker release and
the group-roles CronJob) and Redis itself. Both exist in
``manifests/superset-network-policy.yaml`` (the Makefile path), the umbrella chart's
``templates/superset-network-policy.yaml``, and the operator
(``network_policy.rs::superset_ingress`` / ``superset_redis_ingress``, tested in Rust).
This module pins the manifest and chart shapes and keeps the two install paths equal.

Needs Helm and the sub-charts in ``chart/charts/*.tgz`` (``helm dependency update chart``);
without them the module skips itself, like test_trino_network_policy.py.
"""

import copy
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
MANIFEST = REPO_ROOT / "manifests" / "superset-network-policy.yaml"
MAKEFILE = REPO_ROOT / "Makefile"
VERIFY_RELEASE = REPO_ROOT / "scripts" / "verify-release.sh"
WEB = "superset-ingress"
REDIS = "superset-redis-ingress"

EXPECTED_8088 = [
    {
        "namespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "ingress-nginx"}
        }
    },
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "nova"}}},
]
EXPECTED_6379 = [
    {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "superset"}}},
    {
        "podSelector": {
            "matchLabels": {"app.kubernetes.io/name": "superset-group-roles"}
        }
    },
    {
        "podSelector": {
            "matchLabels": {
                "app.kubernetes.io/name": "redis",
                "app.kubernetes.io/instance": "superset",
            }
        }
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


def render_documents(*settings, release="stardelt"):
    cmd = [
        HELM,
        "template",
        release,
        "chart",
        "-n",
        "stardelt",
        "--set",
        "superset.enabled=true",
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
        and d["metadata"]["name"] in (WEB, REDIS)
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
    def test_the_two_policies_select_web_and_redis_and_are_ingress_only(self):
        policies = manifest_policies()
        self.assertEqual(set(policies), {WEB, REDIS})
        web = policies[WEB]
        self.assertEqual(web["metadata"]["namespace"], "stardelt")
        self.assertEqual(
            web["metadata"]["labels"],
            {"app.kubernetes.io/part-of": "stardelt"},
        )
        self.assertEqual(
            web["spec"]["podSelector"],
            {
                "matchLabels": {
                    "app.kubernetes.io/name": "superset",
                    "app.kubernetes.io/component": "web",
                }
            },
        )
        self.assertEqual(web["spec"]["policyTypes"], ["Ingress"])
        self.assertNotIn("egress", web["spec"])

        redis = policies[REDIS]
        self.assertEqual(redis["metadata"]["namespace"], "stardelt")
        self.assertEqual(
            redis["metadata"]["labels"],
            {"app.kubernetes.io/part-of": "stardelt"},
        )
        self.assertEqual(
            redis["spec"]["podSelector"],
            {
                "matchLabels": {
                    "app.kubernetes.io/name": "redis",
                    "app.kubernetes.io/instance": "superset",
                }
            },
        )
        self.assertEqual(redis["spec"]["policyTypes"], ["Ingress"])
        self.assertNotIn("egress", redis["spec"])

    def test_web_admits_exactly_the_controller_namespace_and_nova_on_8088(self):
        ingress = manifest_policy(WEB)["spec"]["ingress"]
        self.assertEqual(len(ingress), 1, ingress)
        self.assertEqual(ingress[0]["from"], EXPECTED_8088)
        self.assertEqual(ingress[0]["ports"], [{"protocol": "TCP", "port": 8088}])

    def test_redis_admits_exactly_supersets_own_pods_and_redis_on_6379(self):
        ingress = manifest_policy(REDIS)["spec"]["ingress"]
        self.assertEqual(len(ingress), 1, ingress)
        self.assertEqual(ingress[0]["from"], EXPECTED_6379)
        self.assertEqual(ingress[0]["ports"], [{"protocol": "TCP", "port": 6379}])


@unittest.skipIf(HELM is None, "helm is not installed")
@unittest.skipIf(HELM is not None and missing_subcharts(), "sub-charts not fetched")
class ChartTest(unittest.TestCase):
    def test_default_chart_is_the_manifest_except_the_release_named_redis(self):
        rendered = render_policies()
        self.assertEqual(set(rendered), {WEB, REDIS})
        manifest = manifest_policy(WEB)
        self.assertEqual(rendered[WEB]["spec"], manifest["spec"])
        self.assertEqual(
            rendered[WEB]["metadata"]["namespace"], manifest["metadata"]["namespace"]
        )
        self.assertEqual(
            rendered[WEB]["metadata"]["labels"], manifest["metadata"]["labels"]
        )
        # The umbrella chart's bundled Redis is release-named (stardelt-redis-master),
        # so its selector and self-peer follow .Release.Name; everything else is the
        # manifest shape.
        redis = rendered[REDIS]
        self.assertEqual(
            redis["metadata"]["namespace"], manifest_policy(REDIS)["metadata"]["namespace"]
        )
        self.assertEqual(
            redis["metadata"]["labels"], manifest_policy(REDIS)["metadata"]["labels"]
        )
        expected = copy.deepcopy(manifest_policy(REDIS)["spec"])
        expected["podSelector"]["matchLabels"]["app.kubernetes.io/instance"] = "stardelt"
        expected["ingress"][0]["from"][2]["podSelector"]["matchLabels"][
            "app.kubernetes.io/instance"
        ] = "stardelt"
        self.assertEqual(redis["spec"], expected)

    def test_release_named_superset_renders_the_manifest(self):
        rendered = render_policies(release="superset")
        for name in (WEB, REDIS):
            manifest = manifest_policy(name)
            self.assertEqual(
                rendered[name]["spec"],
                manifest["spec"],
                f"{name}: chart with release superset and manifest drifted",
            )

    def test_redis_policy_selects_the_rendered_redis_statefulset_pods(self):
        docs = render_documents()
        statefulset = next(
            d
            for d in docs
            if d.get("kind") == "StatefulSet"
            and d["metadata"]["name"] == "stardelt-redis-master"
        )
        labels = statefulset["spec"]["template"]["metadata"]["labels"]
        self.assertEqual(labels["app.kubernetes.io/name"], "redis")
        self.assertEqual(labels["app.kubernetes.io/instance"], "stardelt")
        policy = render_policies()[REDIS]
        self.assertEqual(
            policy["spec"]["podSelector"]["matchLabels"],
            {
                "app.kubernetes.io/name": "redis",
                "app.kubernetes.io/instance": labels["app.kubernetes.io/instance"],
            },
        )
        self.assertEqual(
            policy["spec"]["ingress"][0]["from"][2]["podSelector"]["matchLabels"],
            policy["spec"]["podSelector"]["matchLabels"],
        )

    def test_web_policy_selects_the_rendered_superset_web_pods(self):
        docs = render_documents()
        deployment = next(
            d
            for d in docs
            if d.get("kind") == "Deployment" and d["metadata"]["name"] == "superset"
        )
        labels = deployment["spec"]["template"]["metadata"]["labels"]
        self.assertEqual(
            render_policies()[WEB]["spec"]["podSelector"]["matchLabels"],
            {
                "app.kubernetes.io/name": labels["app.kubernetes.io/name"],
                "app.kubernetes.io/component": labels["app.kubernetes.io/component"],
            },
        )

    def test_controller_namespace_value_reaches_the_web_policy(self):
        rendered = render_policies("--set", "ingress.controllerNamespace=proxy-system")
        self.assertEqual(
            rendered[WEB]["spec"]["ingress"][0]["from"][0],
            {
                "namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": "proxy-system"}
                }
            },
        )

    def test_traefik_class_defaults_to_the_traefik_namespace(self):
        rendered = render_policies("--set", "ingress.className=traefik")
        self.assertEqual(
            rendered[WEB]["spec"]["ingress"][0]["from"][0],
            {
                "namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": "traefik"}
                }
            },
        )

    def test_chart_omits_the_policies_when_superset_is_disabled(self):
        rendered = render_policies("--set", "superset.enabled=false")
        self.assertEqual(rendered, {})


class WiringTest(unittest.TestCase):
    def test_makefile_applies_the_manifest_before_the_superset_release(self):
        superset = recipe("step-superset")
        apply = "kubectl apply -f manifests/superset-network-policy.yaml"
        self.assertIn(apply, superset)
        self.assertLess(
            superset.index(apply),
            superset.index("helm upgrade --install superset"),
            "the policy must be applied before the Helm upgrade",
        )

    def test_makefile_uninstall_deletes_the_manifest(self):
        uninstall = " ".join(recipe("uninstall").split())
        self.assertIn(
            "kubectl delete -f manifests/superset-network-policy.yaml --ignore-not-found",
            uninstall,
        )

    def test_makefile_registers_verify_superset_ports(self):
        self.assertIn(
            "bash scripts/verify-superset-ports.sh", recipe("verify-superset-ports")
        )

    def test_verify_release_runs_verify_superset_ports(self):
        text = VERIFY_RELEASE.read_text(encoding="utf-8")
        self.assertIn(
            "[verify-superset-ports]='bash scripts/verify-superset-ports.sh'", text
        )
        defaults = re.search(r'^default_targets="([^"]*)"', text, re.M | re.S)
        self.assertIsNotNone(defaults)
        self.assertIn("verify-superset-ports", defaults.group(1).split())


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
                ["bash", str(REPO_ROOT / "scripts" / "verify-superset-ports.sh")],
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
            "UNVERIFIED (NetworkPolicy superset-ingress is not installed",
            result.stdout,
        )

    def test_an_unlabelled_pod_that_reaches_superset_fails_the_check(self):
        result = self.run_verify_ports("exit 0\n")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "✗ unlabelled pod -> Superset web: superset:8088 answered", result.stdout
        )
        self.assertIn(
            "✗ unlabelled pod -> Superset Redis: superset-redis-master:6379 answered",
            result.stdout,
        )
        self.assertIn("FAIL (2 problem(s))", result.stdout)

    def test_an_admitted_caller_that_is_blocked_fails_the_check(self):
        # Let the precondition and pod lifecycle succeed, but every `exec` fails.
        result = self.run_verify_ports(
            'for arg in "$@"; do [ "$arg" = "exec" ] && exit 1; done\nexit 0\n'
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "✗ Nova-labelled pod -> Superset web: superset:8088 does not answer",
            result.stdout,
        )
        self.assertIn(
            "✗ Superset-labelled pod -> Superset Redis: superset-redis-master:6379 does not answer",
            result.stdout,
        )
        self.assertIn("FAIL (2 problem(s))", result.stdout)


if __name__ == "__main__":
    unittest.main()
