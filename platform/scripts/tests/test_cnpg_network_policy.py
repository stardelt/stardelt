"""The CloudNative-PG Postgres ingress policies (stardelt/stardelt#4147, #3098 slice 4).

All six CNPG clusters — ``lakekeeper-pg``, ``openfga-pg``, ``keycloak-pg``,
``nova-pg``, ``superset-pg`` and ``airflow-pg`` — accept TCP 5432 (Postgres),
8000 (the instance manager) and 9187 (the Prometheus exporter) from any pod in
the namespace without a policy. Each ``<cluster>-ingress`` policy selects
``{ cnpg.io/cluster: <cluster> }`` and admits:

- 8000: the CNPG operator (any namespace, ``app.kubernetes.io/name:
  cloudnative-pg``) and same-cluster peers;
- 9187: a Prometheus scraper from any namespace;
- 5432: same-cluster peers and the cluster's owning service (plus the
  pg-dump CronJobs and group-roles CronJob for Superset and Airflow).

The policies exist in ``manifests/cnpg-network-policy.yaml`` (the Makefile
path), the umbrella chart's ``templates/cnpg-network-policy.yaml`` (gated on
each component's flag; ``openfga-pg`` is not in the chart), and the operator
(``network_policy.rs::cnpg_*_ingress``, tested in Rust). This module pins the
manifest and chart shapes and keeps the two install paths equal.

Needs Helm and the sub-charts in ``chart/charts/*.tgz`` (``helm dependency update
chart``); without them the chart tests skip themselves, like
test_airflow_openbao_network_policy.py.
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
MANIFEST = REPO_ROOT / "manifests" / "cnpg-network-policy.yaml"
PG_DUMP = REPO_ROOT / "manifests" / "pg-dump-backup.yaml"
MAKEFILE = REPO_ROOT / "Makefile"
VERIFY_RELEASE = REPO_ROOT / "scripts" / "verify-release.sh"
VERIFY_PGDUMP = REPO_ROOT / "scripts" / "verify-pgdump.sh"

CLUSTERS = {
    "lakekeeper-pg": [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": "lakekeeper"}}}],
    "openfga-pg": [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": "openfga"}}}],
    "keycloak-pg": [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": "keycloak"}}}],
    "nova-pg": [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": "nova"}}}],
    "superset-pg": [
        {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "superset"}}},
        {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "superset-group-roles"}}},
        {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "superset-pg-dump"}}},
    ],
    "airflow-pg": [
        {"podSelector": {"matchLabels": {"tier": "airflow"}}},
        {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "airflow-group-roles"}}},
        {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "airflow-pg-dump"}}},
    ],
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
        "templates/cnpg-network-policy.yaml",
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
    assert rules[0]["ports"] == [{"protocol": "TCP", "port": port}]
    return rules[0]


class ShapeTest(unittest.TestCase):
    def test_six_policies_select_their_cluster(self):
        policies = manifest_policies()
        self.assertEqual(
            set(policies), {f"{cluster}-ingress" for cluster in CLUSTERS}
        )
        for cluster in CLUSTERS:
            policy = policies[f"{cluster}-ingress"]
            self.assertEqual(policy["metadata"]["namespace"], "stardelt")
            self.assertEqual(
                policy["metadata"]["labels"],
                {"app.kubernetes.io/part-of": "stardelt"},
            )
            self.assertEqual(
                policy["spec"]["podSelector"],
                {"matchLabels": {"cnpg.io/cluster": cluster}},
            )
            self.assertEqual(policy["spec"]["policyTypes"], ["Ingress"])
            self.assertNotIn("egress", policy["spec"])
            self.assertEqual(len(policy["spec"]["ingress"]), 3)

    def test_operator_and_cluster_peers_reach_8000(self):
        for cluster, policy in manifest_policies().items():
            name = cluster[: -len("-ingress")]
            rule = rule_for_port(policy, 8000)
            self.assertEqual(
                rule["from"],
                [
                    {
                        "namespaceSelector": {},
                        "podSelector": {
                            "matchLabels": {"app.kubernetes.io/name": "cloudnative-pg"}
                        },
                    },
                    {"podSelector": {"matchLabels": {"cnpg.io/cluster": name}}},
                ],
                f"{cluster}: 8000",
            )

    def test_prometheus_reaches_9187_from_any_namespace(self):
        for cluster, policy in manifest_policies().items():
            rule = rule_for_port(policy, 9187)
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
                f"{cluster}: 9187",
            )

    def test_5432_admits_peers_and_only_the_owning_callers(self):
        for cluster, callers in CLUSTERS.items():
            policy = manifest_policies()[f"{cluster}-ingress"]
            rule = rule_for_port(policy, 5432)
            self.assertEqual(
                rule["from"],
                [{"podSelector": {"matchLabels": {"cnpg.io/cluster": cluster}}}]
                + callers,
                f"{cluster}: 5432",
            )

    def test_pg_dump_cronjobs_carry_the_names_the_policies_admit(self):
        docs = [d for d in yaml.safe_load_all(PG_DUMP.read_text(encoding="utf-8")) if d]
        jobs = {d["metadata"]["name"]: d for d in docs}
        for name in ("superset-pg-dump", "airflow-pg-dump"):
            labels = jobs[name]["spec"]["jobTemplate"]["spec"]["template"]["metadata"][
                "labels"
            ]
            self.assertEqual(labels["app.kubernetes.io/name"], name, name)
            self.assertEqual(labels["app.kubernetes.io/part-of"], "stardelt")

    def test_verify_pgdump_restore_probe_carries_the_dump_label(self):
        script = VERIFY_PGDUMP.read_text(encoding="utf-8")
        self.assertIn('"app.kubernetes.io/name": "\\($app)-pg-dump"', script)


@unittest.skipIf(HELM is None, "helm is not installed")
@unittest.skipIf(HELM is not None and missing_subcharts(), "sub-charts not fetched")
class ChartTest(unittest.TestCase):
    def assert_matches_manifest(self, rendered, clusters):
        manifest = manifest_policies()
        for cluster in clusters:
            name = f"{cluster}-ingress"
            self.assertIn(name, rendered)
            self.assertEqual(
                rendered[name]["spec"], manifest[name]["spec"], f"{name}: drifted"
            )
            self.assertEqual(rendered[name]["metadata"]["namespace"], "stardelt")
            self.assertEqual(
                rendered[name]["metadata"]["labels"],
                manifest[name]["metadata"]["labels"],
            )

    def test_default_chart_renders_lakekeeper_and_nova(self):
        rendered = render_policies()
        self.assertEqual(
            set(rendered), {"lakekeeper-pg-ingress", "nova-pg-ingress"}
        )
        self.assert_matches_manifest(rendered, ["lakekeeper-pg", "nova-pg"])

    def test_superset_components_render_their_policies_and_never_openfga(self):
        rendered = render_policies(
            "--set",
            "superset.enabled=true",
            "--set",
            "identity.mode=platform",
            "--set",
            "platform.baseDomain=example.com",
        )
        self.assertEqual(
            set(rendered),
            {
                "lakekeeper-pg-ingress",
                "keycloak-pg-ingress",
                "nova-pg-ingress",
                "superset-pg-ingress",
            },
        )
        self.assertNotIn("openfga-pg-ingress", rendered)
        self.assert_matches_manifest(
            rendered,
            [
                "lakekeeper-pg",
                "keycloak-pg",
                "nova-pg",
                "superset-pg",
            ],
        )

    def test_airflow_components_render_their_policies_and_never_openfga(self):
        rendered = render_policies(
            "--set",
            "airflow.enabled=true",
            "--set",
            "identity.mode=platform",
            "--set",
            "platform.baseDomain=example.com",
        )
        self.assertEqual(
            set(rendered),
            {
                "lakekeeper-pg-ingress",
                "keycloak-pg-ingress",
                "nova-pg-ingress",
                "airflow-pg-ingress",
            },
        )
        self.assertNotIn("openfga-pg-ingress", rendered)
        self.assert_matches_manifest(
            rendered,
            [
                "lakekeeper-pg",
                "keycloak-pg",
                "nova-pg",
                "airflow-pg",
            ],
        )

    def test_each_policy_is_gated_on_its_component(self):
        self.assertNotIn(
            "lakekeeper-pg-ingress",
            render_policies("--set", "postgres.enabled=false"),
        )
        self.assertNotIn(
            "nova-pg-ingress",
            render_policies("--set", "nova.database.enabled=false"),
        )
        self.assertNotIn(
            "keycloak-pg-ingress",
            render_policies(
                "--set",
                "identity.mode=external",
                "--set",
                "identity.issuerUrl=https://id.example.com",
                "--set",
                "identity.tokenEndpoint=https://id.example.com/token",
                "--set",
                "identity.jwksUri=https://id.example.com/jwks",
                "--set",
                "identity.apiAudience=api",
            ),
        )
        self.assertNotIn(
            "superset-pg-ingress",
            render_policies("--set", "superset.enabled=false"),
        )
        self.assertNotIn(
            "airflow-pg-ingress",
            render_policies("--set", "airflow.enabled=false"),
        )
        self.assertIn(
            "superset-pg-ingress",
            render_policies("--set", "superset.enabled=true"),
        )
        self.assertIn(
            "airflow-pg-ingress",
            render_policies("--set", "airflow.enabled=true"),
        )
        self.assertIn(
            "keycloak-pg-ingress",
            render_policies(
                "--set",
                "identity.mode=platform",
                "--set",
                "platform.baseDomain=example.com",
            ),
        )


class WiringTest(unittest.TestCase):
    def test_makefile_applies_the_manifest_in_step_cnpg_cluster_and_install_core(self):
        apply = "kubectl apply -f manifests/cnpg-network-policy.yaml"
        for target in ("step-cnpg-cluster", "install-core"):
            body = recipe(target)
            self.assertIn(apply, body, target)
            self.assertLess(
                body.index(apply),
                body.index("cluster/lakekeeper-pg"),
                f"{target}: the policy must be applied with the cluster",
            )

    def test_makefile_uninstall_deletes_the_manifest(self):
        uninstall = " ".join(recipe("uninstall").split())
        self.assertIn(
            "kubectl delete -f manifests/cnpg-network-policy.yaml --ignore-not-found",
            uninstall,
        )

    def test_makefile_registers_verify_cnpg_ports(self):
        self.assertIn(
            "bash scripts/verify-cnpg-ports.sh",
            recipe("verify-cnpg-ports"),
        )

    def test_verify_release_runs_verify_cnpg_ports(self):
        text = VERIFY_RELEASE.read_text(encoding="utf-8")
        self.assertIn(
            "[verify-cnpg-ports]='bash scripts/verify-cnpg-ports.sh'",
            text,
        )
        defaults = re.search(r'^default_targets="([^"]*)"', text, re.M | re.S)
        self.assertIsNotNone(defaults)
        self.assertIn("verify-cnpg-ports", defaults.group(1).split())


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
                ["bash", str(REPO_ROOT / "scripts" / "verify-cnpg-ports.sh")],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
            )

    def test_no_installed_cluster_exits_3_unverified(self):
        result = self.run_verify_ports(
            'case "$*" in *" get cluster.postgresql.cnpg.io "*) exit 1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertIn("UNVERIFIED (no CNPG Cluster", result.stdout)

    def test_an_unlabelled_pod_that_reaches_the_ports_fails_the_check(self):
        result = self.run_verify_ports(
            'case "$*" in *" get pods "*) echo 10.0.0.1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        for cluster in CLUSTERS:
            self.assertIn(f"{cluster}-rw:5432 answered", result.stdout)
            self.assertIn(f"10.0.0.1:9187 answered", result.stdout)
        self.assertIn("FAIL (12 problem(s))", result.stdout)

    def test_an_admitted_caller_that_is_blocked_fails_the_check(self):
        result = self.run_verify_ports(
            'case "$*" in *" exec "*) exit 1;; *" get pods "*) echo 10.0.0.1;; esac\nexit 0\n'
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "app.kubernetes.io/name=lakekeeper pod -> lakekeeper-pg-rw: lakekeeper-pg-rw:5432 does not answer",
            result.stdout,
        )
        self.assertIn(
            "tier=airflow pod -> airflow-pg-rw: airflow-pg-rw:5432 does not answer",
            result.stdout,
        )
        self.assertIn(
            "Prometheus-labelled pod -> lakekeeper-pg metrics: 10.0.0.1:9187 does not answer",
            result.stdout,
        )
        self.assertIn("FAIL (12 problem(s))", result.stdout)


if __name__ == "__main__":
    unittest.main()
