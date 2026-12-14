"""`make trino` refuses to render an identity ConfigMap without `tokenEndpoint` (platform#1093)."""

import json
import os
import pathlib
import subprocess
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "identity-contract-preflight.sh"
BOOTSTRAP_SCRIPT = REPO_ROOT / "scripts" / "identity-bootstrap.sh"
MAKEFILE = REPO_ROOT / "Makefile"

KUBECTL = '''#!/usr/bin/env python3
"""Fake kubectl: get and patch the stardelt-identity contract ConfigMap."""
import json
import os
import pathlib
import sys

KEYS = pathlib.Path(os.environ["FAKE_KUBECTL_STATE"]) / "keys"

FALLBACK = {
    "tokenEndpoint": "FAKE_TOKEN_ENDPOINT",
    "tokenEndpointInCluster": "FAKE_TOKEN_ENDPOINT_IN_CLUSTER",
    "trinoUrl": "FAKE_TRINO_URL",
    "publicUrl": "FAKE_PUBLIC_URL",
    "issuerUrl": "FAKE_ISSUER_URL",
    "identity-mode": "FAKE_MODE",
}


def unexpected(message):
    print(f"unexpected: {message}", file=sys.stderr)
    sys.exit(2)


def value(name):
    path = KEYS / name
    if path.exists():
        return path.read_text()
    return os.environ.get(FALLBACK[name], "")


args = sys.argv[1:]
if args[:1] == ["-n"]:
    args = args[2:]

if args[:3] != ["get", "configmap", "stardelt-identity"] and args[:3] != [
    "patch",
    "configmap",
    "stardelt-identity",
]:
    unexpected(" ".join(args))

if os.environ.get("FAKE_CM_PRESENT", "1") != "1":
    print('Error from server (NotFound): configmaps "stardelt-identity" not found', file=sys.stderr)
    sys.exit(1)

if args[0] == "get":
    if len(args) == 3:
        sys.exit(0)
    if len(args) != 5 or args[3] != "-o" or not args[4].startswith("jsonpath="):
        unexpected(" ".join(args))
    selector = args[4][len("jsonpath="):]
    if selector.startswith("{") and selector.endswith("}"):
        selector = selector[1:-1]
    if selector.startswith(".data."):
        name = selector[len(".data."):]
    elif ".io/identity-mode" in selector:
        name = "identity-mode"
    else:
        unexpected(selector)
    if name not in FALLBACK:
        unexpected(selector)
    sys.stdout.write(value(name))
    sys.exit(0)

if len(args) != 7 or args[3:6] != ["--type", "merge", "-p"]:
    unexpected(" ".join(args))
body = json.loads(args[6])
with open(os.environ["FAKE_PATCH_LOG"], "a") as log:
    log.write(json.dumps(body) + "\\n")
for name, entry in body.get("data", {}).items():
    (KEYS / name).write_text(entry)
'''

BOOTSTRAP = r"""#!/usr/bin/env bash
printf 'BASE_DOMAIN=%s\n' "${BASE_DOMAIN:-}" >> "${FAKE_BOOTSTRAP_ENV:?}"
keys="${FAKE_KUBECTL_STATE:?}/keys"
case "${FAKE_BOOTSTRAP_RESULT:-both}" in
  both)
    printf '%s' 'https://id.example/realms/stardelt/protocol/openid-connect/token' > "$keys/tokenEndpoint"
    printf '%s' 'http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token' > "$keys/tokenEndpointInCluster"
    ;;
  token)
    printf '%s' 'https://id.example/realms/stardelt/protocol/openid-connect/token' > "$keys/tokenEndpoint"
    ;;
  none) ;;
  *) echo "unexpected FAKE_BOOTSTRAP_RESULT" >&2; exit 2 ;;
esac
touch "${FAKE_BOOTSTRAP_MARKER:?}"
"""


class IdentityContractPreflightTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = pathlib.Path(self.tmp.name)
        self.state = self.dir / "state"
        (self.state / "keys").mkdir(parents=True)
        self.patch_log = self.state / "patches.jsonl"
        self.bootstrap_env = self.state / "bootstrap-env"
        bin_dir = self.dir / "bin"
        bin_dir.mkdir()
        (bin_dir / "kubectl").write_text(KUBECTL)
        (bin_dir / "kubectl").chmod(0o755)
        (self.dir / "identity-bootstrap.sh").write_text(BOOTSTRAP)
        (self.dir / "identity-bootstrap.sh").chmod(0o755)
        self.marker = self.dir / "marker"

    def tearDown(self):
        self.tmp.cleanup()

    def run_preflight(self, **env):
        base = os.environ.copy()
        base.update(
            {
                "PATH": f"{self.dir / 'bin'}:{base['PATH']}",
                "IDENTITY_BOOTSTRAP": str(self.dir / "identity-bootstrap.sh"),
                "FAKE_BOOTSTRAP_MARKER": str(self.marker),
                "FAKE_KUBECTL_STATE": str(self.state),
                "FAKE_PATCH_LOG": str(self.patch_log),
                "FAKE_BOOTSTRAP_ENV": str(self.bootstrap_env),
            }
        )
        base.update(env)
        return subprocess.run(
            ["bash", str(SCRIPT)], cwd=REPO_ROOT, env=base, capture_output=True, text=True
        )

    def patches(self):
        if not self.patch_log.exists():
            return []
        return [json.loads(line) for line in self.patch_log.read_text().splitlines()]

    def test_no_configmap_is_a_no_op(self):
        out = self.run_preflight(FAKE_CM_PRESENT="0")
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("no platform IdP", out.stdout)
        self.assertFalse(self.marker.exists())

    def test_all_three_keys_present_is_ok(self):
        out = self.run_preflight(
            FAKE_TOKEN_ENDPOINT="https://id.example/token",
            FAKE_TOKEN_ENDPOINT_IN_CLUSTER="http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token",
            FAKE_TRINO_URL="https://trino.example:8443",
        )
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("OK", out.stdout)
        self.assertFalse(self.marker.exists())
        self.assertEqual(self.patches(), [])

    def test_a_missing_key_is_repaired_by_the_bootstrap(self):
        out = self.run_preflight(FAKE_TRINO_URL="https://trino.example:8443", BASE_DOMAIN="example.dev")
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("running", out.stdout)
        self.assertIn("repaired", out.stdout)
        self.assertTrue(self.marker.exists())

    def test_a_missing_in_cluster_key_is_patched_without_the_bootstrap(self):
        out = self.run_preflight(
            FAKE_TOKEN_ENDPOINT="https://id.example/token",
            FAKE_TRINO_URL="https://trino.example:8443",
            BASE_DOMAIN="alpha.dev.stardelt.io",
        )
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertFalse(self.marker.exists())
        patches = self.patches()
        self.assertEqual(len(patches), 1)
        self.assertEqual(
            patches[0]["data"],
            {
                "tokenEndpointInCluster": "http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token"
            },
        )

    def test_an_external_configmap_patches_the_public_endpoint_as_the_in_cluster_one(self):
        out = self.run_preflight(
            FAKE_MODE="external",
            FAKE_TOKEN_ENDPOINT="https://login.example.com/tenant/v2.0/token",
            FAKE_TRINO_URL="https://trino.example:8443",
        )
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertFalse(self.marker.exists())
        patches = self.patches()
        self.assertEqual(len(patches), 1)
        self.assertEqual(
            patches[0]["data"],
            {"tokenEndpointInCluster": "https://login.example.com/tenant/v2.0/token"},
        )

    def test_a_partial_upgrade_keeps_the_live_public_url(self):
        out = self.run_preflight(
            FAKE_PUBLIC_URL="https://platform.example.com",
            FAKE_TOKEN_ENDPOINT_IN_CLUSTER="http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token",
            FAKE_TRINO_URL="https://trino.example:8443",
            BASE_DOMAIN="alpha.dev.stardelt.io",
        )
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertTrue(self.marker.exists())
        env = self.bootstrap_env.read_text()
        self.assertIn("platform.example.com", env)
        self.assertNotIn("alpha.dev.stardelt.io", env)

    def test_a_bootstrap_that_leaves_the_new_key_missing_fails(self):
        out = self.run_preflight(
            FAKE_TRINO_URL="https://trino.example:8443",
            BASE_DOMAIN="example.dev",
            FAKE_BOOTSTRAP_RESULT="token",
        )
        self.assertEqual(out.returncode, 1)
        self.assertIn("did not add", out.stderr)

    def test_the_bootstrap_writes_the_in_cluster_key(self):
        script = BOOTSTRAP_SCRIPT.read_text()
        self.assertIn(
            '--from-literal=tokenEndpointInCluster="http://keycloak.${NAMESPACE}.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token"',
            script,
        )

    def test_step_airflow_runs_the_preflight_before_the_helm_upgrade(self):
        text = MAKEFILE.read_text()
        block = text[text.index("step-airflow:"):]
        lines = block.splitlines()
        end = next(i for i, line in enumerate(lines[1:], start=1) if line.startswith("step-"))
        target = "\n".join(lines[:end])
        preflight_at = target.find("identity-contract-preflight.sh")
        helm_at = target.find("helm upgrade --install airflow")
        self.assertGreaterEqual(preflight_at, 0, "step-airflow must run the identity preflight")
        self.assertGreaterEqual(helm_at, 0, "step-airflow must upgrade Airflow")
        self.assertLess(preflight_at, helm_at, "the ConfigMap must be repaired before the upgrade")
        self.assertIn(
            "@NAMESPACE=$(NAMESPACE) BASE_DOMAIN=$(BASE_DOMAIN) bash scripts/identity-contract-preflight.sh",
            target,
        )

    def test_a_missing_key_without_a_base_domain_fails(self):
        out = self.run_preflight(
            FAKE_TOKEN_ENDPOINT_IN_CLUSTER="http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token",
            FAKE_TRINO_URL="https://trino.example:8443",
            BASE_DOMAIN="",
        )
        self.assertEqual(out.returncode, 1)
        self.assertIn("identity-bootstrap.sh", out.stderr)
        self.assertFalse(self.marker.exists())


if __name__ == "__main__":
    unittest.main()
