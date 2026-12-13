"""`make trino` refuses to render an identity ConfigMap without `tokenEndpoint` (platform#1093)."""

import os
import pathlib
import subprocess
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "identity-contract-preflight.sh"
BOOTSTRAP_SCRIPT = REPO_ROOT / "scripts" / "identity-bootstrap.sh"
MAKEFILE = REPO_ROOT / "Makefile"

KUBECTL = """#!/usr/bin/env bash
if [ "$1" = "-n" ]; then shift 2; fi
if [ "$1" != "get" ]; then echo "unexpected: $*" >&2; exit 2; fi
if [ "${FAKE_CM_PRESENT:-1}" != 1 ]; then
  echo 'Error from server (NotFound): configmaps "stardelt-identity" not found' >&2
  exit 1
fi
tok="${FAKE_TOKEN_ENDPOINT:-}"
incl="${FAKE_TOKEN_ENDPOINT_IN_CLUSTER:-}"
if [ -n "${FAKE_BOOTSTRAP_MARKER:-}" ] && [ -f "${FAKE_BOOTSTRAP_MARKER}" ]; then
  tok="https://id.example/realms/stardelt/protocol/openid-connect/token"
  incl="http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token"
fi
case "$*" in
  *jsonpath=*tokenEndpointInCluster*) printf '%s' "$incl" ;;
  *jsonpath=*tokenEndpoint*) printf '%s' "$tok" ;;
  *jsonpath=*trinoUrl*) printf '%s' "${FAKE_TRINO_URL:-}" ;;
esac
exit 0
"""

BOOTSTRAP = """#!/usr/bin/env bash
touch "${FAKE_BOOTSTRAP_MARKER:?}"
"""


class IdentityContractPreflightTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = pathlib.Path(self.tmp.name)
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
            }
        )
        base.update(env)
        return subprocess.run(
            ["bash", str(SCRIPT)], cwd=REPO_ROOT, env=base, capture_output=True, text=True
        )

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

    def test_a_missing_key_is_repaired_by_the_bootstrap(self):
        out = self.run_preflight(FAKE_TRINO_URL="https://trino.example:8443", BASE_DOMAIN="example.dev")
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("running", out.stdout)
        self.assertIn("repaired", out.stdout)
        self.assertTrue(self.marker.exists())

    def test_a_missing_in_cluster_key_is_repaired_by_the_bootstrap(self):
        out = self.run_preflight(
            FAKE_TOKEN_ENDPOINT="https://id.example/token",
            FAKE_TRINO_URL="https://trino.example:8443",
            BASE_DOMAIN="example.dev",
        )
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("running", out.stdout)
        self.assertIn("repaired", out.stdout)
        self.assertTrue(self.marker.exists())

    def test_the_bootstrap_writes_the_in_cluster_key(self):
        script = BOOTSTRAP_SCRIPT.read_text()
        self.assertIn("--from-literal=tokenEndpointInCluster=", script)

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
