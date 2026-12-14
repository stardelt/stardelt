"""Tests for the issuer URL rule shared by the realm scripts (stardelt/stardelt#3630).

Standard library only, like the other tests here: `python3 -m unittest discover -s scripts/tests -v`
runs them in CI. No cluster is touched: the helper is sourced by absolute path and the script
test puts a failing `kubectl` shim first on PATH.
"""
import os
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
HELPER = Path(__file__).resolve().parents[1] / "lib" / "issuer-url.sh"
SCRIPT = REPO / "scripts" / "keycloak-sync-principal.sh"

ACCEPTED = [
    "https://id.example.com/realms/stardelt",
    "https://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt",
    "http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt",
    "http://keycloak.stardelt.svc.cluster.local./realms/stardelt",
    "http://localhost:8080/realms/stardelt",
    "http://127.0.0.1:8080/realms/stardelt",
    "http://[::1]:8080/realms/stardelt",
]

REFUSED = [
    "http://id.example.com/realms/stardelt",
    "http://keycloak.stardelt.svc.cluster.local.evil.example/realms/stardelt",
    "http://keycloak.stardelt.svc.cluster.local@evil.example/realms/stardelt",
    "ftp://keycloak.stardelt.svc.cluster.local/realms/stardelt",
    "",
]

KUBECTL = """#!/usr/bin/env bash
exit 1
"""


class IssuerUrlTest(unittest.TestCase):
    def check(self, url):
        return subprocess.run(
            ["bash", "-c", '. "$1"; issuer_is_https_or_cluster_url "$2"', "--", str(HELPER), url],
            capture_output=True,
            text=True,
            timeout=30,
        ).returncode

    def test_https_and_cluster_loopback_http_are_accepted(self):
        for url in ACCEPTED:
            with self.subTest(url=url):
                self.assertEqual(self.check(url), 0, f"expected accepted: {url}")

    def test_public_http_and_malformed_urls_are_refused(self):
        for url in REFUSED:
            with self.subTest(url=url):
                self.assertNotEqual(self.check(url), 0, f"expected refused: {url}")

    def test_keycloak_sync_principal_refuses_public_http_issuer(self):
        with tempfile.TemporaryDirectory() as tmp:
            stub = Path(tmp) / "kubectl"
            stub.write_text(KUBECTL)
            stub.chmod(stub.stat().st_mode | stat.S_IXUSR)
            env = dict(
                os.environ,
                PATH=f"{tmp}{os.pathsep}{os.environ['PATH']}",
                KIND="service",
                NAME="probe",
                ISSUER_URL="http://id.example.com/realms/stardelt",
            )
            result = subprocess.run(
                ["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("refusing issuer", result.stderr)


if __name__ == "__main__":
    unittest.main()
