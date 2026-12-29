"""Every copy of the `warehouse` catalog asks the catalog for vended credentials (#494)."""
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
PROPERTY = "iceberg.rest-catalog.vended-credentials-enabled="
COPIES = [
    REPO / "helm-values/trino.yaml",
    REPO / "helm-values/trino-identity.yaml",
    REPO / "helm-values/catalog.properties.tmpl",
    REPO / "chart/values.yaml",
    REPO.parent / "operator/crates/stardelt-operator/values/trino.yaml",
    REPO.parent / "operator/crates/stardelt-operator/values/trino-identity.yaml",
]


class VendedCredentials(unittest.TestCase):
    def test_every_catalog_copy_enables_vended_credentials(self):
        for relative in COPIES:
            text = relative.read_text(encoding="utf-8")
            self.assertIn(
                PROPERTY + "true",
                text,
                f"{relative} does not enable vended credentials",
            )
            self.assertNotIn(
                PROPERTY + "false",
                text,
                f"{relative} still disables vended credentials",
            )
