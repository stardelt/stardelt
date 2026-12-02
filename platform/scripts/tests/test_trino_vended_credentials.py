"""Every copy of the `warehouse` catalog asks the catalog for vended credentials (#494)."""
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
PROPERTY = "iceberg.rest-catalog.vended-credentials-enabled="
COPIES = [
    "helm-values/trino.yaml",
    "helm-values/trino-identity.yaml",
    "helm-values/catalog.properties.tmpl",
    "chart/values.yaml",
]


class VendedCredentials(unittest.TestCase):
    def test_every_catalog_copy_enables_vended_credentials(self):
        for relative in COPIES:
            text = (REPO / relative).read_text(encoding="utf-8")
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
