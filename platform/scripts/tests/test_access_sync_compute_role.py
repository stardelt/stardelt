"""The compute-namespace half of access-sync (#3352, follow-up of #3081 slice 3).

The compute Role reads one thing — a Spark driver ServiceAccount's uid — and the
`make access-sync` target creates the compute namespace before applying
`manifests/access-sync.yaml`, so a fresh install no longer fails at its access-sync step.
"""

import pathlib
import re
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MANIFEST = REPO_ROOT / "manifests" / "access-sync.yaml"
MAKEFILE = REPO_ROOT / "Makefile"


class AccessSyncComputeRole(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.docs = [d for d in yaml.safe_load_all(MANIFEST.read_text()) if d]

    def test_the_compute_role_only_reads_service_accounts(self):
        roles = [
            d
            for d in self.docs
            if d.get("kind") == "Role"
            and (d.get("metadata") or {}).get("namespace") == "stardelt-compute"
        ]
        self.assertEqual(len(roles), 1)
        self.assertEqual(
            roles[0]["rules"],
            [{"apiGroups": [""], "resources": ["serviceaccounts"], "verbs": ["get"]}],
        )

    def test_the_compute_binding_names_the_platform_service_account(self):
        bindings = [
            d
            for d in self.docs
            if d.get("kind") == "RoleBinding"
            and (d.get("metadata") or {}).get("namespace") == "stardelt-compute"
        ]
        self.assertEqual(len(bindings), 1)
        self.assertEqual(
            bindings[0]["subjects"],
            [{"kind": "ServiceAccount", "name": "access-sync", "namespace": "stardelt"}],
        )

    def test_make_access_sync_creates_the_namespace_first(self):
        makefile = MAKEFILE.read_text()
        target = re.search(r"(?ms)^access-sync:.*?(?=^\S)", makefile)
        self.assertIsNotNone(target, "the access-sync: target must exist")
        text = target.group(0)
        first = text.find("kubectl apply -f manifests/spark-compute-namespace.yaml")
        second = text.find("kubectl apply -f manifests/access-sync.yaml")
        self.assertNotEqual(first, -1, "make access-sync must apply the compute namespace")
        self.assertNotEqual(second, -1, "make access-sync must apply access-sync.yaml")
        self.assertLess(first, second, "the namespace must come first")
