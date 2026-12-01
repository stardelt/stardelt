"""The periodic Superset convergence also converges Nova's service user (#2604 row 4).

The install's init Job runs `superset-nova-user.py` once; a Trino dataset created after the
install (a demo, a later pipeline) got no `datasource_access` for `stardelt-nova`, and Nova's
dashboard export then held 0 datasets. The five-minute CronJob runs both scripts.
"""
import unittest
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
MANIFEST = REPO / "manifests" / "superset-group-roles.yaml"


def sync_container():
    with MANIFEST.open() as handle:
        for document in yaml.safe_load_all(handle):
            if document and document.get("kind") == "CronJob":
                return document["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]
    raise AssertionError("CronJob not found in superset-group-roles.yaml")


class SupersetNovaConvergenceTest(unittest.TestCase):
    def test_the_cronjob_runs_nova_s_service_user_before_the_group_roles(self):
        command = sync_container()["command"]
        self.assertEqual(command[:2], ["sh", "-c"])
        script = command[2]
        self.assertIn("superset-nova-user.py", script)
        self.assertLess(
            script.index("superset-nova-user.py"), script.index("superset-group-roles.py")
        )

    def test_the_cronjob_reads_nova_s_password_from_the_superset_nova_secret(self):
        env = {entry["name"]: entry for entry in sync_container().get("env", [])}
        self.assertEqual(
            env["STARDELT_SUPERSET_NOVA_PASSWORD"]["valueFrom"],
            {"secretKeyRef": {"name": "superset-nova", "key": "password", "optional": True}},
        )


if __name__ == "__main__":
    unittest.main()
