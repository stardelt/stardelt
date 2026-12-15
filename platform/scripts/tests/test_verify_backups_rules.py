"""The Superset/Airflow rows of scripts/verify-backups-all.sh after #3644.

#3644 moves both metadata databases to CloudNative-PG and deletes the bundled
StatefulSets. The two new PVCs must map to their CNPG Clusters and the retained
pre-slice PVCs must be accepted; otherwise `make upgrade` fails at `step-verify`.
No cluster is touched: `kubectl` is a shell shim serving canned JSON.
"""
import json
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "verify-backups-all.sh"

SHIM = """#!/usr/bin/env bash
set -u
shift 2
[ "${1-}" = get ] || exit 1
case "${2-}" in
  pvc) cat "$FAKE_DIR/pvc.json" ;;
  clusters.postgresql.cnpg.io) cat "$FAKE_DIR/clusters.json" ;;
  cronjob) cat "$FAKE_DIR/cronjob.json" ;;
  scheduledbackup) cat "$FAKE_DIR/scheduledbackup.json" ;;
  objectstore) cat "$FAKE_DIR/objectstore.json" ;;
  backups.postgresql.cnpg.io) cat "$FAKE_DIR/backups.json" ;;
  *) exit 1 ;;
esac
"""


def recent():
    return (datetime.now(timezone.utc) - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")


class SupersetAirflowRules(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shim = self.dir / "kubectl"
        shim.write_text(SHIM)
        shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
        names = ["data-superset-postgresql-0", "data-airflow-postgresql-0",
                 "superset-pg-1", "airflow-pg-1"]
        (self.dir / "pvc.json").write_text(
            json.dumps({"items": [{"metadata": {"name": name}} for name in names]})
        )
        apps = ["superset", "airflow"]
        (self.dir / "clusters.json").write_text(json.dumps({"items": [
            {
                "metadata": {"name": f"{app}-pg"},
                "spec": {"plugins": [{
                    "enabled": True,
                    "isWALArchiver": True,
                    "name": "barman-cloud.cloudnative-pg.io",
                    "parameters": {"barmanObjectName": f"{app}-pg-backups"},
                }]},
                "status": {
                    "lastSuccessfulBackup": "",
                    "conditions": [{"type": "LastBackupSucceeded", "status": "True",
                                    "lastTransitionTime": recent()}],
                },
            }
            for app in apps
        ]}))
        (self.dir / "cronjob.json").write_text(json.dumps({"items": []}))
        (self.dir / "scheduledbackup.json").write_text(json.dumps({"items": [
            {"metadata": {"name": f"{app}-pg-daily"}} for app in apps
        ]}))
        (self.dir / "objectstore.json").write_text(json.dumps({"items": [
            {"metadata": {"name": f"{app}-pg-backups"},
             "spec": {"configuration": {"destinationPath": f"s3://backups/{app}-pg"}}}
            for app in apps
        ]}))
        (self.dir / "backups.json").write_text(json.dumps({"items": []}))

    def test_superset_and_airflow_pvcs_are_mapped(self):
        env = dict(os.environ, PATH=f"{self.dir}:{os.environ['PATH']}", NAMESPACE="stardelt",
                   FAKE_DIR=str(self.dir))
        done = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("superset-pg-1", done.stdout)
        self.assertIn("airflow-pg-1", done.stdout)
        self.assertIn("CNPG superset-pg", done.stdout)
        self.assertIn("CNPG airflow-pg", done.stdout)
        self.assertIn("accepted (#3275)", done.stdout)
        self.assertNotIn("no backup mechanism is mapped", done.stderr)


if __name__ == "__main__":
    unittest.main()
