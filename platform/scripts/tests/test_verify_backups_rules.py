"""The Superset/Airflow rows of scripts/verify-backups-all.sh after #3644.

#3644 moves both metadata databases to CloudNative-PG and deletes the bundled
StatefulSets. The two new PVCs must map to their CNPG Clusters and the retained
pre-slice PVCs must be accepted; otherwise `make upgrade` fails at `step-verify`.
No cluster is touched: `kubectl` is a shell shim serving canned JSON.
"""
import json
import os
import re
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
verb="${1-}"
case "$verb" in
  get)
    case "${2-}" in
      pvc) cat "$FAKE_DIR/pvc.json" ;;
      clusters.postgresql.cnpg.io) cat "$FAKE_DIR/clusters.json" ;;
      cronjob) cat "$FAKE_DIR/cronjob.json" ;;
      scheduledbackup) cat "$FAKE_DIR/scheduledbackup.json" ;;
      objectstore) cat "$FAKE_DIR/objectstore.json" ;;
      backups.postgresql.cnpg.io) cat "$FAKE_DIR/backups.json" ;;
      *) exit 1 ;;
    esac
    ;;
  run)
    echo "$2" >> "$FAKE_DIR/run-names"
    ;;
  wait)
    exit "${FAKE_WAIT_EXIT:-0}"
    ;;
  logs)
    if [ -n "${FAKE_LOGS:-}" ]; then
      cat "$FAKE_LOGS"
    else
      now="$(date -u +%s)"
      printf 'NOW %s\\n' "$now"
      printf 'SOURCE pgdump/superset %s pgdump/superset/dump.sql.gz\\n' "$now"
      printf 'SOURCE pgdump/airflow %s pgdump/airflow/dump.sql.gz\\n' "$now"
    fi
    ;;
  describe)
    echo "Events:"
    ;;
  delete)
    echo "$3" >> "$FAKE_DIR/deleted"
    ;;
esac
exit 0
"""


def recent():
    return (datetime.now(timezone.utc) - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")


class SupersetAirflowRules(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shim = self.dir / "kubectl"
        shim.write_text(SHIM, encoding="utf-8")
        shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
        names = ["data-superset-postgresql-0", "data-airflow-postgresql-0",
                 "superset-pg-1", "airflow-pg-1"]
        self.write_json("pvc.json", {"items": [{"metadata": {"name": name}} for name in names]})
        apps = ["superset", "airflow"]
        self.write_json("clusters.json", {"items": [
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
        ]})
        self.write_json("cronjob.json", {"items": [
            {"metadata": {"name": f"{app}-pg-dump"}, "status": {}}
            for app in apps
        ]})
        self.write_json("scheduledbackup.json", {"items": [
            {"metadata": {"name": f"{app}-pg-daily"}} for app in apps
        ]})
        self.write_json("objectstore.json", {"items": [
            {"metadata": {"name": f"{app}-pg-backups"},
             "spec": {"configuration": {"destinationPath": f"s3://backups/{app}-pg"}}}
            for app in apps
        ]})
        self.write_json("backups.json", {"items": []})

    def write_json(self, name, value):
        (self.dir / name).write_text(json.dumps(value), encoding="utf-8")

    def edit_json(self, name, change):
        path = self.dir / name
        value = json.loads(path.read_text(encoding="utf-8"))
        change(value)
        path.write_text(json.dumps(value), encoding="utf-8")

    def run_script(self):
        env = dict(os.environ, PATH=f"{self.dir}:{os.environ['PATH']}", NAMESPACE="stardelt",
                   FAKE_DIR=str(self.dir))
        return subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60)

    def test_superset_and_airflow_pvcs_are_mapped(self):
        done = self.run_script()
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        rows = {}
        for line in done.stdout.splitlines():
            fields = [field.strip() for field in line.split("|")]
            if len(fields) == 4:
                rows[fields[0]] = fields
        for pvc in ("data-superset-postgresql-0", "data-airflow-postgresql-0"):
            self.assertEqual(rows[pvc][1], "accepted (#3275)", pvc)
            self.assertEqual(rows[pvc][3], "ACCEPTED", pvc)
        for app in ("superset", "airflow"):
            row = rows[f"{app}-pg-1"]
            self.assertEqual(row[1], f"CNPG {app}-pg: WAL + {app}-pg-daily", app)
            self.assertEqual(row[3], "PASS", app)
        for app in ("superset", "airflow"):
            row = rows[f"pgdump/{app}"]
            self.assertEqual(row[1], f"CronJob {app}-pg-dump → s3://backups/pgdump/{app}/", app)
            self.assertEqual(row[3], "PASS", app)

    def test_real_rules_have_no_pgdump_pvc_and_keep_the_two_accepted_rows(self):
        text = SCRIPT.read_text(encoding="utf-8")
        block = re.search(r"RULES=\(\n(.*?)\n\)", text, re.S)
        self.assertIsNotNone(block, "RULES block not found")
        rules = block.group(1)
        self.assertNotIn("|pgdump|", rules)
        self.assertIn("'data-airflow-postgresql-0|accepted|#3275|", rules)
        self.assertIn("'data-superset-postgresql-0|accepted|#3275|", rules)
        apps = re.search(r"^PGDUMP_APPS=\((.*)\)$", text, re.M)
        self.assertIsNotNone(apps, "PGDUMP_APPS not defined")
        self.assertIn('"superset"', apps.group(1))
        self.assertIn('"airflow"', apps.group(1))

    def test_an_unmapped_pvc_fails_and_names_it(self):
        self.edit_json("pvc.json", lambda value: value["items"].append(
            {"metadata": {"name": "unmapped-pvc"}}))
        done = self.run_script()
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("unmapped-pvc", done.stdout)
        self.assertIn("no backup mechanism is mapped", done.stderr)

    def test_a_missing_object_store_fails(self):
        self.edit_json("objectstore.json", lambda value: value.update(
            items=[item for item in value["items"]
                   if item["metadata"]["name"] != "superset-pg-backups"]))
        done = self.run_script()
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn(
            "Cluster superset-pg names ObjectStore superset-pg-backups, which does not exist",
            done.stderr,
        )

    def test_a_missing_scheduledbackup_fails(self):
        self.edit_json("scheduledbackup.json", lambda value: value.update(
            items=[item for item in value["items"]
                   if item["metadata"]["name"] != "airflow-pg-daily"]))
        done = self.run_script()
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assertIn("no ScheduledBackup airflow-pg-daily", done.stderr)


if __name__ == "__main__":
    unittest.main()
