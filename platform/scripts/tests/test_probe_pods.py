"""Tests for scripts/probe-pod-spec.py and the probe pods that use it (platform#1656).

The namespace enforces `restricted` (#1362); a probe without a non-root UID, RuntimeDefault
seccomp, no privilege escalation and `capabilities.drop: ["ALL"]` is refused. These tests pin
the Pod document the helper prints and the fact that every `kubectl run` in the rewired
scripts builds its pod from it. No cluster is needed.
"""

import json
import os
import re
import subprocess
import sys
import unittest

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
HELPER = os.path.join(ROOT, "scripts", "probe-pod-spec.py")
PINNED = "curlimages/curl:8.11.1@sha256:c1fe1679c34d9784c1b0d1e5f62ac0a79fca01fb6377cdd33e90473c6f9f9a69"

# A later ticket adds the remaining scripts; this list is the contract for now.
REWIRED = (
    "scripts/verify-metrics.sh",
    "scripts/verify-seaweedfs-ports.sh",
    "scripts/verify-catalog-permissions.sh",
    "scripts/verify-trino-tls.sh",
    "scripts/verify-spark-cluster.sh",
    "scripts/verify-backups.sh",
    "scripts/bridge-latency.sh",
    "scripts/bridge-replay.sh",
    "scripts/catalog-authz-bootstrap.sh",
)

# The bucket scripts write their pod as a heredoc, so they cannot use
# `kubectl run --overrides`; test_bucket_pods_declare_the_floor pins their spec.
BUCKETS = (
    "scripts/create-backup-bucket.sh",
    "scripts/create-notebooks-bucket.sh",
    "scripts/create-volumes-bucket.sh",
    "scripts/seed-public-demo-volume.sh",
)

# The pod guard applies probe pods as a driver ServiceAccount: `restricted` must admit each
# probe, so the ValidatingAdmissionPolicy is the actor that refuses it (#1404).
GUARD = "scripts/verify-spark-pod-guard.sh"
EXECUTOR_FIXTURE = "scripts/fixtures/spark-executor-pod.yaml"

# The Spark checks start a client pod from the notebook image in the platform namespace
# (#1397): a heredoc like the buckets, one Pod document each.
CLIENTS = (
    "scripts/verify-spark-cluster-read.sh",
    "scripts/verify-spark-cluster-write.sh",
    "scripts/verify-spark-demo-query.sh",
    "scripts/verify-spark-demo-security.sh",
    "scripts/verify-spark-no-platform-key.sh",
)


def run(args, stdin=None):
    return subprocess.run(
        [sys.executable, HELPER] + list(args),
        input=stdin, capture_output=True, text=True, cwd=ROOT,
    )


class ProbePodSpecTest(unittest.TestCase):
    def test_generate_prints_the_restricted_floor(self):
        result = run(["--name", "metrics-scrape-probe", "--image", PINNED,
                      "--command", "sleep 600", "--label", "app.kubernetes.io/name=prometheus"])
        self.assertEqual(result.returncode, 0, result.stderr)
        pod = json.loads(result.stdout)
        spec = pod["spec"]
        self.assertEqual((pod["kind"], pod["metadata"]["name"]), ("Pod", "metrics-scrape-probe"))
        self.assertEqual(pod["metadata"]["labels"], {"app.kubernetes.io/name": "prometheus"})
        self.assertFalse(spec["automountServiceAccountToken"])
        self.assertEqual(spec["restartPolicy"], "Never")
        self.assertIs(spec["securityContext"]["runAsNonRoot"], True)
        self.assertEqual(spec["securityContext"]["runAsUser"], 65534)
        self.assertEqual(spec["securityContext"]["runAsGroup"], 65534)
        self.assertEqual(spec["securityContext"]["seccompProfile"], {"type": "RuntimeDefault"})
        container = spec["containers"][0]
        self.assertEqual(container["image"], PINNED)
        self.assertEqual(container["command"], ["sh", "-c", "exec sleep 600"])
        self.assertIs(container["securityContext"]["allowPrivilegeEscalation"], False)
        self.assertEqual(container["securityContext"]["capabilities"]["drop"], ["ALL"])

    def test_a_floating_tag_is_refused(self):
        result = run(["--name", "p", "--image", "busybox:1.36", "--command", "sleep 1"])
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertIn("probe-pod-spec: busybox:1.36 is a floating tag", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_merge_keeps_what_the_caller_set(self):
        document = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "s3ls"},
            "spec": {
                "securityContext": {"runAsUser": 185},
                "containers": [{
                    "name": "s3ls",
                    "image": PINNED,
                    "command": ["sh", "-ec", "aws s3 ls"],
                    "env": [{"name": "HOME", "value": "/tmp"}],
                }],
            },
        }
        result = run(["--merge"], stdin=json.dumps(document))
        self.assertEqual(result.returncode, 0, result.stderr)
        pod = json.loads(result.stdout)
        spec = pod["spec"]
        self.assertEqual(spec["securityContext"]["runAsUser"], 185)
        self.assertIs(spec["securityContext"]["runAsNonRoot"], True)
        self.assertEqual(spec["securityContext"]["seccompProfile"], {"type": "RuntimeDefault"})
        self.assertFalse(spec["automountServiceAccountToken"])
        container = spec["containers"][0]
        self.assertEqual(container["command"], ["sh", "-ec", "aws s3 ls"])
        self.assertEqual(container["env"], [{"name": "HOME", "value": "/tmp"}])
        self.assertIs(container["securityContext"]["allowPrivilegeEscalation"], False)
        self.assertEqual(container["securityContext"]["capabilities"]["drop"], ["ALL"])

    def test_every_probe_pod_is_built_by_the_helper(self):
        problems = []
        for relative in REWIRED:
            with open(os.path.join(ROOT, relative), encoding="utf-8") as handle:
                text = handle.read()
            # A trailing `\` continues the command; the flags may be on the next line. A `kubectl`
            # that is not creating a pod (`get`, `exec`, …) never has ` run ` before a shell
            # operator, so `|;&` in between keeps it out.
            text = text.replace("\\\n", " ")
            # The merge may be captured once into a variable, guarded so that a refused merge
            # stops the script instead of passing an empty `--overrides` (#212). Such a variable
            # is a reference to the helper, exactly like an inline substitution is.
            merged = set(re.findall(r'(?:^|\n)\s*(?:if ! )?(\w+)="?\$\([^)]*probe-pod-spec\.py', text))
            for number, line in enumerate(text.splitlines(), start=1):
                if not re.search(r"\bkubectl\b[^\n|;&]*\srun\s", line):
                    continue
                if "--overrides" not in line:
                    problems.append("%s:%d %s is missing --overrides" % (relative, number, line.strip()))
                if "probe-pod-spec.py" in line:
                    continue
                if any(re.search(r"\$[{]?%s\b" % re.escape(name), line) for name in merged):
                    continue
                problems.append("%s:%d %s is missing probe-pod-spec.py" % (relative, number, line.strip()))
        self.assertEqual(problems, [], "\n".join(problems))

    def test_bucket_pods_declare_the_floor(self):
        for relative in BUCKETS:
            with open(os.path.join(ROOT, relative), encoding="utf-8") as handle:
                text = handle.read()
            match = re.search(r"<<YAML\n(.*?)\nYAML\n", text, re.S)
            self.assertIsNotNone(match, "%s: no Pod heredoc found" % relative)
            pod = yaml.safe_load(match.group(1))
            spec = pod["spec"]
            self.assertEqual(spec.get("restartPolicy"), "Never", relative)
            self.assertIs(spec.get("automountServiceAccountToken"), False, relative)
            self.assertEqual(spec.get("securityContext"), {
                "runAsNonRoot": True,
                "runAsUser": 65534,
                "runAsGroup": 65534,
                "seccompProfile": {"type": "RuntimeDefault"},
            }, relative)
            self.assertEqual(spec["containers"][0].get("securityContext"), {
                "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]},
            }, relative)
            home = [env for env in spec["containers"][0].get("env") or []
                    if env.get("name") == "HOME"]
            self.assertEqual(home, [{"name": "HOME", "value": "/tmp"}], relative)

    def test_guard_probe_pods_declare_the_floor(self):
        with open(os.path.join(ROOT, GUARD), encoding="utf-8") as handle:
            text = handle.read()
        blocks = re.findall(r"kind: Pod\n(.*?)\nEOF\n", text, re.S)
        self.assertEqual(len(blocks), 3, "the guard no longer applies 3 probe pods")
        for number, block in enumerate(blocks, start=1):
            document = re.sub(r"\$\{[A-Za-z_]+\}", "x", block)
            spec = yaml.safe_load("kind: Pod\n" + document)["spec"]
            self.assertEqual(spec.get("securityContext"), {
                "runAsNonRoot": True,
                "runAsUser": 185,
                "fsGroup": 185,
                "seccompProfile": {"type": "RuntimeDefault"},
            }, "probe %d" % number)
            self.assertEqual(spec["containers"][0].get("securityContext"), {
                "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]},
            }, "probe %d" % number)

    def test_executor_fixture_declares_the_floor(self):
        with open(os.path.join(ROOT, EXECUTOR_FIXTURE), encoding="utf-8") as handle:
            spec = yaml.safe_load(handle.read())["spec"]
        self.assertEqual(spec.get("securityContext"), {
            "runAsNonRoot": True,
            "runAsUser": 185,
            "fsGroup": 185,
            "seccompProfile": {"type": "RuntimeDefault"},
        })
        self.assertEqual(spec["containers"][0].get("securityContext"), {
            "allowPrivilegeEscalation": False,
            "capabilities": {"drop": ["ALL"]},
        })

    def test_spark_client_pods_declare_the_floor(self):
        for relative in CLIENTS:
            with open(os.path.join(ROOT, relative), encoding="utf-8") as handle:
                text = handle.read()
            match = re.search(r"<<EOF\n(.*?)\nEOF\n", text, re.S)
            self.assertIsNotNone(match, "%s: no Pod heredoc found" % relative)
            # The shell fills `${…}`/`$NAME`; a bare flow mapping such as
            # `secretKeyRef: { name: ${POD}-token }` is not YAML until it is.
            document = re.sub(r"\$\{[A-Za-z_]+\}|\$[A-Za-z_]+", "x", match.group(1))
            pod = yaml.safe_load(document)
            self.assertEqual(pod.get("kind"), "Pod", relative)
            spec = pod["spec"]
            self.assertEqual(spec.get("restartPolicy"), "Never", relative)
            self.assertEqual(spec.get("securityContext"), {
                "runAsNonRoot": True,
                "runAsUser": 1000,
                "runAsGroup": 1000,
                "seccompProfile": {"type": "RuntimeDefault"},
            }, relative)
            self.assertEqual(spec["containers"][0].get("securityContext"), {
                "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]},
            }, relative)


if __name__ == "__main__":
    unittest.main()
