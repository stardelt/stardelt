"""`make uninstall` removes every cluster-scoped object the platform creates (stardelt#2510).

`kubectl delete -f manifests/...` and `helm uninstall` only remove what those files name, and
two of the Spark guards (`spark-cluster-*`) exist only in the operator's code. This test reads
the two sources of truth — the Spark guard definitions in `operator/crates/stardelt-operator/src/spark.rs`, the
cluster-scoped kinds in `platform/manifests/spark-*.yaml` — and fails when
`scripts/remove-cluster-objects.sh` stops naming one of them.
"""

import re
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "remove-cluster-objects.sh"
SPARK_RS = REPO.parent / "operator" / "crates" / "stardelt-operator" / "src" / "spark.rs"
PREFIX = "nova-agent-token-reviewer-"


def cluster_objects_in_manifest(path: Path):
    """(kind, name) for every cluster-scoped Kubernetes object in one YAML file."""
    for doc in re.split(r"(?m)^---\s*$", path.read_text()):
        kind = re.search(r"(?m)^kind: (\w+)$", doc)
        name = re.search(r"(?m)^  name: ([\w.-]+)$", doc)
        if kind and name and kind.group(1) in {
            "ValidatingAdmissionPolicy",
            "ValidatingAdmissionPolicyBinding",
            "ClusterRole",
            "ClusterRoleBinding",
        }:
            yield kind.group(1), name.group(1)


class ClusterObjectsTest(unittest.TestCase):
    def setUp(self):
        self.script = SCRIPT.read_text()
        self.makefile = (REPO / "Makefile").read_text()

    def test_every_spark_guard_the_operator_defines_is_named(self):
        guards = set(
            re.findall(r'pub const \w+_GUARD: &str = "(spark-[^"]+)";', SPARK_RS.read_text())
        )
        self.assertGreaterEqual(len(guards), 6, guards)
        missing = sorted(g for g in guards if g not in self.script)
        self.assertEqual(missing, [], f"remove-cluster-objects.sh does not name {missing}")

    def test_every_cluster_object_a_manifest_writes_is_named(self):
        missing = []
        for path in sorted((REPO / "manifests").glob("spark-*.yaml")):
            for _kind, name in cluster_objects_in_manifest(path):
                # A compute-namespace binding (#1112) is removed as "$p-$NAMESPACE-compute".
                if name.endswith("-stardelt-compute"):
                    policy = name.removesuffix("-stardelt-compute")
                    if policy in self.script and '"$p-$NAMESPACE-compute"' in self.script:
                        continue
                if name not in self.script:
                    missing.append(name)
        self.assertEqual(missing, [], f"remove-cluster-objects.sh does not name {missing}")

    def test_the_token_reviewer_pair_is_removed_per_namespace(self):
        self.assertIn(PREFIX + "$NAMESPACE", self.script)

    def test_the_compute_namespace_is_removed(self):
        self.assertIn("remove namespace", self.script)
        self.assertIn('"$NAMESPACE-compute"', self.script)

    def test_make_uninstall_runs_the_script(self):
        target = re.search(r"(?ms)^uninstall:.*?(?=^\S)", self.makefile)
        self.assertIsNotNone(target, "no uninstall target in platform/Makefile")
        self.assertIn("scripts/remove-cluster-objects.sh", target.group(0))

    def test_chart_install_takes_ownership_of_existing_cluster_objects(self):
        # The flag must be on the command helm runs, not in a comment: `make -n` prints `@#`
        # recipe lines, and a trailing `\` joins two physical lines into one command (#2653).
        target = re.search(r"(?ms)^chart-install:.*?(?=^\S)", self.makefile)
        self.assertIsNotNone(target, "no chart-install target in platform/Makefile")
        commands, current = [], ""
        for line in target.group(0).splitlines()[1:]:
            line = line.strip().lstrip("@")
            if line.startswith("#"):
                continue
            current = (current + " " + line.removesuffix("\\")).strip()
            if not line.endswith("\\"):
                commands.append(current)
                current = ""
        helm = [c for c in commands if c.startswith("helm upgrade --install stardelt chart")]
        self.assertEqual(len(helm), 1, f"chart-install runs {len(helm)} umbrella chart upgrades")
        self.assertIn("--take-ownership", helm[0])
        self.assertIn("--create-namespace", helm[0])


if __name__ == "__main__":
    unittest.main()
