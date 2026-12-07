"""Nova's pod-label admission policy is written by the platform (#3057)."""

import pathlib
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MANIFEST = REPO_ROOT / "manifests" / "nova-deployment.yaml"
CHART = REPO_ROOT / "chart" / "templates" / "nova.yaml"
SCRIPT = REPO_ROOT / "scripts" / "remove-cluster-objects.sh"

PODS_POLICY = "nova-pod-label-pods"
RS_POLICY = "nova-pod-label-replicasets"


def _by_identity(path):
    docs = [d for d in yaml.safe_load_all(path.read_text()) if d]
    return {(d["kind"], d["metadata"]["name"]): d for d in docs}


class NovaPodLabelPolicyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.objects = _by_identity(MANIFEST)
        cls.chart_text = CHART.read_text()
        cls.script_text = SCRIPT.read_text()

    def _policy(self, name):
        return self.objects[("ValidatingAdmissionPolicy", name)]["spec"]

    def _binding(self, name):
        return self.objects[("ValidatingAdmissionPolicyBinding", name)]["spec"]

    def test_policies_and_bindings_exist(self):
        for name in (PODS_POLICY, RS_POLICY):
            policy = self._policy(name)
            self.assertEqual(policy["failurePolicy"], "Fail")
            binding = self._binding(name)
            self.assertEqual(binding["policyName"], name)
            self.assertEqual(binding["validationActions"], ["Deny"])
            selector = binding["matchResources"]["namespaceSelector"]["matchLabels"]
            self.assertEqual(selector, {"kubernetes.io/metadata.name": "stardelt"})

    def test_pods_policy_matches_and_validations(self):
        spec = self._policy(PODS_POLICY)
        rule = spec["matchConstraints"]["resourceRules"][0]
        self.assertEqual(rule["apiGroups"], [""])
        self.assertEqual(rule["resources"], ["pods"])
        self.assertEqual(sorted(rule["operations"]), ["CREATE", "UPDATE"])
        exprs = [v["expression"] for v in spec["validations"]]
        joined = " ".join(exprs)
        self.assertIn("system:serviceaccount:kube-system:replicaset-controller", joined)
        self.assertIn("object.spec.serviceAccountName == 'nova'", joined)
        self.assertIn("^nova-[a-z0-9]+$", joined)

    def test_replicasets_policy_matches_and_validations(self):
        spec = self._policy(RS_POLICY)
        rule = spec["matchConstraints"]["resourceRules"][0]
        self.assertEqual(rule["apiGroups"], ["apps"])
        self.assertEqual(rule["resources"], ["replicasets"])
        exprs = [v["expression"] for v in spec["validations"]]
        joined = " ".join(exprs)
        self.assertIn("system:serviceaccount:kube-system:deployment-controller", joined)
        self.assertIn("r.name == 'nova'", joined)

    def test_expressions_appear_in_chart(self):
        expressions = []
        for name in (PODS_POLICY, RS_POLICY):
            spec = self._policy(name)
            for mc in spec.get("matchConditions", []):
                expressions.append(mc["expression"])
            for v in spec.get("validations", []):
                expressions.append(v["expression"])
        for expr in expressions:
            self.assertIn(expr, self.chart_text, f"expression not in chart: {expr}")
        self.assertEqual(len(expressions), self.chart_text.count("expression:"))
        self.assertEqual(self.chart_text.count("failurePolicy: Fail"), 2)
        self.assertIn("name: nova-pod-label-pods-{{ .Release.Namespace }}", self.chart_text)
        self.assertIn("name: nova-pod-label-replicasets-{{ .Release.Namespace }}", self.chart_text)
        self.assertEqual(self.chart_text.count("kubernetes.io/metadata.name: {{ .Release.Namespace }}"), 2)

    def test_remove_script_names_policies(self):
        self.assertIn("  nova-pod-label-pods\n", self.script_text)
        self.assertIn("  nova-pod-label-replicasets\n", self.script_text)

if __name__ == "__main__":
    unittest.main()
