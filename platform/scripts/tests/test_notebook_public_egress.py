"""Members' notebook pods reach the public internet unless `notebooks.publicEgress` is false.

The NetworkPolicy `notebook-public-egress` exists three times: `manifests/notebook-public-egress.yaml`
(the Makefile path, switched by `NOTEBOOK_PUBLIC_EGRESS`), the umbrella chart's template (switched by
`notebooks.publicEgress`) and the operator (`Lakehouse.spec.notebooks.publicEgress`). This test
renders the chart both ways and checks that the chart's object is the manifest's object.

Needs Helm and the sub-charts in `chart/charts/*.tgz` (`helm dependency update chart`); without
them the module skips itself, like test_pipeline_notebook_egress.py.
"""

import pathlib
import shutil
import subprocess
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
HELM = shutil.which("helm")
MANIFEST = REPO_ROOT / "manifests" / "notebook-public-egress.yaml"
NAME = "notebook-public-egress"


def missing_subcharts():
    with open(REPO_ROOT / "chart" / "Chart.yaml", encoding="utf-8") as handle:
        deps = yaml.safe_load(handle).get("dependencies") or []
    present = [p.name for p in (REPO_ROOT / "chart" / "charts").glob("*.tgz")]
    return [d["name"] for d in deps if not any(p.startswith(d["name"] + "-") for p in present)]


def policy_names(*settings):
    cmd = [HELM, "template", "stardelt", "chart", "-n", "stardelt", "--set", "jupyterhub.enabled=true", *settings]
    out = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True, check=True)
    docs = [d for d in yaml.safe_load_all(out.stdout) if d]
    return {d["metadata"]["name"]: d for d in docs if d.get("kind") == "NetworkPolicy"}


@unittest.skipIf(HELM is None, "helm is not installed")
@unittest.skipIf(HELM is not None and missing_subcharts(), "sub-charts not fetched")
class NotebookPublicEgressTest(unittest.TestCase):
    def test_the_default_renders_the_policy_and_it_is_the_manifest(self):
        rendered = policy_names()
        self.assertIn(NAME, rendered)
        manifest = yaml.safe_load(MANIFEST.read_text(encoding="utf-8"))
        self.assertEqual(rendered[NAME]["spec"], manifest["spec"])

    def test_public_egress_false_renders_no_policy(self):
        rendered = policy_names("--set", "notebooks.publicEgress=false")
        self.assertNotIn(NAME, rendered)
        # The notebook keeps its platform rules: the sub-chart's own policy is still there.
        self.assertIn("singleuser", rendered)


if __name__ == "__main__":
    unittest.main()
