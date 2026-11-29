#!/usr/bin/env bash
# Nova's Kubernetes permissions must be the same whether the platform is installed from the
# manifests (`make install`), from the umbrella chart, or by the operator.
#
#   bash scripts/check-nova-rbac-parity.sh      # needs helm, python3 with PyYAML, and `helm dependency update chart`
#
# It collects every (apiGroup, resource, verb) that a Role grants to ServiceAccount `nova`
# through a RoleBinding, in manifests/nova-deployment.yaml, in the chart rendered with
# Airflow and the secret store switched on (the chart grants those Roles only then), and in
# the operator's `GRANTED` array (`../operator/crates/stardelt-operator/src/nova.rs`), and
# fails when the three sets differ. platform#473: the manifest could not patch Connections
# (the break-glass notice) and the chart could not list SqlWarehouses. stardelt/stardelt#2509:
# the operator builder granted fewer pairs than the platform paths and nothing compared it.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

python3 - <<'PY'
import re
import subprocess
import sys

import yaml


def grants(documents):
    roles = {}
    for doc in documents:
        if doc and doc.get("kind") == "Role":
            roles[doc["metadata"]["name"]] = doc.get("rules", [])
    pairs = set()
    for doc in documents:
        if not doc or doc.get("kind") != "RoleBinding":
            continue
        bound = [s for s in doc.get("subjects", []) if s.get("kind") == "ServiceAccount" and s.get("name") == "nova"]
        if not bound:
            continue
        for rule in roles.get(doc["roleRef"]["name"], []):
            for group in rule.get("apiGroups", []):
                for resource in rule.get("resources", []):
                    for verb in rule.get("verbs", []):
                        pairs.add((group or "core", resource, verb))
    return pairs


with open("manifests/nova-deployment.yaml", encoding="utf-8") as handle:
    manifest = grants(list(yaml.safe_load_all(handle)))
# The chart renders only with its sub-charts fetched (`make chart-deps`); a fresh worktree has
# none, and helm's own sentence is the useful half of the answer. UNVERIFIED (exit 3), never a
# traceback (#2574).
rendered = subprocess.run(
    [
        "helm", "template", "stardelt", "chart", "-n", "stardelt",
        "--show-only", "templates/nova.yaml",
        "--set", "nova.airflow.url=http://airflow:8080",
        "--set", "nova.secretStore.url=http://store:8200",
    ],
    check=False, capture_output=True, text=True,
)
if rendered.returncode != 0:
    lines = (rendered.stderr or rendered.stdout).strip().splitlines()
    print(
        "check-nova-rbac-parity: UNVERIFIED (the chart did not render — run 'make chart-deps'): %s"
        % (lines[-1] if lines else "helm template failed"),
        file=sys.stderr,
    )
    sys.exit(3)
chart = grants(list(yaml.safe_load_all(rendered.stdout)))

# The operator builds Nova's Roles itself for an operator install (provision.rs::ensure_nova).
# Its `GRANTED` array is the mirror the Rust test checks `roles()` against; reading it here is
# what makes a change to either side visible in CI, which the chart/manifest pair alone missed
# for two features (stardelt/stardelt#2509).
OPERATOR = "../operator/crates/stardelt-operator/src/nova.rs"
with open(OPERATOR, encoding="utf-8") as handle:
    source = handle.read()
array = re.search(r"const GRANTED: \[\(&str, &str, &str\); \d+\] = \[(.*?)\];", source, re.S)
if not array:
    sys.exit("check-nova-rbac-parity: no GRANTED array in %s" % OPERATOR)
# The core API group is "" in both YAML and the Rust builder; compare it as "core".
operator = {
    (group or "core", resource, verb)
    for group, resource, verb in re.findall(
        r'\(\s*"([^"]*)"\s*,\s*"([^"]+)"\s*,\s*"([^"]+)"\s*\)', array.group(1)
    )
}
if not operator:
    sys.exit("check-nova-rbac-parity: the GRANTED array in %s lists no permission" % OPERATOR)

if not manifest or not chart or not operator:
    sys.exit("check-nova-rbac-parity: found no permission for ServiceAccount nova (manifest %d, chart %d, operator %d)" % (len(manifest), len(chart), len(operator)))
if manifest != chart:
    for label, pairs in (("only in manifests/nova-deployment.yaml", manifest - chart), ("only in the chart", chart - manifest)):
        for group, resource, verb in sorted(pairs):
            print("check-nova-rbac-parity: %s: %s %s.%s" % (label, verb, resource, group), file=sys.stderr)
    sys.exit(1)
if manifest != operator:
    for group, resource, verb in sorted(manifest - operator):
        print("check-nova-rbac-parity: only in the platform paths: %s %s.%s" % (verb, resource, group), file=sys.stderr)
    for group, resource, verb in sorted(operator - manifest):
        print("check-nova-rbac-parity: only in %s: %s %s.%s" % (OPERATOR, verb, resource, group), file=sys.stderr)
    sys.exit(1)
print("check-nova-rbac-parity: OK (%d permissions, the manifest, the chart and the operator agree)" % len(manifest))
PY
