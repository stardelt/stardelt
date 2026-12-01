#!/usr/bin/env bash
# The Spark runtime catalogue the operator's SparkCluster controller reads (internal#161
# slice 4a).
#
#   bash scripts/check-spark-runtimes.sh
#
# The operator turns a catalogue entry into {image, sparkVersion, serviceAccount,
# sparkConf}; this check keeps the entry's Spark version in step with the image
# `images/spark/Dockerfile` builds. The catalogue is the platform's Spark image reference
# since #1828 and the only one since #1829 deleted the shared server's manifest; a bump
# that touches only one of the two files fails here.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

catalogue="chart/files/spark-runtimes.json"
spark_dockerfile="images/spark/Dockerfile"

fail() {
  echo "check-spark-runtimes: $*" >&2
  exit 1
}

# --live (platform#1517): after the file-vs-file checks pass, compare the live
# ConfigMap the operator reads with the catalogue file. A missing ConfigMap is
# neither a pass nor a drift: it exits 3 so a caller can tell "not installed" from
# "installed and wrong".
live=0
case "${1:-}" in
  --live) live=1 ;;
  "") ;;
  *) echo "usage: $0 [--live]" >&2; exit 2 ;;
esac
NAMESPACE="${NAMESPACE:-stardelt}"

# --- 1. the catalogue parses and carries exactly one runtime ------------------
[ -f "$catalogue" ] || fail "no $catalogue"
jq -e . "$catalogue" > /dev/null 2>&1 || fail "$catalogue is not valid JSON"

runtime_count=$(jq -r 'keys | length' "$catalogue")
[ "$runtime_count" = "1" ] \
  || fail "$catalogue has $runtime_count runtimes; this check knows one ($(jq -r 'keys | join(", ")' "$catalogue"))"
runtime=$(jq -r 'keys[0]' "$catalogue")

# --- 2. sparkVersion == the base tag of images/spark/Dockerfile ---------------
catalogue_spark=$(jq -r --arg n "$runtime" '.[$n].sparkVersion' "$catalogue")
dockerfile_spark=$(grep -oE '^FROM apache/spark:[0-9]+\.[0-9]+\.[0-9]+' "$spark_dockerfile" \
  | head -1 | sed 's|^FROM apache/spark:||' || true)
[ -n "$dockerfile_spark" ] || fail "no 'FROM apache/spark:<version>' in $spark_dockerfile"
[ "$catalogue_spark" = "$dockerfile_spark" ] \
  || fail "sparkVersion differs: $catalogue has '$catalogue_spark', $spark_dockerfile builds '$dockerfile_spark'"

catalogue_image=$(jq -r --arg n "$runtime" '.[$n].image' "$catalogue")
digest=${catalogue_image##*sha256:}
echo "check-spark-runtimes: OK ($runtime, Spark $catalogue_spark, image ${digest:0:8}…)"

# --- 4. (--live only) the live ConfigMap == the catalogue file ----------------
if [ "$live" = "1" ]; then
  if ! command -v kubectl > /dev/null 2>&1 \
    || ! kubectl -n "$NAMESPACE" get configmap stardelt-spark-runtimes > /dev/null 2>&1; then
    echo "check-spark-runtimes: UNVERIFIED (no live ConfigMap $NAMESPACE/stardelt-spark-runtimes; run make install-spark)" >&2
    exit 3
  fi

  live_dir=$(mktemp -d)
  trap 'rm -rf "$live_dir"' EXIT

  jq -S --arg n "$runtime" '.[$n]' "$catalogue" > "$live_dir/catalogue.json"
  kubectl -n "$NAMESPACE" get configmap stardelt-spark-runtimes -o json \
    | jq -r --arg n "$runtime" '.data[$n]' \
    | jq -S . > "$live_dir/configmap.json" \
    || fail "cannot read .data[\"$runtime\"] of ConfigMap $NAMESPACE/stardelt-spark-runtimes; run make install-spark"

  if diff -q "$live_dir/catalogue.json" "$live_dir/configmap.json" > /dev/null; then
    echo "check-spark-runtimes: live ConfigMap matches the catalogue ($runtime)"
  else
    echo "✗ the live ConfigMap differs from $catalogue" >&2
    difference=$(diff -u "$live_dir/catalogue.json" "$live_dir/configmap.json" || true)
    printf '%s\n' "$difference" | head -40 >&2
    exit 1
  fi
fi

