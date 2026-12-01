#!/usr/bin/env bash
# Stub-kubectl test for scripts/remove-cluster-objects.sh (stardelt/stardelt#2685): a shared
# Spark guard policy is kept while a PlatformInstance in another namespace uses it, and this
# namespace's own bindings go either way. No cluster is contacted.
#
#   bash scripts/tests/remove-cluster-objects.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
script="$here/../remove-cluster-objects.sh"

POLICIES=(
  spark-connect-executor-pods
  spark-connect-configmaps
  spark-stream-executor-pods
  spark-stream-configmaps
  spark-batch-executor-pods
  spark-batch-configmaps
  spark-cluster-executor-pods
  spark-cluster-configmaps
)

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

cat >"$tmp/kubectl" <<'STUB'
#!/usr/bin/env bash
# kubectl stub: answers the calls remove-cluster-objects.sh makes, never a cluster.
set -euo pipefail
for arg in "$@"; do
  if [ "$arg" = "platforminstances.stardelt.io" ]; then
    printf '%s\n' "${PI_NAMESPACES:-}"
    exit 0
  fi
done
positional=()
skip=0
for arg in "$@"; do
  if [ "$skip" = 1 ]; then skip=0; continue; fi
  case "$arg" in
    -n|--namespace|-o|--output) skip=1 ;;
    -*) ;;
    *) positional+=("$arg") ;;
  esac
done
verb="${positional[0]:-}"
kind="${positional[1]:-}"
name="${positional[2]:-}"
case "$verb" in
  get) printf '%s/%s\n' "$kind" "$name" ;;
  delete) printf 'deleted %s/%s\n' "$kind" "$name" ;;
  *) echo "kubectl stub: unsupported call: $*" >&2; exit 1 ;;
esac
STUB
chmod +x "$tmp/kubectl"
export PATH="$tmp:$PATH"

fail() { echo "FAIL: $*" >&2; exit 1; }
run() { PI_NAMESPACES="${1:-}" NAMESPACE=stardelt DRY_RUN=1 bash "$script"; }

# 1. Only this install's namespace has an instance: every shared policy and manifest-shaped
#    binding would go.
out="$(run stardelt)"
if grep -q '^kept ' <<<"$out"; then
  fail "kept a shared policy with no other instance: $(grep '^kept ' <<<"$out")"
fi
for p in "${POLICIES[@]}"; do
  grep -qx "would delete validatingadmissionpolicy/$p" <<<"$out" \
    || fail "shared policy $p not deleted"
  grep -qx "would delete validatingadmissionpolicybinding/$p" <<<"$out" \
    || fail "shared binding $p not deleted"
  grep -qx "would delete validatingadmissionpolicybinding/$p-stardelt" <<<"$out" \
    || fail "own binding $p-stardelt not deleted"
done

# 2. A PlatformInstance in team-a: the shared policies and their bindings stay, this namespace's
#    bindings still go.
out="$(run $'stardelt\nteam-a')"
for p in "${POLICIES[@]}"; do
  grep -qx "kept validatingadmissionpolicy/$p (PlatformInstance in team-a uses it)" <<<"$out" \
    || fail "shared policy $p not kept"
  grep -qx "kept validatingadmissionpolicybinding/$p (PlatformInstance in team-a uses it)" <<<"$out" \
    || fail "shared binding $p not kept"
  grep -qx "would delete validatingadmissionpolicybinding/$p-stardelt" <<<"$out" \
    || fail "own binding $p-stardelt not deleted"
done
if grep -q '^would delete validatingadmissionpolicy/' <<<"$out"; then
  fail "deleted a shared policy another instance uses"
fi

echo ok
