#!/usr/bin/env bash
# Add one shadcn/ui component the one way this repository does it
# (stardelt/stardelt#2614 phase 0e). Usage: scripts/ui-add.sh <component>
#   cd nova/frontend && scripts/ui-add.sh dropdown-menu
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

SHADCN_VERSION=4.23.1
component="${1:?usage: scripts/ui-add.sh <component>   for example: dropdown-menu}"

if [ ! -f components.json ]; then
  echo "components.json is missing: phase 0c (stardelt/stardelt#2629) has not landed" >&2
  exit 1
fi

# Adding a component also installs the registry items it imports. Some of those are
# already committed here and carry our own adjustments (button.tsx has the three
# variant strings of phase 1 slice 1a), so --overwrite must not undo them: every
# component that is already tracked comes back from git after the CLI wrote it, and
# only the files this run creates stay. A dirty components directory is refused
# because restoring it would discard the change.
if [ -n "$(git status --porcelain -- src/components/ui)" ]; then
  echo "src/components/ui has uncommitted changes; commit or revert them before adding a component" >&2
  exit 1
fi
committed=$(git ls-files -- src/components/ui)

npx -y "shadcn@$SHADCN_VERSION" add "$component" --yes --overwrite
if [ -n "$committed" ]; then
  git checkout -- $committed
fi

# Every file the CLI created is this run's, not only the requested one: a component
# imports the registry items next to it (command imports dialog and input-group), and
# each of those passes the same rewrite.
for file in $(git ls-files --others --exclude-standard -- src/components/ui); do
  case "$file" in
    *.tsx) node scripts/ui-add-rewrite.mjs "$file" ;;
  esac
done
npx tsc --noEmit
