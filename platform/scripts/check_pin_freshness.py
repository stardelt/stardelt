#!/usr/bin/env python3
"""Fail when the registry's tag moved ahead of a checked-in pin.

No cluster, no kubectl: it resolves each pin's tag with `PRINT_DIGEST=1` mode of
`scripts/pin-image.sh` and compares that digest with the one the manifests pin.
The notebook image is checked in helm-values/jupyterhub.yaml, helm-values/airflow.yaml and
chart/values.yaml because it is pinned three times. See stardelt-platform#556.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PIN_IMAGE = REPO / "scripts" / "pin-image.sh"

# (app, manifest, kind, tag): the registry tag whose digest the manifest must pin.
APPS = [
    ("nova", "manifests/nova-deployment.yaml", "image", "dev"),
    ("spark", "chart/files/spark-runtimes.json", "catalogue", "dev"),
    ("stardelt-operator", "helm-values/operator.yaml", "tag", "dev"),
    ("superset", "helm-values/superset.yaml", "tag", "dev"),
    ("airflow", "helm-values/airflow.yaml", "digest", "demo"),
    ("delta-snapshot", "helm-values/airflow.yaml", "value:delta-snapshot:demo@", "demo"),
    ("delta-copy", "helm-values/airflow.yaml", "value:delta-copy:demo@", "demo"),
    ("dbt", "helm-values/airflow.yaml", "value:dbt:demo@", "demo"),
    ("agent", "helm-values/airflow.yaml", "value:agent:dev@", "dev"),
    ("jupyter", "helm-values/jupyterhub.yaml", "tag", "dev"),
    ("jupyter", "helm-values/airflow.yaml", "notebook", "dev"),
    ("jupyter", "chart/values.yaml", "tag", "dev"),
]

DIGEST_RE = re.compile(r"sha256:[0-9a-f]{64}")


def changed_apps(changed: set[str]) -> list[tuple[str, str, str, str]]:
    """The APPS rows whose pinned file is in `changed` (paths relative to platform/)."""
    return [row for row in APPS if row[1] in changed]


def _short(digest: str) -> str:
    m = re.search(r"sha256:([0-9a-f]{8})", digest)
    if m:
        return m.group(1) + "…"
    return digest


def parse_pins(text: str, kind: str) -> list[str]:
    """Every `sha256:<64 hex>` this file pins for one app.

    kind="image": every `image: <repo>:dev@sha256:<digest>` line and every
    `spark.kubernetes.container.image <repo>:dev@sha256:<digest>` line.
    kind="tag":   the `tag: dev@sha256:<digest>` line, unquoted (helm-values/operator.yaml)
                  or quoted (helm-values/superset.yaml).
    kind="digest": the single bare `digest: sha256:<digest>` line
    (helm-values/airflow.yaml); anything but exactly one is "no pin".
    kind="notebook": the single `value: ghcr.io/stardelt/jupyter-singleuser:dev@sha256:<digest>`
    line (PIPELINE_NOTEBOOK_IMAGE in helm-values/airflow.yaml); exactly one, like "digest".
    kind="value:<image>:<tag>@": the single `value: ghcr.io/stardelt/<image>:<tag>@sha256:<digest>`
    line; exactly one, like "digest".
    """
    if kind.startswith("value:"):
        spec = kind[len("value:"):]
        pattern = re.compile(
            rf"^\s*value: ghcr\.io/stardelt/{re.escape(spec)}(sha256:[0-9a-f]{{64}})\s*$",
            re.M,
        )
        found = pattern.findall(text)
        return found if len(found) == 1 else []
    if kind == "image":
        pattern = re.compile(
            r"^\s*(?:image:\s+ghcr\.io/stardelt/(?:nova|spark):dev@"
            r"|spark\.kubernetes\.container\.image\s+ghcr\.io/stardelt/spark:dev@)"
            r"(sha256:[0-9a-f]{64})\s*$",
            re.M,
        )
    elif kind == "tag":
        # The stardelt image's own tag, `dev@<digest>`. Scoped to that tag: the bundled
        # sub-images carry `tag:` lines of their own now (Postgres and Redis in
        # helm-values/superset.yaml, #1594) and an unscoped match counted them as this
        # app's pins.
        pattern = re.compile(r'^\s*tag:\s*"?dev@(sha256:[0-9a-f]{64})"?\s*$', re.M)
    elif kind == "digest":
        pattern = re.compile(r"^\s*digest: (sha256:[0-9a-f]{64})\s*$", re.M)
        found = pattern.findall(text)
        return found if len(found) == 1 else []
    elif kind == "catalogue":
        # The single `"image": "ghcr.io/stardelt/spark:dev@sha256:<digest>"` of the Spark runtime
        # catalogue — the platform's Spark image reference since #1828. Exactly one, like `digest`.
        pattern = re.compile(
            r'^\s*"image":\s*"ghcr\.io/stardelt/spark:dev@(sha256:[0-9a-f]{64})"\s*,?\s*$', re.M
        )
        found = pattern.findall(text)
        return found if len(found) == 1 else []
    elif kind == "notebook":
        # `value: ghcr.io/stardelt/jupyter-singleuser:dev@sha256:<digest>` — the task pods'
        # image in helm-values/airflow.yaml (PIPELINE_NOTEBOOK_IMAGE). Exactly one, like `digest`.
        pattern = re.compile(
            r"^\s*value: ghcr\.io/stardelt/jupyter-singleuser:dev@(sha256:[0-9a-f]{64})\s*$", re.M
        )
        found = pattern.findall(text)
        return found if len(found) == 1 else []
    else:
        raise ValueError(f"unknown kind: {kind}")
    return pattern.findall(text)


def compare(
    app: str, pinned: list[str], resolved: str, where: str, tag: str = "dev"
) -> list[str]:
    """One line per pin: '✓ …' when it equals `resolved`, else '✗ … — run ./scripts/pin-image.sh <app>'."""
    lines: list[str] = []
    if pinned and all(p == resolved for p in pinned):
        suffix = f" ({len(pinned)} pins)" if len(pinned) > 1 else ""
        lines.append(f"✓ {app} {tag}@{_short(resolved)} matches {where}{suffix}")
        return lines
    for p in pinned:
        if p == resolved:
            lines.append(f"✓ {app} {tag}@{_short(resolved)} matches {where}")
        else:
            lines.append(
                f"✗ {app} pinned {_short(p)}, {tag} resolves to {_short(resolved)}"
                f" — run ./scripts/pin-image.sh {app}"
            )
    if not pinned:
        lines.append(f"✗ {app} has no pin in {where} — run ./scripts/pin-image.sh {app}")
    return lines


def exit_code(lines: list[str]) -> int:
    """0 when no line starts with '✗', else 1."""
    return 1 if any(line.startswith("✗") for line in lines) else 0


def resolve_digest(app: str, tag: str = "dev") -> tuple[str | None, str]:
    env = dict(os.environ)
    env["PRINT_DIGEST"] = "1"
    env["APP"] = app
    env["TAG"] = tag
    proc = subprocess.run(
        ["bash", str(PIN_IMAGE)],
        cwd=REPO,
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        err = (proc.stderr.strip() or proc.stdout.strip() or "unknown error").splitlines()[0]
        return None, err
    digest = proc.stdout.strip()
    if not DIGEST_RE.fullmatch(digest):
        return None, f"unexpected output: {digest!r}"
    return digest, ""


def pin_text(repo: Path, manifest: str, rev: str = "") -> tuple[str, list[str]]:
    """The committed text of `manifest`, and a note when the working tree differs.

    A pin belongs to a commit. A rollout leaves the checkout dirty, and a dirty file made
    this script print a row about a digest `main` does not carry (2026-11-15: the operator
    in the tree, the Nova pin now). Read `origin/main` when it resolves, else `HEAD`, else
    the file — and say when the working tree is not what was judged.

    `rev` names the commit to judge instead (a release proves the commit it is cutting,
    stardelt/stardelt#449): `origin/main` is the wrong tree when that commit is behind it.
    The rows then name the commit's short sha.
    """
    path = repo / manifest
    notes: list[str] = []
    explicit = bool(rev)
    if explicit:
        proc = subprocess.run(
            [
                "git", "-C", str(repo), "rev-parse", "--short=7", "--verify", "--quiet",
                f"{rev}^{{commit}}",
            ],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            notes.append(f"! {manifest}: {rev} does not resolve, judging the working tree")
            return path.read_text(), notes
        rev = labelled = proc.stdout.strip()
    else:
        for candidate in ("origin/main", "HEAD"):
            proc = subprocess.run(
                ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet", candidate],
                capture_output=True,
                text=True,
            )
            if proc.returncode == 0:
                rev = labelled = candidate
                break
    if not rev:
        notes.append(f"! {manifest}: no git revision to read, judging the working tree")
        return path.read_text(), notes
    prefix = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--show-prefix"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()  # "platform/" in stardelt/stardelt, "" when platform/ is the repository root
    proc = subprocess.run(
        ["git", "-C", str(repo), "show", f"{rev}:{prefix}{manifest}"], capture_output=True, text=True
    )
    if proc.returncode != 0:
        notes.append(f"! {manifest}: not in {labelled}, judging the working tree")
        return path.read_text(), notes
    if not explicit and rev == "HEAD":
        notes.append(f"! {manifest}: origin/main does not resolve here, judging HEAD")
    try:
        on_disk = path.read_text()
    except OSError:
        on_disk = proc.stdout
    if on_disk != proc.stdout:
        notes.append(f"! {manifest} differs in the working tree; judging {labelled}")
    return proc.stdout, notes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--allow-offline",
        action="store_true",
        help="treat an unreachable registry as a note, not a failure",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="fail when an advisory '!' line was printed, not only on a '✗'",
    )
    parser.add_argument(
        "--rev",
        default="",
        help="the commit whose pins are judged, e.g. the release commit "
        "(default: origin/main, then HEAD, then the working tree)",
    )
    parser.add_argument(
        "--changed",
        action="store_true",
        help="judge only the apps whose pinned file changed against --base (a pull request)",
    )
    parser.add_argument(
        "--base",
        default="origin/main",
        help="the commit --changed diffs against (default: origin/main)",
    )
    parser.add_argument(
        "--skip-app",
        action="append",
        default=[],
        metavar="APP",
        help="leave this app out of the comparison (repeatable). The weekly check skips "
        "stardelt-operator: the rollup moves the operator's golden values, so its squash "
        "merge rebuilds the operator image and the pin trails the live tag by one cycle",
    )
    args = parser.parse_args(argv)

    lines: list[str] = []
    notes: list[str] = []
    offline_failed = False
    skipped = set(args.skip_app)
    known = {row[0] for row in APPS}
    unknown = sorted(skipped - known)
    if unknown:
        parser.error(
            "unknown --skip-app: "
            + ", ".join(unknown)
            + " (valid: "
            + ", ".join(sorted(known))
            + ")"
        )
    apps = [row for row in APPS if row[0] not in skipped]
    if args.changed:
        proc = subprocess.run(
            ["git", "-C", str(REPO), "diff", "--name-only", "--relative",
             f"{args.base}...{args.rev or 'HEAD'}"],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            print(f"! git diff {args.base}...{args.rev or 'HEAD'} failed: "
                  f"{(proc.stderr.strip() or 'unknown error').splitlines()[0]}")
            return 1
        changed = {line.strip() for line in proc.stdout.splitlines() if line.strip()}
        apps = [row for row in changed_apps(changed) if row[0] not in skipped]
        if not apps:
            print("– no pin file changed; nothing to check")
            return 0
        # A manifest can change without its pin moving (a replica count, a culler setting),
        # and `main` carries pins that are behind until the rollup catches up. Judge only
        # the apps whose pinned digest actually differs from the base, or a PR that edits
        # such a file would go red for a pin it did not touch.
        rev = args.rev or "HEAD"
        apps = [
            row
            for row in apps
            if row[0] not in skipped
            and parse_pins(pin_text(REPO, row[1], args.base)[0], row[2])
            != parse_pins(pin_text(REPO, row[1], rev)[0], row[2])
        ]
        if not apps:
            print("– no pin file changed; nothing to check")
            return 0
    for app, manifest, kind, tag in apps:
        text, file_notes = pin_text(REPO, manifest, args.rev)
        notes.extend(file_notes)
        pinned = parse_pins(text, kind)
        resolved, err = resolve_digest(app, tag)
        if resolved is None:
            lines.append(f"– {app}: the registry did not answer ({err})")
            if not args.allow_offline:
                offline_failed = True
            continue
        lines.extend(compare(app, pinned, resolved, manifest, tag))

    for note in dict.fromkeys(notes):
        print(note)
    for line in lines:
        print(line)
    if offline_failed:
        return 1
    if args.strict and any(line.startswith("!") for line in [*notes, *lines]):
        return 1
    return exit_code(lines)


if __name__ == "__main__":
    raise SystemExit(main())
