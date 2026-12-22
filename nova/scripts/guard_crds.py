#!/usr/bin/env python3
"""Guard against hand-written CRD documents in Nova's backend (#1628 slice S5).

Scans every `.rs` file under `nova/backend/src` (except `tests.rs` files and items
annotated with `#[cfg(test)]`) and reports:

- every `GroupVersionKind::gvk` call;
- every literal `"apiVersion": "stardelt.io/v1alpha1"` document.

Build CRD documents through the types in `stardelt_crds` instead.

Usage (from nova/):
  python3 scripts/guard_crds.py
  python3 scripts/guard_crds.py --root <dir>
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

CFG_TEST = re.compile(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]")
GVK_CALL = re.compile(r"GroupVersionKind\s*::\s*gvk\b")
API_VERSION = re.compile(r'"apiVersion"\s*:\s*"stardelt\.io/v1alpha1"')


def _skip_string(text: str, i: int) -> int:
    """Skip a Rust string literal starting at `i`; return the index after it."""
    # Raw string: r"..." / r#"..."# / br#"..."#
    j = i
    if text.startswith("br", j) or text.startswith("r", j):
        k = j + (2 if text.startswith("br", j) else 1)
        hashes = 0
        while k < len(text) and text[k] == "#":
            hashes += 1
            k += 1
        if k < len(text) and text[k] == '"':
            closing = '"' + "#" * hashes
            end = text.find(closing, k + 1)
            return len(text) if end < 0 else end + len(closing)
    # Normal string or byte string.
    if text.startswith('b"', j) or text.startswith('"', j):
        k = j + (2 if text.startswith('b"', j) else 1)
        while k < len(text):
            if text[k] == "\\":
                k += 2
            elif text[k] == '"':
                return k + 1
            else:
                k += 1
        return len(text)
    return i


def _item_end(text: str, start: int) -> int:
    """End offset of the Rust item annotated by an attribute ending at `start`."""
    i = start
    while i < len(text):
        if text.startswith("//", i):
            nl = text.find("\n", i)
            i = len(text) if nl < 0 else nl + 1
            continue
        if text.startswith("/*", i):
            depth = 1
            i += 2
            while i < len(text) and depth:
                if text.startswith("/*", i):
                    depth += 1
                    i += 2
                elif text.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        ch = text[i]
        if ch == '"' or (ch in "rb" and i + 1 < len(text) and text[i + 1] in '"#'):
            nxt = _skip_string(text, i)
            if nxt != i:
                i = nxt
                continue
        if ch == "'":
            # Char literal or lifetime; only skip a real char literal.
            if i + 2 < len(text) and text[i + 1] != "\\" and text[i + 2] == "'":
                i += 3
                continue
            if i + 3 < len(text) and text[i + 1] == "\\":
                end = text.find("'", i + 2)
                if end >= 0:
                    i = end + 1
                    continue
            i += 1
            continue
        if ch == ";":
            return i + 1
        if ch == "{":
            depth = 1
            i += 1
            while i < len(text) and depth:
                if text.startswith("//", i):
                    nl = text.find("\n", i)
                    i = len(text) if nl < 0 else nl + 1
                    continue
                if text.startswith("/*", i):
                    block = 1
                    i += 2
                    while i < len(text) and block:
                        if text.startswith("/*", i):
                            block += 1
                            i += 2
                        elif text.startswith("*/", i):
                            block -= 1
                            i += 2
                        else:
                            i += 1
                    continue
                c = text[i]
                if c == '"' or (
                    c in "rb" and i + 1 < len(text) and text[i + 1] in '"#'
                ):
                    nxt = _skip_string(text, i)
                    if nxt != i:
                        i = nxt
                        continue
                if c == "'":
                    if i + 2 < len(text) and text[i + 1] != "\\" and text[i + 2] == "'":
                        i += 3
                        continue
                    if i + 3 < len(text) and text[i + 1] == "\\":
                        end = text.find("'", i + 2)
                        if end >= 0:
                            i = end + 1
                            continue
                if c == "{":
                    depth += 1
                elif c == "}":
                    depth -= 1
                i += 1
            return i
        i += 1
    return len(text)


def _mask_cfg_test(text: str) -> str:
    """`text` with every `#[cfg(test)]` item replaced by spaces (newlines kept)."""
    chars = list(text)
    for match in CFG_TEST.finditer(text):
        end = _item_end(text, match.end())
        for i in range(match.start(), end):
            if chars[i] != "\n":
                chars[i] = " "
    return "".join(chars)


def scan(root: Path) -> list[str]:
    """Every hand-written CRD site under `root`, as `path:line: ...` strings."""
    root = root.resolve()
    hits: list[tuple[str, int, int, str]] = []
    for path in sorted(root.rglob("*.rs")):
        if path.name == "tests.rs":
            continue
        text = path.read_text(encoding="utf-8")
        masked = _mask_cfg_test(text)
        lines = text.splitlines()
        rel = path.relative_to(root).as_posix()
        seen: set[tuple[int, int]] = set()
        for pattern in (GVK_CALL, API_VERSION):
            for match in pattern.finditer(masked):
                line_no = masked.count("\n", 0, match.start()) + 1
                key = (line_no, match.start())
                if key in seen:
                    continue
                seen.add(key)
                line = lines[line_no - 1].strip() if line_no <= len(lines) else ""
                hits.append((rel, line_no, match.start(), line))
    hits.sort(key=lambda hit: (hit[0], hit[1], hit[2]))
    return [
        f"{rel}:{line_no}: hand-written CRD site: {line}"
        for rel, line_no, _, line in hits
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "backend" / "src",
        help="directory of Rust sources to scan",
    )
    args = parser.parse_args(argv)
    sites = scan(args.root)
    if sites:
        for site in sites:
            print(site)
        return 1
    print("ok: no hand-written CRD sites")
    return 0


if __name__ == "__main__":
    sys.exit(main())
