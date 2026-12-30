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
API_VERSION_ESCAPED = re.compile(
    r'\\"apiVersion\\"\s*:\s*\\"stardelt\.io/v1alpha1\\"'
)


def _string_end(text: str, i: int) -> int:
    """Skip a Rust string literal starting at `i`; return its end, or `i` if none."""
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


def _char_end(text: str, i: int) -> int:
    """Skip a Rust char literal starting at `i`; return its end, or `i` for a lifetime."""
    if i >= len(text) or text[i] != "'":
        return i
    if i + 2 < len(text) and text[i + 1] != "\\" and text[i + 2] == "'":
        return i + 3
    if i + 1 < len(text) and text[i + 1] == "\\":
        # Skip the backslash and the escaped character before looking for the closing quote.
        k = i + 3
        while k < len(text):
            if text[k] == "'":
                return k + 1
            if text[k] == "\\":
                k += 2
            else:
                k += 1
    return i


def _blank(chars: list[str], start: int, end: int) -> None:
    for k in range(start, end):
        if chars[k] != "\n":
            chars[k] = " "


def _mask_text(text: str, *, mask_strings: bool) -> str:
    """`text` with comments (and strings/chars when `mask_strings`) blanked, offsets kept."""
    chars = list(text)
    i = 0
    n = len(text)
    while i < n:
        if text.startswith("//", i):
            end = text.find("\n", i)
            if end < 0:
                end = n
            _blank(chars, i, end)
            i = end
            continue
        if text.startswith("/*", i):
            depth = 1
            j = i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth += 1
                    j += 2
                elif text.startswith("*/", j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            _blank(chars, i, j)
            i = j
            continue
        end = _string_end(text, i)
        if end != i:
            if mask_strings:
                _blank(chars, i, end)
            i = end
            continue
        end = _char_end(text, i)
        if end != i:
            if mask_strings:
                _blank(chars, i, end)
            i = end
            continue
        i += 1
    return "".join(chars)


def _item_end(text: str, start: int) -> int:
    """End offset of the Rust item annotated by an attribute ending at `start`."""
    i = start
    depth = 0
    while i < len(text):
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
        end = _string_end(text, i)
        if end != i:
            i = end
            continue
        end = _char_end(text, i)
        if end != i:
            i = end
            continue
        ch = text[i]
        if ch == "(" or ch == "[":
            depth += 1
            i += 1
            continue
        if ch == ")" or ch == "]":
            if depth == 0:
                return i + 1
            depth -= 1
            i += 1
            continue
        if depth == 0 and (ch == ";" or ch == ","):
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
                end = _string_end(text, i)
                if end != i:
                    i = end
                    continue
                end = _char_end(text, i)
                if end != i:
                    i = end
                    continue
                if text[i] == "{":
                    depth += 1
                elif text[i] == "}":
                    depth -= 1
                i += 1
            return i
        i += 1
    return len(text)


def _masks(text: str) -> tuple[str, str]:
    """(text without comments, text without comments or strings), with cfg(test) items blank."""
    no_comments = _mask_text(text, mask_strings=False)
    code_only = _mask_text(text, mask_strings=True)
    no_comments_chars = list(no_comments)
    code_only_chars = list(code_only)
    for match in CFG_TEST.finditer(code_only):
        end = _item_end(text, match.end())
        _blank(no_comments_chars, match.start(), end)
        _blank(code_only_chars, match.start(), end)
    return "".join(no_comments_chars), "".join(code_only_chars)


def scan(root: Path) -> list[str]:
    """Every hand-written CRD site under `root`, as `path:line: ...` strings."""
    root = root.resolve()
    hits: list[tuple[str, int, int, str]] = []
    for path in sorted(root.rglob("*.rs")):
        if path.name == "tests.rs" or path.name.endswith("_tests.rs"):
            continue
        text = path.read_text(encoding="utf-8")
        no_comments, code_only = _masks(text)
        lines = text.splitlines()
        rel = path.relative_to(root).as_posix()
        seen: set[tuple[int, str]] = set()
        for pattern, masked in (
            (GVK_CALL, code_only),
            (API_VERSION, no_comments),
            (API_VERSION_ESCAPED, no_comments),
        ):
            for match in pattern.finditer(masked):
                line_no = no_comments.count("\n", 0, match.start()) + 1
                key = (line_no, match.group(0))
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
