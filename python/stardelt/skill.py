"""The agent skill: ``stardelt skill`` prints ``SKILL.md``; ``stardelt skill --write DIR`` installs it as
``DIR/stardelt/SKILL.md`` (for example ``.claude/skills``). The text is for an AI assistant that uses the stardelt
MCP tools or the command line: how to find a table, how to query, what never to do. It names only tools that exist
(``tests/test_skill.py`` checks every name against the server's tool list)."""

from pathlib import Path

PATH = Path(__file__).with_name("SKILL.md")
RULES = Path(__file__).with_name("performance_rules.json")


def reference_text():
    """The seven rules, rendered from performance_rules.json, for `stardelt skill --write`."""
    import json

    data = json.loads(RULES.read_text(encoding="utf-8"))
    lines = [
        "# Performance rules",
        "",
        f"Rendered from `python/stardelt/performance_rules.json` (version {data['version']}); "
        "`stardelt spark_tips()` prints the short form.",
        "",
    ]
    for rule in data["rules"]:
        lines += [
            f"## {rule['id']}",
            "",
            f"- applies to: {', '.join(rule['applies_to'])}",
            f"- instead of: {rule['bad']}",
            f"- do this: {rule['good']}",
            f"- why: {rule['why']}",
            "",
        ]
    return "\n".join(lines).rstrip() + "\n"


def text():
    return PATH.read_text(encoding="utf-8")


def write(directory):
    """Write the skill as ``directory/stardelt/SKILL.md`` and return that path."""
    target = Path(directory) / "stardelt" / "SKILL.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text(), encoding="utf-8")
    reference = target.parent / "reference" / "performance.md"
    reference.parent.mkdir(parents=True, exist_ok=True)
    reference.write_text(reference_text(), encoding="utf-8")
    return target
