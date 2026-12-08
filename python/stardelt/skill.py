"""The agent skill: ``stardelt skill`` prints ``SKILL.md``; ``stardelt skill --write DIR`` installs it as
``DIR/stardelt/SKILL.md`` (for example ``.claude/skills``). The text is for an AI assistant that uses the stardelt
MCP tools or the command line: how to find a table, how to query, what never to do. It names only tools that exist
(``tests/test_skill.py`` checks every name against the server's tool list). ``stardelt skills install`` writes it
together with every file of ``stardelt/skills/``."""


from pathlib import Path

PATH = Path(__file__).with_name("SKILL.md")
RULES = Path(__file__).with_name("performance_rules.json")
CLI = Path(__file__).with_name("cli.json")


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


def cli_text():
    """Every command in cli.json, rendered as one Markdown table, for `stardelt skill --write`."""
    import json

    data = json.loads(CLI.read_text(encoding="utf-8"))
    lines = [
        "# Command line",
        "",
        f"Rendered from `python/stardelt/cli.json` by `{data['generated_by']}`; "
        "`stardelt skill --write` installs it beside `SKILL.md`.",
        "",
        "| Command | What it does |",
        "|---|---|",
    ]

    def walk(commands, words=()):
        for command in commands:
            path = words + (command["name"],)
            yield path, command["help"]
            yield from walk(command["commands"], path)

    for path, help in walk(data["commands"]):
        lines.append(f"| `stardelt {' '.join(path)}` | {help} |")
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
    (reference.parent / "cli.md").write_text(cli_text(), encoding="utf-8")
    return target


SKILLS = Path(__file__).with_name("skills")
TARGETS = {"agents": ".agents/skills", "claude": ".claude/skills", "opencode": ".opencode/skills"}
BEGIN = "<!-- stardelt:begin -->"
END = "<!-- stardelt:end -->"


def install(directory):
    """Write the platform skill (as ``write`` does) and every file under ``stardelt/skills/`` into
    ``directory``, keeping their paths; return the written paths."""
    root = Path(directory)
    written = [write(root)]
    for source in sorted(p for p in SKILLS.rglob("*") if p.is_file()):
        target = root / source.relative_to(SKILLS)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source.read_text(encoding="utf-8"), encoding="utf-8")
        written.append(target)
    commands = root / "use-stardelt-cli" / "reference" / "cli.md"
    commands.parent.mkdir(parents=True, exist_ok=True)
    commands.write_text(cli_text(), encoding="utf-8")
    written.append(commands)
    return written


def agents_md(path):
    """Put ``stardelt-for-agents.md`` into the file at ``path`` between the stardelt markers.
    A second run replaces the block; the rest of the file is kept."""
    block = f"{BEGIN}\n{(SKILLS / 'stardelt-for-agents.md').read_text(encoding='utf-8').rstrip()}\n{END}\n"
    target = Path(path)
    old = target.read_text(encoding="utf-8") if target.exists() else ""
    if BEGIN in old and END in old:
        head, rest = old.split(BEGIN, 1)
        tail = rest.split(END, 1)[1].lstrip("\n")
        new = head + block + tail
    elif old:
        new = old.rstrip("\n") + "\n\n" + block
    else:
        new = block
    target.write_text(new, encoding="utf-8")
    return target
