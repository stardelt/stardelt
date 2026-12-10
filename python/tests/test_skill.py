"""The agent skill (stardelt.skill): the text ships, installs, and names only tools that exist."""

import io
import json
import pathlib
import re

from stardelt import cli, mcp, skill


def run(argv, environ=None):
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(argv, environ={} if environ is None else environ, stdout=out, stderr=err)
    return code, out.getvalue(), err.getvalue()


def test_the_command_prints_the_skill_without_a_host_or_a_sign_in():
    code, out, err = run(["skill"])
    assert (code, err) == (0, "")
    assert out == skill.text()
    assert out.startswith("---\nname: stardelt\n") and "\nwhen_to_use: " in out


def test_every_tool_the_skill_names_exists_on_the_server():
    before, _ = skill.text().split("## Nova's own MCP server", 1)
    names = set(re.findall(r"`([a-z]+(?:_[a-z]+)+)`", before))
    tools = set(mcp.DEFAULT_TOOLS) | set(mcp.SQL_TOOLS)
    assert names, "the skill names no tool"
    assert names <= tools, sorted(names - tools)


def test_write_installs_the_skill_where_an_assistant_looks_for_it(tmp_path):
    code, out, err = run(["skill", "--write", str(tmp_path / ".claude" / "skills")])
    target = tmp_path / ".claude" / "skills" / "stardelt" / "SKILL.md"
    assert (code, out) == (0, "") and str(target) in err
    assert target.read_text(encoding="utf-8") == skill.text()


def test_write_into_a_place_that_cannot_be_written_is_an_error_with_a_sentence(tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("not a directory")
    code, out, err = run(["skill", "--write", str(blocker)])
    assert (code, out) == (1, "") and err.startswith("stardelt: ")


def test_the_skill_teaches_lineage_and_bundles():
    text = skill.text()
    assert "stardelt lineage" in text
    assert "stardelt bundle plan" in text and "stardelt bundle deploy" in text


def test_the_skill_sends_the_assistant_to_the_performance_rules():
    assert "https://stardelt.io/docs/guides/performance" in skill.text()


def test_the_skill_names_every_command_an_agent_needs():
    text = skill.text()
    for command in (
        "stardelt deployments list",
        "stardelt deployments show",
        "stardelt notebook publish",
        "stardelt dashboards export",
        "stardelt maintenance run",
        "stardelt lineage",
        "stardelt bundle plan",
        "stardelt bundle deploy",
    ):
        assert command in text, command


def test_the_skill_size_classes_are_the_operator_presets():
    """#108: the numbers an assistant offers are the operator's, not remembered."""
    repo = pathlib.Path(__file__).resolve().parents[2]
    source = (repo / "operator/crates/stardelt-operator/src/spark_cluster.rs").read_text(encoding="utf-8")
    expected = {}
    for match in re.finditer(
        r"SparkClusterSize::(Small|Medium|Large) => \((\d+), \"(\d+)Gi\", (\d+), \"(\d+)Gi\", (\d+)\)",
        source,
    ):
        expected[match.group(1).lower()] = tuple(int(value) for value in match.groups()[1:])
    assert set(expected) == {"small", "medium", "large"}, "spark_cluster.rs::preset no longer has three rows"

    rows = {}
    for match in re.finditer(
        r"^\|\s*\*\*(small|medium|large)\*\*\s*\|\s*(\d+) cores?,\s*(\d+) GiB\s*\|"
        r"\s*(\d+) cores?,\s*(\d+) GiB\s*\|\s*(\d+)\s*\|",
        skill.text(),
        re.M,
    ):
        rows[match.group(1)] = tuple(int(value) for value in match.groups()[1:])
    assert rows == expected


def test_the_skill_names_nova_mcp_tools_that_exist():
    """#2748: the skill names Nova's own /mcp tools, checked against mcp.rs."""
    repo = pathlib.Path(__file__).resolve().parents[2]
    source = (repo / "nova/backend/src/mcp.rs").read_text(encoding="utf-8")
    nova_tools = set(re.findall(r'^ {12}"name": "([a-z_]+)"', source, re.M))
    assert len(nova_tools) == 31, "mcp.rs::tools no longer has 31 names"

    _, nova_text = skill.text().split("## Nova's own MCP server", 1)
    block = re.search(r"```text\n(.*?)```", nova_text, re.S).group(1)
    names = set(re.findall(r"\b[a-z][a-z_]*\b", block))
    assert names == nova_tools, sorted(names ^ nova_tools)


def test_write_installs_the_performance_reference(tmp_path):
    target = skill.write(tmp_path)
    reference = tmp_path / "stardelt" / "reference" / "performance.md"
    assert target == tmp_path / "stardelt" / "SKILL.md"
    text = reference.read_text(encoding="utf-8")
    assert text.startswith("# Performance rules\n")
    rules = json.loads(
        (pathlib.Path(skill.__file__).with_name("performance_rules.json")).read_text(encoding="utf-8")
    )["rules"]
    assert text.count("\n## ") == len(rules) == 7
    for rule in rules:
        assert f"## {rule['id']}\n" in text
        assert rule["good"] in text and rule["why"] in text


def test_the_skill_points_at_the_performance_reference():
    assert "reference/performance.md" in skill.text()


def test_write_installs_the_command_reference(tmp_path):
    skill.write(tmp_path)
    reference = tmp_path / "stardelt" / "reference" / "cli.md"
    text = reference.read_text(encoding="utf-8")
    assert text.startswith("# Command line\n")
    data = json.loads(
        (pathlib.Path(skill.__file__).with_name("cli.json")).read_text(encoding="utf-8")
    )
    paths = []

    def walk(commands, words=()):
        for command in commands:
            path = words + (command["name"],)
            paths.append(path)
            walk(command["commands"], path)

    walk(data["commands"])
    assert len(paths) == 54
    for path in paths:
        assert f"| `stardelt {' '.join(path)}` |" in text, path


def test_every_command_the_skill_names_exists():
    data = json.loads(
        (pathlib.Path(skill.__file__).with_name("cli.json")).read_text(encoding="utf-8")
    )
    paths = set()

    def walk(commands, words=()):
        for command in commands:
            path = words + (command["name"],)
            paths.add(" ".join(path))
            walk(command["commands"], path)

    walk(data["commands"])
    for match in re.finditer(r"`stardelt ([a-z][a-z0-9_-]*)(?: ([a-z][a-z0-9_-]*))?", skill.text()):
        first, second = match.group(1), match.group(2)
        path = f"{first} {second}" if second else first
        assert path in paths, match.group(0)
