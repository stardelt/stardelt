"""The files in stardelt/skills/ name only commands this CLI has (stardelt/stardelt#3061)."""

import importlib.util
import re
import shlex
from pathlib import Path

import stardelt
from stardelt import api, cli, shortcuts

SKILLS = Path(stardelt.__file__).with_name("skills")
ROOT = Path(__file__).parent.parent


def checker():
    spec = importlib.util.spec_from_file_location("check_doc_commands", ROOT / "scripts" / "check_doc_commands.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_every_command_in_a_shell_block_is_one_this_cli_has():
    problems, seen, pages = checker().check(SKILLS)
    assert problems == []
    assert seen >= 10 and pages >= 1


def test_every_inline_command_is_one_this_cli_has():
    module = checker()
    tree = module.command_tree(cli._parser())
    resources = shortcuts.resources(api.operations())
    wrong = []
    for page in sorted(SKILLS.rglob("*.md")):
        for match in re.finditer(r"`stardelt ([^`]+)`", page.read_text(encoding="utf-8")):
            try:
                words = shlex.split(match.group(1))
            except ValueError:
                continue
            problem = module.problem(words, tree, resources)
            if problem:
                wrong.append(f"{page.relative_to(SKILLS)}: {problem}")
    assert wrong == []


def test_stardelt_for_agents_is_one_page_with_its_five_parts():
    text = (SKILLS / "stardelt-for-agents.md").read_text(encoding="utf-8")
    assert len(text.split()) <= 700
    for heading in ("## What stardelt is", "## How you reach it", "## Sign in once", "## The rules", "## More"):
        assert heading in text, heading


def test_every_skill_is_named_like_its_folder():
    for path in sorted(SKILLS.glob("*/SKILL.md")):
        text = path.read_text(encoding="utf-8")
        assert text.startswith(f"---\nname: {path.parent.name}\n"), path
        assert "\ndescription: " in text and "\nwhen_to_use: " in text, path


def test_both_cli_skills_ship_and_name_their_key_commands():
    install = (SKILLS / "install-stardelt-cli" / "SKILL.md").read_text(encoding="utf-8")
    use = (SKILLS / "use-stardelt-cli" / "SKILL.md").read_text(encoding="utf-8")
    for command in ("stardelt --version", "stardelt --host https://nova.example.com login", "stardelt logout", "STARDELT_TOKEN_FILE"):
        assert command in install, command
    for command in ("stardelt bundle plan", "stardelt bundle deploy --dry-run", "stardelt api --list", "reference/cli.md"):
        assert command in use, command
    for text in (install, use):
        assert len(text.splitlines()) <= 130


def test_no_shipped_skill_names_a_release_number():
    # A file in the wheel cannot know the newest release; it names the commands that print it.
    pages = sorted(SKILLS.rglob("*.md")) + [Path(stardelt.__file__).with_name("SKILL.md")]
    for page in pages:
        assert not re.search(r"\bv?0\.0\.\d+\b", page.read_text(encoding="utf-8")), page
