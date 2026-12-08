"""`stardelt skills install`: the skills land where a coding agent looks for them (stardelt/stardelt#3061)."""

import io

from stardelt import cli, skill


def run(argv, cwd, monkeypatch):
    monkeypatch.chdir(cwd)
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(argv, environ={}, stdout=out, stderr=err)
    return code, out.getvalue(), err.getvalue()


def test_the_default_target_is_the_agents_folder_and_needs_no_host(tmp_path, monkeypatch):
    code, out, err = run(["skills", "install"], tmp_path, monkeypatch)
    assert (code, out) == (0, "") and err.startswith("stardelt: wrote ")
    assert (tmp_path / ".agents" / "skills" / "stardelt" / "SKILL.md").read_text(encoding="utf-8") == skill.text()
    page = tmp_path / ".agents" / "skills" / "stardelt-for-agents.md"
    assert page.read_text(encoding="utf-8") == (skill.SKILLS / "stardelt-for-agents.md").read_text(encoding="utf-8")


def test_every_file_of_the_skills_folder_is_installed(tmp_path, monkeypatch):
    code, _, _ = run(["skills", "install", "--target", "claude"], tmp_path, monkeypatch)
    assert code == 0
    for source in skill.SKILLS.rglob("*.md"):
        assert (tmp_path / ".claude" / "skills" / source.relative_to(skill.SKILLS)).is_file(), source


def test_dir_wins_over_the_target(tmp_path, monkeypatch):
    code, _, _ = run(["skills", "install", "--target", "opencode", "--dir", "elsewhere"], tmp_path, monkeypatch)
    assert code == 0
    assert (tmp_path / "elsewhere" / "stardelt-for-agents.md").is_file()
    assert not (tmp_path / ".opencode").exists()


def test_agents_md_keeps_the_file_and_replaces_its_own_block(tmp_path, monkeypatch):
    (tmp_path / "AGENTS.md").write_text("# My project\n\nOur rules.\n", encoding="utf-8")
    for _ in range(2):
        code, _, _ = run(["skills", "install", "--agents-md", "AGENTS.md"], tmp_path, monkeypatch)
        assert code == 0
    text = (tmp_path / "AGENTS.md").read_text(encoding="utf-8")
    assert text.startswith("# My project\n\nOur rules.\n\n" + skill.BEGIN + "\n")
    assert text.count(skill.BEGIN) == 1 and text.count(skill.END) == 1
    assert "## The rules" in text


def test_an_unknown_target_is_a_usage_error(tmp_path, monkeypatch):
    code, out, err = run(["skills", "install", "--target", "vim"], tmp_path, monkeypatch)
    assert (code, out) == (2, "") and "invalid choice: 'vim'" in err


def test_a_place_that_cannot_be_written_is_an_error_with_a_sentence(tmp_path, monkeypatch):
    (tmp_path / "file").write_text("not a directory", encoding="utf-8")
    code, out, err = run(["skills", "install", "--dir", "file"], tmp_path, monkeypatch)
    assert (code, out) == (1, "") and err.startswith("stardelt: ")


def test_the_use_skill_gets_the_generated_command_map(tmp_path, monkeypatch):
    code, _, _ = run(["skills", "install"], tmp_path, monkeypatch)
    assert code == 0
    target = tmp_path / ".agents" / "skills" / "use-stardelt-cli" / "reference" / "cli.md"
    assert target.read_text(encoding="utf-8") == skill.cli_text()
    assert (tmp_path / ".agents" / "skills" / "install-stardelt-cli" / "SKILL.md").is_file()
