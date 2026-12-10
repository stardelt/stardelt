"""The dbt pod's archive fetch (#1894 C): sha256 against the pin, and a safe unpack. No network."""
import hashlib
import importlib.util
import io
import tarfile
from pathlib import Path

PATH = Path(__file__).resolve().parents[1] / "images" / "dbt" / "fetch_project.py"
spec = importlib.util.spec_from_file_location("fetch_project", PATH)
fetch_project = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fetch_project)


def archive(tmp_path, members):
    """A ``.tar.gz`` at ``tmp_path/a.tar.gz`` from ``[(TarInfo, bytes or None)]``; returns (url, sha256)."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for info, data in members:
            if data is None:
                tar.addfile(info)
            else:
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
    path = tmp_path / "a.tar.gz"
    path.write_bytes(buffer.getvalue())
    return path.as_uri(), hashlib.sha256(buffer.getvalue()).hexdigest()


def project(*extra):
    return [
        (tarfile.TarInfo("dbt_project.yml"), b"name: shop\nprofile: shop\n"),
        (tarfile.TarInfo("profiles.yml"), b"shop: {}\n"),
        (tarfile.TarInfo("models/a.txt"), b"select 1\n"),
        *extra,
    ]


def run(tmp_path, url, sha256):
    dest = tmp_path / "project"
    code = fetch_project.main(
        {"DBT_PROJECT_URL": url, "DBT_PROJECT_SHA256": sha256},
        archive=str(tmp_path / "download.tar.gz"),
        dest=str(dest),
    )
    return code, dest


def test_a_pinned_archive_is_unpacked(tmp_path, capsys):
    url, sha = archive(tmp_path, project())
    code, dest = run(tmp_path, url, sha)
    assert code == 0
    assert (dest / "models" / "a.txt").read_text() == "select 1\n"
    assert not (tmp_path / "download.tar.gz").exists()
    assert url not in capsys.readouterr().err


def test_other_bytes_than_the_pin_are_refused_and_nothing_is_unpacked(tmp_path, capsys):
    url, _ = archive(tmp_path, project())
    code, dest = run(tmp_path, url, "0" * 64)
    assert code == 2
    assert not dest.exists()
    err = capsys.readouterr().err
    assert "but the pipeline pins " + "0" * 64 in err
    assert url not in err


def test_an_unsafe_member_is_refused(tmp_path, capsys):
    link = tarfile.TarInfo("models/b.txt")
    link.type = tarfile.SYMTYPE
    link.linkname = "/etc/passwd"
    for bad in (
        (tarfile.TarInfo("../escape.txt"), b"x"),
        (tarfile.TarInfo("/abs.txt"), b"x"),
        (link, None),
    ):
        url, sha = archive(tmp_path, project(bad))
        code, dest = run(tmp_path, url, sha)
        assert code == 2, bad[0].name
        assert not dest.exists()
    assert not (tmp_path / "escape.txt").exists()


def test_too_many_members_are_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(fetch_project, "MAX_MEMBERS", 3)
    url, sha = archive(tmp_path, project((tarfile.TarInfo("models/c.txt"), b"x")))
    assert run(tmp_path, url, sha)[0] == 2


def test_an_archive_without_a_profile_is_refused(tmp_path, capsys):
    url, sha = archive(tmp_path, [(tarfile.TarInfo("dbt_project.yml"), b"name: shop\n")])
    assert run(tmp_path, url, sha)[0] == 2
    assert "no profiles.yml" in capsys.readouterr().err


def test_a_missing_pin_is_refused(tmp_path, capsys):
    code = fetch_project.main({}, archive=str(tmp_path / "x"), dest=str(tmp_path / "p"))
    assert code == 2
    assert "DBT_PROJECT_URL and DBT_PROJECT_SHA256" in capsys.readouterr().err


def test_a_download_over_the_limit_is_refused(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(fetch_project, "MAX_ARCHIVE_BYTES", 10)
    url, sha = archive(tmp_path, project())
    code = fetch_project.main(
        {"DBT_PROJECT_URL": url, "DBT_PROJECT_SHA256": sha},
        archive=str(tmp_path / "d.tar.gz"),
        dest=str(tmp_path / "p"),
    )
    assert code == 2
    assert "bigger than 10 bytes" in capsys.readouterr().err
