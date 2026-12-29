"""Tests for stardelt.volumes (files in a Volume through Nova's gateway). No network."""

import pytest

import stardelt
import stardelt.api as api
import stardelt.volumes as volumes
from tests.test_api import CANARY, FakeResponse, FakeSession


class BytesResponse(FakeResponse):
    def __init__(self, content, status=200):
        super().__init__(status=status)
        self.content = content


def client(*responses):
    session = FakeSession(*responses)
    return api.Client(base_url="https://nova.example", token=CANARY, session=session), session


def test_ls_follows_the_cursor():
    c, session = client(
        FakeResponse(payload={
            "prefix": "raw/",
            "folders": ["raw/2026/"],
            "files": [{"path": "raw/a.csv", "size": 3, "lastModified": None}],
            "nextCursor": "c2",
        }),
        FakeResponse(payload={
            "prefix": "raw/",
            "folders": [],
            "files": [{"path": "raw/b.csv", "size": 4, "lastModified": None}],
            "nextCursor": None,
        }),
    )
    v = volumes.Volume("landing", client=c)
    assert [e["path"] for e in v.ls("raw/")] == ["raw/2026/", "raw/a.csv", "raw/b.csv"]
    assert session.calls[0][:2] == ("GET", "https://nova.example/api/volumes/landing/list")
    assert session.calls[0][2]["params"] == {"prefix": "raw/"}
    assert session.calls[1][2]["params"] == {"prefix": "raw/", "cursor": "c2"}


def test_read_returns_bytes_and_quotes_the_path():
    c, session = client(BytesResponse(b"a,b\n1,2\n"))
    v = volumes.Volume("landing", client=c)
    assert v.read("raw/my file.csv") == b"a,b\n1,2\n"
    assert session.calls[0][:2] == ("GET", "https://nova.example/api/volumes/landing/files/raw/my%20file.csv")


def test_read_csv_is_a_dataframe():
    c, _ = client(BytesResponse(b"order_id,amount_eur\n1001,129.90\n"))
    v = volumes.Volume("landing", client=c)
    frame = v.read_csv("sample-orders.csv")
    assert list(frame.columns) == ["order_id", "amount_eur"]
    assert len(frame) == 1


def test_write_puts_text_as_utf8():
    c, session = client(FakeResponse(payload={}))
    v = volumes.Volume("landing", client=c)
    v.write("out/a.csv", "a,b\n")
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("PUT", "https://nova.example/api/volumes/landing/files/out/a.csv")
    assert kwargs["data"] == b"a,b\n"
    assert kwargs["headers"]["Content-Type"] == "application/octet-stream"
    assert kwargs["headers"]["Authorization"] == f"Bearer {CANARY}"
    assert "params" not in kwargs


def test_open_w_uploads_once_on_close_and_never_on_error():
    c, session = client(FakeResponse(payload={}))
    v = volumes.Volume("landing", client=c)
    with v.open("x.txt", "w") as f:
        f.write("hi")
    assert len(session.calls) == 1
    assert session.calls[0][:2] == ("PUT", "https://nova.example/api/volumes/landing/files/x.txt")
    assert session.calls[0][2]["data"] == b"hi"

    c2, session2 = client(FakeResponse(payload={}))
    v2 = volumes.Volume("landing", client=c2)
    with pytest.raises(RuntimeError):
        with v2.open("x.txt", "w") as f:
            f.write("hi")
            raise RuntimeError("boom")
    assert session2.calls == []


def test_a_refused_verb_names_the_volume_and_the_verb():
    c, _ = client(FakeResponse(status=403, payload={"error": "no write grant"}))
    v = volumes.Volume("landing", client=c)
    with pytest.raises(PermissionError, match=r"you may not write volume 'landing'"):
        v.write("a.csv", b"x")


def test_a_missing_file_is_file_not_found():
    c, _ = client(FakeResponse(status=404, payload={"error": "no such file"}))
    v = volumes.Volume("landing", client=c)
    with pytest.raises(FileNotFoundError):
        v.read("missing.csv")


def test_an_expired_sign_in_stays_an_api_error_without_the_token():
    c, _ = client(FakeResponse(status=401, payload={"error": "token expired"}))
    v = volumes.Volume("landing", client=c)
    with pytest.raises(api.StardeltApiError) as caught:
        v.read("a.csv")
    assert caught.value.status == 401
    assert CANARY not in str(caught.value)


def test_bad_names_and_paths_are_refused_before_a_request():
    c, session = client()
    with pytest.raises(ValueError):
        volumes.Volume("a/b", client=c)
    v = volumes.Volume("landing", client=c)
    with pytest.raises(ValueError):
        v.read("")
    with pytest.raises(ValueError):
        v.read("raw/")
    assert session.calls == []
    assert "volume" in stardelt.__all__


def test_move_posts_paths_and_the_overwrite_flag():
    answer = {"from": "raw/", "to": "archive/", "moved": [{"from": "raw/a.csv", "to": "archive/a.csv"}]}
    c, session = client(FakeResponse(payload=answer))
    v = volumes.Volume("landing", client=c)
    assert v.move("raw/", "archive/") == answer
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("POST", "https://nova.example/api/volumes/landing/move")
    assert kwargs["json"] == {"from": "raw/", "to": "archive/"}
    assert kwargs["headers"]["Authorization"] == f"Bearer {CANARY}"

    c2, session2 = client(FakeResponse(payload=answer))
    v2 = volumes.Volume("landing", client=c2)
    v2.move("a.csv", "b.csv", overwrite=True)
    assert session2.calls[0][2]["json"] == {"from": "a.csv", "to": "b.csv", "overwrite": True}


def test_move_refusals_map_to_python_errors():
    c, _ = client(FakeResponse(status=403, payload={"error": "your grant does not include write"}))
    v = volumes.Volume("landing", client=c)
    with pytest.raises(PermissionError, match=r"you may not write volume 'landing'"):
        v.move("a.csv", "b.csv")

    c2, _ = client(FakeResponse(status=409, payload={"error": "already has b.csv", "code": "file_exists"}))
    v2 = volumes.Volume("landing", client=c2)
    with pytest.raises(FileExistsError):
        v2.move("a.csv", "b.csv")

    c3, _ = client(FakeResponse(status=404, payload={"error": "no file a.csv", "code": "file_not_found"}))
    v3 = volumes.Volume("landing", client=c3)
    with pytest.raises(FileNotFoundError):
        v3.move("a.csv", "b.csv")


def test_overwrite_sends_the_flag_and_an_existing_file_is_file_exists_error():
    c, _ = client(FakeResponse(status=409, payload={
        "error": "volume landing already has a.csv; send overwrite=true to replace it",
        "code": "file_exists",
    }))
    v = volumes.Volume("landing", client=c)
    with pytest.raises(FileExistsError):
        v.write("a.csv", b"x")
    c2, session2 = client(FakeResponse(payload={}))
    v2 = volumes.Volume("landing", client=c2)
    v2.write("a.csv", b"x", overwrite=True)
    assert session2.calls[0][2]["params"] == {"overwrite": "true"}
