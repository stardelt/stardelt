"""Tests for stardelt.useragent: the CLI and the API client send their own user agent. No network."""

import io

import stardelt
import stardelt.api as api
from stardelt import cli, useragent


def test_the_session_sends_the_stardelt_user_agent():
    http = useragent.session()
    assert http.headers["User-Agent"] == f"stardelt-cli/{stardelt.__version__} (+https://stardelt.io)"


def test_the_api_client_builds_a_session_with_that_user_agent():
    nova = api.Client(base_url="https://nova.example", token="t")
    assert nova._session.headers["User-Agent"] == useragent.user_agent()


def test_logout_builds_its_session_with_the_helper(monkeypatch, tmp_path):
    built = []
    monkeypatch.setattr(useragent, "session", lambda: built.append(1))
    code = cli.main(
        ["logout"], environ={"HOME": str(tmp_path)}, stdout=io.StringIO(), stderr=io.StringIO(), session=None
    )
    assert code == 0 and built == [1]
