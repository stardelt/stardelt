"""Tests for `stardelt login` (stardelt.login and the login/logout commands). No network: a fake session is the IdP."""

import io
import json
import os
import stat

import pytest
import requests

from stardelt import cli, login
from tests.test_api import CANARY, FakeResponse, FakeSession

ISSUER = "https://id.example/realms/stardelt"
META = {
    "device_authorization_endpoint": ISSUER + "/protocol/openid-connect/auth/device",
    "token_endpoint": ISSUER + "/protocol/openid-connect/token",
}
START = {"device_code": "dc-1", "user_code": "ABCD-EFGH", "verification_uri": ISSUER + "/device", "interval": 0, "expires_in": 600}
PENDING = FakeResponse(400, {"error": "authorization_pending"})
GRANTED = FakeResponse(200, {"access_token": CANARY, "refresh_token": "rt-1", "expires_in": 300})


def idp(*token_answers):
    return FakeSession(FakeResponse(200, META), FakeResponse(200, START), *token_answers)


def stored(home, **fields):
    creds = {
        "issuer": ISSUER, "client_id": "stardelt-dev", "token_endpoint": META["token_endpoint"],
        "access_token": "stored-token", "refresh_token": "rt-old", "expires_at": 4_000_000_000, "host": "https://nova.example",
    }
    creds.update(fields)
    return login.save({"HOME": str(home)}, creds)


def run(argv, session, environ):
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(argv, environ=environ, stdout=out, stderr=err, session=session)
    return code, out.getvalue(), err.getvalue()


def test_the_device_flow_shows_the_code_polls_and_returns_the_tokens():
    session, said, slept = idp(PENDING, PENDING, GRANTED), [], []
    creds = login.device_login(session, ISSUER, "stardelt-dev", said.append, sleep=slept.append, clock=lambda: 1000)
    assert creds["access_token"] == CANARY and creds["refresh_token"] == "rt-1" and creds["expires_at"] == 1300
    assert len(said) == 1 and "ABCD-EFGH" in said[0] and ISSUER + "/device" in said[0]
    assert slept == [0, 0, 0]
    method, url, kwargs = session.calls[-1]
    assert (method, url) == ("POST", META["token_endpoint"])
    assert kwargs["data"] == {
        "grant_type": login.GRANT_DEVICE,
        "device_code": "dc-1",
        "client_id": "stardelt-dev",
        "code_verifier": kwargs["data"]["code_verifier"],
    }
    # The sign-in outlives the browser session: the device request asks for an offline token.
    assert session.calls[1][2]["data"]["scope"] == "openid offline_access"


def test_a_provider_that_refuses_offline_access_falls_back_to_openid():
    session = FakeSession(
        FakeResponse(200, META),
        FakeResponse(400, {"error": "invalid_scope"}),
        FakeResponse(200, START),
        GRANTED,
    )
    said = []
    creds = login.device_login(session, ISSUER, "stardelt-dev", said.append, sleep=lambda s: None, clock=lambda: 1000)
    starts = [call[2]["data"] for call in session.calls if "scope" in call[2].get("data", {})]
    assert [start["scope"] for start in starts] == ["openid offline_access", "openid"]
    assert any("no offline sign-in" in line for line in said)
    assert creds["access_token"] == CANARY and creds["refresh_token"] == "rt-1"


def test_a_person_refused_offline_tokens_approves_again_without_them():
    session = FakeSession(
        FakeResponse(200, META),
        FakeResponse(200, START),
        FakeResponse(400, {"error": "not_allowed"}),
        FakeResponse(200, {**START, "device_code": "dc-2", "user_code": "WXYZ-1234"}),
        GRANTED,
    )
    said = []
    creds = login.device_login(session, ISSUER, "stardelt-dev", said.append, sleep=lambda s: None, clock=lambda: 1000)
    starts = [call[2]["data"] for call in session.calls if "scope" in call[2].get("data", {})]
    assert [start["scope"] for start in starts] == ["openid offline_access", "openid"]
    assert any("may not hold an offline sign-in" in line for line in said)
    assert any("ABCD-EFGH" in line for line in said) and any("WXYZ-1234" in line for line in said)
    assert creds["access_token"] == CANARY and creds["refresh_token"] == "rt-1"


def test_not_allowed_without_offline_access_is_a_login_error():
    session = FakeSession(
        FakeResponse(200, META),
        FakeResponse(200, START),
        FakeResponse(400, {"error": "not_allowed"}),
        FakeResponse(200, {**START, "device_code": "dc-2", "user_code": "WXYZ-1234"}),
        FakeResponse(400, {"error": "not_allowed"}),
    )
    with pytest.raises(login.LoginError, match="not_allowed"):
        login.device_login(session, ISSUER, "stardelt-dev", print, sleep=lambda s: None, clock=lambda: 1000)
    starts = [call for call in session.calls if "scope" in call[2].get("data", {})]
    assert len(starts) == 2


def test_another_refusal_of_the_device_request_is_not_retried_without_offline_access():
    session = FakeSession(FakeResponse(200, META), FakeResponse(400, {"error": "invalid_client"}))
    with pytest.raises(login.LoginError, match="HTTP 400"):
        login.device_login(session, ISSUER, "stardelt-dev", print, sleep=lambda s: None, clock=lambda: 0)
    assert len([call for call in session.calls if "scope" in call[2].get("data", {})]) == 1


def challenge_of(verifier):
    import base64
    import hashlib

    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()


def test_the_request_carries_a_pkce_challenge_and_every_poll_the_matching_verifier():
    session = idp(PENDING, GRANTED)
    login.device_login(session, ISSUER, "stardelt-dev", print, sleep=lambda s: None, clock=lambda: 0)
    start = session.calls[1][2]["data"]
    assert start["client_id"] == "stardelt-dev" and start["code_challenge_method"] == "S256"
    verifiers = [call[2]["data"]["code_verifier"] for call in session.calls[2:]]
    assert len(verifiers) == 2 and len(set(verifiers)) == 1
    assert 43 <= len(verifiers[0]) <= 128
    assert start["code_challenge"] == challenge_of(verifiers[0])
    assert verifiers[0] not in str(start), "the verifier never goes to the device endpoint"


def test_each_login_makes_a_new_verifier():
    first, second = login.pkce(), login.pkce()
    assert first[0] != second[0] and first[1] != second[1]
    assert first[1] == challenge_of(first[0]) and "=" not in first[1] and "+" not in first[1] and "/" not in first[1]


def test_slow_down_makes_the_next_wait_five_seconds_longer():
    slept = []
    login.device_login(idp(FakeResponse(400, {"error": "slow_down"}), GRANTED), ISSUER, "c", print, sleep=slept.append, clock=lambda: 0)
    assert slept == [0, 5]


@pytest.mark.parametrize(
    "answer, message",
    [
        (FakeResponse(400, {"error": "access_denied"}), "refused"),
        (FakeResponse(400, {"error": "expired_token"}), "expired"),
        (FakeResponse(500, {}), "HTTP 500"),
    ],
)
def test_a_refusal_an_expired_code_and_a_broken_provider_are_login_errors(answer, message):
    with pytest.raises(login.LoginError, match=message):
        login.device_login(idp(answer), ISSUER, "c", print, sleep=lambda s: None, clock=lambda: 0)


def test_a_provider_without_the_device_endpoint_is_a_login_error():
    with pytest.raises(login.LoginError, match="device"):
        login.device_login(FakeSession(FakeResponse(200, {"token_endpoint": "x"})), ISSUER, "c", print)


def test_the_credentials_file_is_private_and_forgotten_on_logout(tmp_path):
    environ = {"HOME": str(tmp_path)}
    path = stored(tmp_path)
    assert path == tmp_path / ".config" / "stardelt" / "credentials.json"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600 and stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert login.load(environ)["access_token"] == "stored-token"
    assert login.forget(environ) is True and login.load(environ) is None and login.forget(environ) is False


def test_without_home_or_xdg_nothing_is_read_or_written():
    assert login.credentials_path({}) is None and login.load({}) is None and login.forget({}) is False
    with pytest.raises(login.LoginError):
        login.save({}, {"access_token": "x"})


def test_xdg_config_home_wins_over_home(tmp_path):
    assert login.credentials_path({"XDG_CONFIG_HOME": str(tmp_path / "x"), "HOME": "/h"}) == tmp_path / "x" / "stardelt" / "credentials.json"


def test_a_token_with_time_left_is_returned_without_a_request(tmp_path):
    stored(tmp_path, expires_at=1000 + login.SKEW + 1)
    session = FakeSession()
    assert login.fresh_token({"HOME": str(tmp_path)}, session, clock=lambda: 1000) == "stored-token"
    assert session.calls == []


def test_a_token_about_to_expire_is_renewed_and_the_new_one_is_kept(tmp_path):
    environ = {"HOME": str(tmp_path)}
    stored(tmp_path, expires_at=1000 + login.SKEW - 1)
    session = FakeSession(FakeResponse(200, {"access_token": "renewed", "expires_in": 300}))
    assert login.fresh_token(environ, session, clock=lambda: 1000) == "renewed"
    assert session.calls[0][2]["data"] == {"grant_type": "refresh_token", "refresh_token": "rt-old", "client_id": "stardelt-dev"}
    kept = login.load(environ)
    assert (kept["access_token"], kept["refresh_token"], kept["expires_at"], kept["host"]) == ("renewed", "rt-old", 1300, "https://nova.example")


def test_a_renewal_that_cannot_be_saved_still_returns_the_new_token(tmp_path, monkeypatch, capsys):
    environ = {"HOME": str(tmp_path)}
    stored(tmp_path, expires_at=1000 + login.SKEW - 1)
    session = FakeSession(FakeResponse(200, {"access_token": "renewed", "expires_in": 300}))

    def read_only(*args, **kwargs):
        raise OSError(30, "Read-only file system")

    monkeypatch.setattr(login.os, "replace", read_only)
    assert login.fresh_token(environ, session, clock=lambda: 1000) == "renewed"
    assert "the sign-in could not be saved" in capsys.readouterr().err
    assert login.load(environ)["access_token"] == "stored-token"


def test_a_refused_renewal_and_a_missing_refresh_token_ask_for_a_new_login(tmp_path):
    stored(tmp_path, expires_at=0)
    with pytest.raises(login.LoginError, match="stardelt login"):
        login.fresh_token({"HOME": str(tmp_path)}, FakeSession(FakeResponse(400, {"error": "invalid_grant"})), clock=lambda: 1000)
    stored(tmp_path, expires_at=0, refresh_token=None)
    with pytest.raises(login.LoginError, match="expired"):
        login.fresh_token({"HOME": str(tmp_path)}, FakeSession(), clock=lambda: 1000)


def test_the_login_command_keeps_the_sign_in_and_never_prints_the_token(tmp_path):
    environ = {"HOME": str(tmp_path)}
    code, out, err = run(["--host", "https://nova.example", "login", "--issuer", ISSUER], idp(PENDING, GRANTED), environ)
    assert code == 0 and out == ""
    assert "ABCD-EFGH" in err and "signed in" in err and CANARY not in err
    kept = login.load(environ)
    assert (kept["access_token"], kept["client_id"], kept["host"]) == (CANARY, "stardelt-dev", "https://nova.example")


def test_after_login_commands_use_the_stored_token_and_host(tmp_path):
    stored(tmp_path)
    session = FakeSession(FakeResponse(200, {"user": "analyst"}))
    code, out, err = run(["whoami"], session, {"HOME": str(tmp_path)})
    assert (code, json.loads(out), err) == (0, {"user": "analyst"}, "")
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("GET", "https://nova.example/api/me")
    assert kwargs["headers"] == {"Authorization": "Bearer stored-token"}


def test_the_environment_token_wins_over_the_stored_one(tmp_path):
    stored(tmp_path)
    session = FakeSession(FakeResponse(200, {}))
    environ = {"HOME": str(tmp_path), "STARDELT_TOKEN": CANARY}
    assert run(["whoami"], session, environ)[0] == 0
    assert session.calls[0][2]["headers"] == {"Authorization": f"Bearer {CANARY}"}


def test_logout_forgets_and_a_later_command_needs_authentication(tmp_path):
    stored(tmp_path)
    environ = {"HOME": str(tmp_path), "STARDELT_NOVA_URL": "https://nova.example"}
    assert run(["logout"], FakeSession(), environ)[:1] == (0,)
    code, _, err = run(["whoami"], FakeSession(), environ)
    assert code == 3 and "stardelt login" in err


def test_logout_revokes_the_refresh_token_when_the_provider_can(tmp_path):
    environ = {"HOME": str(tmp_path)}
    stored(tmp_path)
    session = FakeSession(
        FakeResponse(200, dict(META, revocation_endpoint=ISSUER + "/protocol/openid-connect/revoke")),
        FakeResponse(200, {}),
    )
    assert run(["logout"], session, environ)[0] == 0
    assert session.calls[0][:2] == ("GET", ISSUER + "/.well-known/openid-configuration")
    method, url, kwargs = session.calls[1]
    assert (method, url) == ("POST", ISSUER + "/protocol/openid-connect/revoke")
    assert kwargs["data"] == {"token": "rt-old", "token_type_hint": "refresh_token", "client_id": "stardelt-dev"}
    assert login.load(environ) is None


def test_logout_revokes_without_an_injected_session(tmp_path, monkeypatch):
    environ = {"HOME": str(tmp_path)}
    stored(tmp_path)
    session = FakeSession(
        FakeResponse(200, dict(META, revocation_endpoint=ISSUER + "/protocol/openid-connect/revoke")),
        FakeResponse(200, {}),
    )
    monkeypatch.setattr(cli.useragent, "session", lambda: session)
    assert run(["logout"], None, environ)[0] == 0
    assert [call[:2] for call in session.calls] == [
        ("GET", ISSUER + "/.well-known/openid-configuration"),
        ("POST", ISSUER + "/protocol/openid-connect/revoke"),
    ]
    assert login.load(environ) is None


def test_logout_forgets_even_when_the_provider_refuses_or_names_no_revocation_endpoint(tmp_path):
    for index, answer in enumerate((FakeResponse(200, META), FakeResponse(500, {}))):
        home = tmp_path / f"home-{index}"
        stored(home)
        session = FakeSession(answer)
        assert run(["logout"], session, {"HOME": str(home)})[0] == 0
        assert login.load({"HOME": str(home)}) is None


def test_login_without_an_issuer_is_a_usage_error(tmp_path):
    session = FakeSession()
    code, _, err = run(["login"], session, {"HOME": str(tmp_path)})
    assert (code, session.calls) == (2, []) and "--issuer" in err


def test_a_stored_sign_in_that_cannot_be_renewed_exits_3(tmp_path):
    stored(tmp_path, expires_at=0, refresh_token=None)
    code, out, err = run(["whoami"], FakeSession(), {"HOME": str(tmp_path)})
    assert (code, out) == (3, "") and "stardelt login" in err


NOVA = "https://nova.example"
NOVA_CONFIG = {"mode": "oidc", "issuer": ISSUER, "deviceClientId": "cli-1"}


def asking_nova(config, *token_answers):
    return FakeSession(FakeResponse(200, config), FakeResponse(200, META), FakeResponse(200, START), *token_answers)


def test_login_without_an_issuer_asks_nova_and_uses_the_client_it_names(tmp_path):
    environ = {"HOME": str(tmp_path)}
    session = asking_nova(NOVA_CONFIG, GRANTED)
    code, out, err = run(["--host", NOVA, "login"], session, environ)
    assert (code, out) == (0, "") and "ABCD-EFGH" in err and CANARY not in err
    assert session.calls[0][:2] == ("GET", NOVA + "/api/auth/config")
    assert session.calls[1][:2] == ("GET", ISSUER + "/.well-known/openid-configuration")
    assert session.calls[2][2]["data"]["client_id"] == "cli-1"
    kept = login.load(environ)
    assert (kept["issuer"], kept["client_id"], kept["host"]) == (ISSUER, "cli-1", NOVA)


def test_the_client_flag_wins_and_a_missing_client_falls_back_to_the_default(tmp_path):
    session = asking_nova(NOVA_CONFIG, GRANTED)
    run(["--host", NOVA, "login", "--client-id", "mine"], session, {"HOME": str(tmp_path)})
    assert session.calls[2][2]["data"]["client_id"] == "mine"
    session = asking_nova(dict(NOVA_CONFIG, deviceClientId=None), GRANTED)
    run(["--host", NOVA, "login"], session, {"HOME": str(tmp_path)})
    assert session.calls[2][2]["data"]["client_id"] == "stardelt-dev"


def test_an_issuer_given_means_nova_is_not_asked(tmp_path):
    session = idp(GRANTED)
    run(["--host", NOVA, "login", "--issuer", ISSUER], session, {"HOME": str(tmp_path)})
    assert session.calls[0][1] == ISSUER + "/.well-known/openid-configuration"
    assert all("/api/auth/config" not in call[1] for call in session.calls)


@pytest.mark.parametrize(
    "config",
    [
        {"mode": "dev", "issuer": None, "deviceClientId": None},
        {"mode": "dev", "issuer": ISSUER, "deviceClientId": None},
        {"mode": "oidc", "issuer": "", "deviceClientId": "cli-1"},
    ],
)
def test_a_nova_without_sign_in_is_an_authentication_error_and_nothing_is_kept(tmp_path, config):
    environ = {"HOME": str(tmp_path)}
    code, out, err = run(["--host", NOVA, "login"], FakeSession(FakeResponse(200, config)), environ)
    assert (code, out) == (3, "") and "does not name an identity provider" in err
    assert login.load(environ) is None


def test_a_nova_that_cannot_be_reached_is_named_in_the_error(tmp_path):
    class Down:
        def request(self, method, url, **kwargs):
            raise requests.ConnectionError("down")

    code, _, err = run(["--host", NOVA, "login"], Down(), {"HOME": str(tmp_path)})
    assert code == 1 and f"cannot reach {NOVA}" in err


FEDERATED_FORM = {
    "grant_type": "client_credentials",
    "client_id": "stardelt-deploy",
    "scope": "openid",
    "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
    "client_assertion": "ci-token-1",
}
FEDERATED_ANSWER = FakeResponse(200, {"access_token": CANARY, "expires_in": 300})


def test_federated_login_posts_the_assertion():
    session = FakeSession(FakeResponse(200, META), FEDERATED_ANSWER)
    creds = login.federated_login(session, ISSUER, "stardelt-deploy", "ci-token-1", clock=lambda: 1000)
    assert creds == {
        "issuer": ISSUER,
        "client_id": "stardelt-deploy",
        "token_endpoint": META["token_endpoint"],
        "access_token": CANARY,
        "refresh_token": None,
        "expires_at": 1300,
    }
    assert session.calls[-1][2]["data"] == FEDERATED_FORM


def test_login_federated_stores_the_variable_not_the_token(tmp_path):
    environ = {"HOME": str(tmp_path), "STARDELT_CI_TOKEN": "ci-token-1"}
    session = FakeSession(FakeResponse(200, META), FEDERATED_ANSWER)
    code, out, err = run(["login", "--federated", "--issuer", ISSUER, "--client-id", "stardelt-deploy"], session, environ)
    assert code == 0
    kept = json.loads(login.credentials_path(environ).read_text())
    assert kept["federated"] == {"env": "STARDELT_CI_TOKEN"} and kept["refresh_token"] is None
    assert "ci-token-1" not in out and "ci-token-1" not in err and "ci-token-1" not in json.dumps(kept)


def test_login_federated_without_the_ci_token_is_usage(tmp_path):
    environ = {"HOME": str(tmp_path)}
    session = FakeSession()
    code, _, err = run(["login", "--federated", "--issuer", ISSUER, "--client-id", "stardelt-deploy"], session, environ)
    assert (code, session.calls) == (cli.USAGE, []) and "STARDELT_CI_TOKEN" in err


def test_federated_login_does_not_take_novas_device_client(tmp_path):
    environ = {"HOME": str(tmp_path), "STARDELT_CI_TOKEN": "ci-token-1"}
    session = asking_nova(NOVA_CONFIG)
    code, _, err = run(["--host", NOVA, "login", "--federated"], session, environ)
    assert code == cli.USAGE and "needs --client-id" in err
    assert len(session.calls) == 1 and session.calls[0][0] == "GET" and session.calls[0][1].endswith("/api/auth/config")


def test_fresh_token_re_mints_a_federated_sign_in(tmp_path):
    stored(tmp_path, expires_at=1, refresh_token=None, federated={"env": "STARDELT_CI_TOKEN"})
    session = FakeSession(FakeResponse(200, META), FEDERATED_ANSWER)
    environ = {"HOME": str(tmp_path), "STARDELT_CI_TOKEN": "ci-token-2"}
    assert login.fresh_token(environ, session, clock=lambda: 1000) == CANARY
    assert login.load(environ)["federated"] == {"env": "STARDELT_CI_TOKEN"}


def test_direct_login_keeps_the_ci_token_and_needs_no_request():
    creds = login.direct_login("ghs_assertion", clock=lambda: 1000.0)
    assert creds["access_token"] == "ghs_assertion"
    assert creds["expires_at"] == 1240
    assert creds["refresh_token"] is None


def test_fresh_token_direct_reads_the_env_without_a_provider_call(tmp_path, monkeypatch):
    stored(tmp_path, expires_at=1, refresh_token=None, federated={"env": "STARDELT_CI_TOKEN", "direct": True})

    class Exploding:
        def request(self, method, url, **kwargs):
            raise AssertionError(f"a direct sign-in must make no request ({method} {url})")

    environ = {"HOME": str(tmp_path), "STARDELT_CI_TOKEN": "ghs_new"}
    assert login.fresh_token(environ, Exploding(), clock=lambda: 1000) == "ghs_new"


def test_fresh_token_refuses_when_the_ci_token_is_gone(tmp_path):
    stored(tmp_path, expires_at=1, refresh_token=None, federated={"env": "STARDELT_CI_TOKEN"})
    with pytest.raises(login.LoginError, match="STARDELT_CI_TOKEN"):
        login.fresh_token({"HOME": str(tmp_path)}, FakeSession(), clock=lambda: 1000)


SECRET_FORM = {
    "grant_type": "client_credentials",
    "client_id": "sp-nightly",
    "client_secret": "sp-secret-1",
    "scope": "openid",
}


def test_secret_login_posts_the_client_secret():
    session = FakeSession(FakeResponse(200, META), FEDERATED_ANSWER)
    creds = login.secret_login(session, ISSUER, "sp-nightly", "sp-secret-1", clock=lambda: 1000)
    assert creds["access_token"] == CANARY and creds["refresh_token"] is None and creds["expires_at"] == 1300
    assert session.calls[-1][2]["data"] == SECRET_FORM


def test_secret_login_refused_names_the_client_not_the_secret():
    session = FakeSession(FakeResponse(200, META), FakeResponse(401, {"error": "unauthorized_client"}))
    with pytest.raises(login.LoginError) as refused:
        login.secret_login(session, ISSUER, "sp-nightly", "sp-secret-1")
    assert "sp-nightly" in str(refused.value) and "unauthorized_client" in str(refused.value)
    assert "sp-secret-1" not in str(refused.value)


def test_login_with_a_client_secret_stores_the_variable_not_the_secret(tmp_path):
    environ = {"HOME": str(tmp_path), "STARDELT_CLIENT_SECRET": "sp-secret-1"}
    session = FakeSession(FakeResponse(200, META), FEDERATED_ANSWER)
    code, out, err = run(
        ["login", "--issuer", ISSUER, "--client-id", "sp-nightly", "--client-secret-env", "STARDELT_CLIENT_SECRET"],
        session,
        environ,
    )
    assert code == 0 and "service principal" in err
    kept = json.loads(login.credentials_path(environ).read_text())
    assert kept["service"] == {"env": "STARDELT_CLIENT_SECRET"} and kept["refresh_token"] is None
    assert "sp-secret-1" not in out and "sp-secret-1" not in err and "sp-secret-1" not in json.dumps(kept)


def test_login_with_a_client_secret_needs_the_variable_and_the_client(tmp_path):
    session = FakeSession()
    code, _, err = run(
        ["login", "--issuer", ISSUER, "--client-id", "sp-nightly", "--client-secret-env", "STARDELT_CLIENT_SECRET"],
        session,
        {"HOME": str(tmp_path)},
    )
    assert (code, session.calls) == (cli.USAGE, []) and "STARDELT_CLIENT_SECRET" in err
    code, _, err = run(
        ["login", "--issuer", ISSUER, "--client-secret-env", "STARDELT_CLIENT_SECRET"],
        session,
        {"HOME": str(tmp_path), "STARDELT_CLIENT_SECRET": "sp-secret-1"},
    )
    assert (code, session.calls) == (cli.USAGE, []) and "needs --client-id" in err
    code, _, err = run(
        ["login", "--issuer", ISSUER, "--client-id", "x", "--federated", "--client-secret-env", "S"],
        session,
        {"HOME": str(tmp_path), "S": "v", "STARDELT_CI_TOKEN": "t"},
    )
    assert code == cli.USAGE and "not both" in err


def test_fresh_token_signs_a_service_principal_in_again(tmp_path):
    stored(tmp_path, expires_at=1, refresh_token=None, service={"env": "STARDELT_CLIENT_SECRET"})
    session = FakeSession(FakeResponse(200, META), FEDERATED_ANSWER)
    environ = {"HOME": str(tmp_path), "STARDELT_CLIENT_SECRET": "sp-secret-2"}
    assert login.fresh_token(environ, session, clock=lambda: 1000) == CANARY
    assert login.load(environ)["service"] == {"env": "STARDELT_CLIENT_SECRET"}
    assert session.calls[-1][2]["data"]["client_secret"] == "sp-secret-2"


def test_fresh_token_refuses_when_the_client_secret_is_gone(tmp_path):
    stored(tmp_path, expires_at=1, refresh_token=None, service={"env": "STARDELT_CLIENT_SECRET"})
    with pytest.raises(login.LoginError) as gone:
        login.fresh_token({"HOME": str(tmp_path)}, FakeSession(), clock=lambda: 1000)
    assert "STARDELT_CLIENT_SECRET" in str(gone.value)
