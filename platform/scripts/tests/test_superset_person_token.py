"""Superset accepts a person's exchanged `aud: superset` token, and nothing else (#3060, #3072).

`StardeltSecurityManager.request_loader` in `helm-values/superset.yaml` (`configOverrides.oauth`) is
the only new way into Superset that #3060 adds, so every token it must refuse has its own test.
The block runs here as Superset runs it: the YAML string is executed with two stand-in modules
(`flask_appbuilder.const`, `superset.security`) and the real PyJWT, the version the Superset image
ships (2.10.1). The realm's key set is the loader's own `PyJWKClient`, fed a local key set.

Needs PyJWT with its crypto extra: `pip install 'PyJWT[crypto]==2.10.1'` (Platform CI installs it).
"""

import json
import logging
import os
import pathlib
import sys
import time
import types
import unittest
from unittest import mock

import jwt
import yaml
from cryptography.hazmat.primitives.asymmetric import rsa

REPO = pathlib.Path(__file__).resolve().parents[2]
VALUES = REPO / "helm-values" / "superset.yaml"
TWIN = REPO.parent / "operator" / "crates" / "stardelt-operator" / "src" / "superset_oidc.py"
ISSUER = "https://id.example.test/realms/stardelt"
KID = "realm-key-1"


def _key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


REALM_KEY = _key()
OTHER_KEY = _key()


def _jwks(*pairs):
    keys = []
    for kid, private in pairs:
        jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private.public_key()))
        jwk.update({"kid": kid, "use": "sig", "alg": "RS256"})
        keys.append(jwk)
    return {"keys": keys}


def claims(**overrides):
    now = int(time.time())
    base = {
        "iss": ISSUER,
        "aud": "superset",
        "azp": "nova",
        "typ": "Bearer",
        "sub": "5f0c6b1e-0000-4000-8000-000000000001",
        "exp": now + 300,
        "iat": now,
        "email": "demo@example.test",
        "given_name": "Demo",
        "family_name": "User",
        "groups": ["stardelt-users", "demo"],
    }
    base.update(overrides)
    return {k: v for k, v in base.items() if v is not None}


def sign(payload, key=REALM_KEY, kid=KID, alg="RS256"):
    return jwt.encode(payload, key, algorithm=alg, headers={"kid": kid})


class FakeBase:
    """`superset.security.SupersetSecurityManager`: its own loader answers the sentinel."""

    def request_loader(self, request):
        return "superset's own loader"


def load_block(clients=None):
    """Execute `configOverrides.oauth` with Keycloak configured, as `superset_config.py` does."""
    source = yaml.safe_load(VALUES.read_text())["configOverrides"]["oauth"]
    const = types.ModuleType("flask_appbuilder.const")
    const.AUTH_DB, const.AUTH_OAUTH = 1, 4
    security = types.ModuleType("superset.security")
    security.SupersetSecurityManager = FakeBase
    modules = {
        "flask_appbuilder": types.ModuleType("flask_appbuilder"),
        "flask_appbuilder.const": const,
        "superset": types.ModuleType("superset"),
        "superset.security": security,
    }
    env = {"STARDELT_OIDC_ISSUER": ISSUER, "STARDELT_SUPERSET_CLIENT_SECRET": "client-secret"}
    namespace = {}
    with mock.patch.dict(sys.modules, modules), mock.patch.dict(os.environ, env):
        os.environ.pop("STARDELT_AUTH_LOCAL_ONLY", None)
        os.environ.pop("STARDELT_SUPERSET_TOKEN_CLIENTS", None)
        if clients is not None:
            os.environ["STARDELT_SUPERSET_TOKEN_CLIENTS"] = clients
        exec(compile(source, "superset_config_oauth", "exec"), namespace)
    return namespace


class PersonTokenTest(unittest.TestCase):
    def setUp(self):
        self.ns = load_block()
        self.jwks = self.ns["_stardelt_jwks"]
        self.fetches = 0

        def fetch():
            self.fetches += 1
            return _jwks((KID, REALM_KEY))

        self.jwks.fetch_data = fetch
        self.sm = self.ns["StardeltSecurityManager"]()
        self.sm.auth_user_oauth = mock.Mock(return_value="the person's row")
        self.sm._rename_alias_row = mock.Mock()

    def load(self, token=None, header=None):
        headers = {}
        if header is not None:
            headers["Authorization"] = header
        elif token is not None:
            headers["Authorization"] = "Bearer " + token
        return self.sm.request_loader(types.SimpleNamespace(headers=headers))

    def refused(self, token, reason):
        with self.assertLogs("stardelt.superset.bearer", logging.WARNING) as logs:
            self.assertIsNone(self.load(token))
        self.assertIn("bearer refused: " + reason, logs.output[0])
        self.assertNotIn(token, "\n".join(logs.output))
        self.sm.auth_user_oauth.assert_not_called()

    # --- accepted ---------------------------------------------------------------------------

    def test_an_exchanged_token_is_the_person_with_the_browser_sign_ins_user_info(self):
        self.assertEqual(self.load(sign(claims())), "the person's row")
        self.sm.auth_user_oauth.assert_called_once_with(
            {
                "username": "5f0c6b1e-0000-4000-8000-000000000001",
                "first_name": "Demo",
                "last_name": "User",
                "email": "demo@example.test",
                "role_keys": ["stardelt-users", "demo"],
            }
        )
        self.sm._rename_alias_row.assert_called_once_with(
            "5f0c6b1e-0000-4000-8000-000000000001", "demo@example.test"
        )

    def test_an_audience_list_that_holds_superset_is_accepted(self):
        self.assertEqual(self.load(sign(claims(aud=["superset", "trino"]))), "the person's row")

    def test_the_key_set_is_the_realms_and_is_fetched_once(self):
        self.assertEqual(self.jwks.uri, ISSUER + "/protocol/openid-connect/certs")
        self.load(sign(claims()))
        self.load(sign(claims()))
        self.assertEqual(self.fetches, 1)

    # --- not ours: Superset's own check answers -----------------------------------------------

    def test_no_authorization_header_goes_to_supersets_loader(self):
        self.assertEqual(self.load(), "superset's own loader")
        self.assertEqual(self.fetches, 0)

    def test_a_basic_header_goes_to_supersets_loader(self):
        self.assertEqual(self.load(header="Basic ZGVtbzpkZW1v"), "superset's own loader")

    def test_an_empty_bearer_goes_to_supersets_loader(self):
        self.assertEqual(self.load(header="Bearer "), "superset's own loader")

    def test_supersets_own_hs256_token_goes_to_supersets_loader_without_a_key_fetch(self):
        token = jwt.encode({"sub": "7", "type": "access"}, "superset-secret-key", algorithm="HS256")
        self.assertEqual(self.load(token), "superset's own loader")
        self.assertEqual(self.fetches, 0)
        self.sm.auth_user_oauth.assert_not_called()

    def test_an_unsigned_alg_none_token_is_never_the_person(self):
        token = jwt.encode(claims(), None, algorithm="none")
        self.assertEqual(self.load(token), "superset's own loader")
        self.assertEqual(self.fetches, 0)
        self.sm.auth_user_oauth.assert_not_called()

    def test_text_that_is_not_a_token_goes_to_supersets_loader(self):
        self.assertEqual(self.load("not-a-jwt"), "superset's own loader")
        self.sm.auth_user_oauth.assert_not_called()

    # --- refused: every check has its own case -------------------------------------------------

    def test_a_token_signed_by_another_key_with_the_realms_kid_is_refused(self):
        self.refused(sign(claims(), key=OTHER_KEY), "InvalidSignatureError")

    def test_a_token_whose_kid_is_not_in_the_realm_is_refused(self):
        self.refused(sign(claims(), key=OTHER_KEY, kid="stranger"), "PyJWKClientError")

    def test_a_tampered_payload_is_refused(self):
        head, _, signature = sign(claims()).split(".")
        forged = jwt.utils.base64url_encode(json.dumps(claims(sub="admin")).encode()).decode()
        self.refused(".".join([head, forged, signature]), "InvalidSignatureError")

    def test_an_expired_token_is_refused(self):
        self.refused(sign(claims(exp=int(time.time()) - 5)), "ExpiredSignatureError")

    def test_a_token_without_exp_is_refused(self):
        self.refused(sign(claims(exp=None)), "MissingRequiredClaimError")

    def test_a_token_for_another_audience_is_refused(self):
        self.refused(sign(claims(aud="trino")), "InvalidAudienceError")

    def test_a_token_without_aud_is_refused(self):
        self.refused(sign(claims(aud=None)), "MissingRequiredClaimError")

    def test_a_token_from_another_issuer_is_refused(self):
        self.refused(sign(claims(iss="https://id.example.test/realms/other")), "InvalidIssuerError")

    def test_a_token_without_sub_is_refused(self):
        self.refused(sign(claims(sub=None)), "MissingRequiredClaimError")

    def test_a_token_with_an_empty_sub_is_refused(self):
        self.refused(sign(claims(sub=" ")), "sub is empty")

    def test_an_id_token_is_refused(self):
        self.refused(sign(claims(typ="ID")), "typ is not Bearer")

    def test_a_token_issued_to_another_client_is_refused(self):
        self.refused(sign(claims(azp="superset")), "azp is not an allowed client")

    def test_a_token_without_groups_is_refused(self):
        self.refused(sign(claims(groups=None)), "groups is not a list of names")

    def test_a_token_whose_groups_is_not_a_list_of_names_is_refused(self):
        self.refused(sign(claims(groups="stardelt-admins")), "groups is not a list of names")

    def test_a_key_set_that_cannot_be_fetched_refuses(self):
        def unreachable():
            raise jwt.PyJWKClientConnectionError("connection refused")

        self.jwks.fetch_data = unreachable
        self.refused(sign(claims()), "PyJWKClientConnectionError")

    def test_an_inactive_or_unregistered_person_is_none(self):
        self.sm.auth_user_oauth.return_value = None
        self.assertIsNone(self.load(sign(claims())))

    # --- configuration -------------------------------------------------------------------------

    def test_nova_is_the_only_client_unless_the_variable_names_more(self):
        self.assertEqual(self.ns["_stardelt_token_clients"], frozenset({"nova"}))
        wider = load_block(clients="nova, nova-agent")
        self.assertEqual(wider["_stardelt_token_clients"], frozenset({"nova", "nova-agent"}))

    def test_the_operator_twin_carries_the_same_block(self):
        platform = yaml.safe_load(VALUES.read_text())["configOverrides"]["oauth"]
        twin = TWIN.read_text()
        self.assertEqual(twin[twin.index("import os\n"):], platform)


if __name__ == "__main__":
    unittest.main()
