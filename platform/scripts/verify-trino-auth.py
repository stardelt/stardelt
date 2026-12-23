#!/usr/bin/env python3
"""Mint a real Keycloak access token for one user through the OAuth2 device
grant (client `trino`) and prove Trino authenticates it as that user.

Called by scripts/verify-trino-auth.sh, which provides:

    ISSUER           https://id.<baseDomain>/realms/stardelt
    TRINO_URL        public Trino origin, e.g. https://trino.<baseDomain>
    USER, PASSWORD   the realm user to prove
    CLIENT_SECRET_FILE   file holding the `trino` client secret (never argv)
    GROUP_PRINCIPAL  which claim Trino uses as the engine user: `sub` (default,
                     the Keycloak user id, the state after `make
                     catalog-enforce`) or `username` (`preferred_username`,
                     the state before it). platform#311.

`MINT_ONLY=1` stops after the device grant and writes the access token to
`TOKEN_FILE` (mode 600) instead of querying Trino — used by
scripts/verify-trino-tls.sh, which sends the token from inside the cluster.

Exits non-zero unless Trino answers `select current_user` with exactly the
principal the platform configured (the token's `sub`, or its
`preferred_username`).

Keycloak's device-approval page is plain HTML forms, so this drives it with
urllib only: no browser and no direct-access grant (which the realm keeps off).
"""
import base64
import http.cookiejar
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from lib.trino_groups import groups_for

ISSUER = os.environ["ISSUER"].rstrip("/")
TRINO = os.environ.get("TRINO_URL", "").rstrip("/")
USER = os.environ["USER"]
PASSWORD = os.environ["PASSWORD"]
CLIENT_SECRET = open(os.environ["CLIENT_SECRET_FILE"]).read().strip()
MINT_ONLY = os.environ.get("MINT_ONLY", "") not in ("", "0")
PRINCIPAL = os.environ.get("GROUP_PRINCIPAL", "sub")
TOKEN_FILE = os.environ.get("TOKEN_FILE", "")

FORM = re.compile(r"<form[^>]*>.*?</form>", re.S)
INPUT = re.compile(r'name="([^"]+)" value="([^"]*)"')
ACTION = re.compile(r'action="([^"]+)"')

jar = http.cookiejar.CookieJar()
opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
opener.addheaders = [("User-Agent", "stardelt-verify/1.0")]


def get(url):
    with opener.open(urllib.request.Request(url)) as r:
        return r.geturl(), r.read().decode("utf-8", "replace")


def post(url, data):
    body = urllib.parse.urlencode(data).encode()
    with opener.open(urllib.request.Request(url, data=body, method="POST")) as r:
        return r.geturl(), r.read().decode("utf-8", "replace")


def form(resource_url, html):
    """(absolute action URL, {input name: value}) of the only form on the page."""
    match = FORM.search(html)
    if not match:
        sys.exit(f"no form on {resource_url}: {html[:200]}")
    origin = "https://" + urllib.parse.urlsplit(resource_url).netloc
    action = ACTION.search(match.group(0)).group(1).replace("&amp;", "&")
    return (origin + action if action.startswith("/") else action), dict(INPUT.findall(match.group(0)))


def token_endpoint(data):
    """POST the token endpoint, returning the JSON body for both 2xx and 4xx."""
    req = urllib.request.Request(
        f"{ISSUER}/protocol/openid-connect/token", data=urllib.parse.urlencode(data).encode(), method="POST"
    )
    try:
        with opener.open(req) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        return json.loads(e.read().decode())


# 1. Device authorization request for client `trino`.
req = urllib.request.Request(
    f"{ISSUER}/protocol/openid-connect/auth/device",
    data=urllib.parse.urlencode({"client_id": "trino", "client_secret": CLIENT_SECRET, "scope": "openid"}).encode(),
    method="POST",
)
try:
    with opener.open(req) as r:
        device = json.load(r)
except urllib.error.HTTPError as e:
    sys.exit(f"device authorization failed: {e.code} {e.read().decode()[:200]}")

# 2. Approve it as the user: login form, then the consent form.
url, html = get(device["verification_uri_complete"])
action, inputs = form(url, html)
inputs.update({"username": USER, "password": PASSWORD, "credentialId": ""})
url, html = post(action, inputs)
action, inputs = form(url, html)
inputs["accept"] = "Yes"
post(action, inputs)

# 3. Exchange the device code for the user's own access token.
token = None
for _ in range(20):
    token = token_endpoint({"client_id": "trino", "client_secret": CLIENT_SECRET, "scope": "openid",
                            "device_code": device["device_code"],
                            "grant_type": "urn:ietf:params:oauth:grant-type:device_code"})
    if "access_token" in token:
        break
    if token.get("error") not in ("authorization_pending", "slow_down"):
        sys.exit(f"token endpoint refused: {token}")
    time.sleep(5 if token.get("error") == "slow_down" else 2)
if not token or "access_token" not in token:
    sys.exit("device authorization was never approved")

claims = json.loads(base64.urlsafe_b64decode(token["access_token"].split(".")[1] + "=="))
print("  token: aud=%s azp=%s preferred_username=%s"
      % (claims.get("aud"), claims.get("azp"), claims.get("preferred_username")))

if TOKEN_FILE:
    # Written for the caller (a 0700 temp dir), never printed.
    umask = os.umask(0o077)
    try:
        with open(TOKEN_FILE, "w") as f:
            f.write(token["access_token"])
    finally:
        os.umask(umask)
if MINT_ONLY:
    sys.exit(0)

# 4. Use that token at Trino and follow the statement to completion. The poll
#    requests deliberately carry no credentials: the nextUri token is the
#    capability, which is why Nova's existing poller keeps working.
hdr = {"Authorization": "Bearer " + token["access_token"], "Content-Type": "text/plain"}
with opener.open(urllib.request.Request(TRINO + "/v1/statement", data=b"select current_user as who",
                                        headers=hdr, method="POST")) as r:
    body = json.load(r)
if not body.get("id"):
    sys.exit(f"Trino refused the token: {json.dumps(body)[:200]}")
print("  query id: %s" % body["id"])
rows = []
while True:
    rows.extend(body.get("data") or [])
    if not body.get("nextUri"):
        break
    with opener.open(urllib.request.Request(body["nextUri"])) as r:
        body = json.load(r)
print("  rows: %s" % rows)
# The engine user is one string from this token (platform#311): the `sub` with
# `principal-field=sub`, the `preferred_username` before it. Comparing with the
# login name alone would fail the moment the switch is on — and pass a session
# that authenticated as somebody else.
if PRINCIPAL not in ("sub", "username"):
    sys.exit(f"GROUP_PRINCIPAL must be 'sub' or 'username', not {PRINCIPAL!r}")
expected = claims.get("sub") if PRINCIPAL == "sub" else claims.get("preferred_username")
if not expected:
    sys.exit(f"the token carries no {PRINCIPAL!r} claim")
# `claims` is the undocumented, unverified payload: enough to name the expected
# string, while Trino is the one that verified the signature.
if rows != [[expected]]:
    sys.exit(f"Trino did not authenticate the token as {expected!r} "
             f"({PRINCIPAL} of {USER!r}): {rows}")

# The engine's groups come from the file group provider, not from the token
# (platform#125, stardelt/stardelt#1491). A rule keyed on a group (#50) matches
# nothing when this path is broken, so prove it: the answer equals the group
# file's lines for this principal. The provider re-reads the file every 30 s
# (`file.refresh-period`), so retry for up to 60 s before failing.
groups_file = os.environ.get("GROUPS_FILE", "")
if groups_file:
    # The file's members are `sub` values whatever claim Trino uses as the engine user, so
    # the lookup is by the sub in both modes; `expected` above stays the identity assertion.
    file_key = claims.get("sub") or ""
    with open(groups_file) as f:
        expected_groups = groups_for(f.read().splitlines(), file_key)
    if not expected_groups:
        sys.exit("the group file has no line for sub %r — the group path is unproven for %r; "
                 "write the file with make access-sync" % (file_key, USER))

    def groups_statement():
        with opener.open(urllib.request.Request(
                TRINO + "/v1/statement", data=b"select current_groups() as groups",
                headers=hdr, method="POST")) as r:
            b = json.load(r)
        if not b.get("id"):
            sys.exit(f"Trino refused the group query: {json.dumps(b)[:200]}")
        out = []
        while True:
            out.extend(b.get("data") or [])
            if not b.get("nextUri"):
                return out[0][0] if out else []
            with opener.open(urllib.request.Request(b["nextUri"])) as r:
                b = json.load(r)

    deadline = time.time() + 60
    while True:
        groups = set(groups_statement())
        if groups == expected_groups:
            break
        if time.time() > deadline:
            sys.exit(
                "Trino's groups do not match ConfigMap trino-group-file for %r (sub %r): "
                "engine=%s file=%s" % (expected, file_key, sorted(groups), sorted(expected_groups)))
        time.sleep(10)
    print("  groups: %d (%s) — the group file's lines for this sub"
          % (len(groups), ", ".join(sorted(groups))))
