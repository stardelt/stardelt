---
name: install-stardelt-cli
description: Install the stardelt command from a release, sign in to a Nova, and check that it works.
when_to_use: The stardelt command is missing, too old for its Nova, or not signed in; or a CI job or agent needs it without a browser.
---

# Install the stardelt CLI

## Pick the release

The release you install must match the Nova you talk to. `stardelt --version` prints the release you have; `stardelt doctor` prints Nova's (`nova: answers, release <version>`), and every command warns once when the two differ. Install the release Nova names.

## Install

```bash
pip install "stardelt @ https://github.com/stardelt/stardelt/releases/download/v<version>/stardelt-<version>-py3-none-any.whl"
pipx install https://github.com/stardelt/stardelt/releases/download/v<version>/stardelt-<version>-py3-none-any.whl
uv tool install https://github.com/stardelt/stardelt/releases/download/v<version>/stardelt-<version>-py3-none-any.whl
pip install "stardelt[jupyter] @ https://github.com/stardelt/stardelt/releases/download/v<version>/stardelt-<version>-py3-none-any.whl"
```

Extras in `python/pyproject.toml`: `spark`, `jupyter`.

## Check it

Run `stardelt --version`, then `stardelt doctor`.

## Sign in

```bash
stardelt --host https://nova.example.com login
stardelt whoami
stardelt doctor
```

The host comes from `--host`, `STARDELT_NOVA_URL`, or the stored sign-in.

## Without a browser

A script with no stored sign-in sets `STARDELT_TOKEN` or `STARDELT_TOKEN_FILE`. In CI, `stardelt --host https://nova.example.com login --federated --client-id <client>` reads the CI token from `STARDELT_CI_TOKEN`. The CLI has no client-credentials sign-in: a service principal gets its token from the identity provider's token endpoint and passes it in `STARDELT_TOKEN_FILE` (see the docs page `guides/service-principals`).

## Where the sign-in lives

The sign-in is kept as `credentials.json` in the `stardelt` folder of `$XDG_CONFIG_HOME`, else of `~/.config`. Run `stardelt logout` to forget it.

## When it fails

Exit `0` ok, `1` error, `2` wrong usage, `3` sign-in needed. Exact messages:

- `stardelt: no host: pass --host or set STARDELT_NOVA_URL` — pass `--host` or set `STARDELT_NOVA_URL`.
- `stardelt: authentication needed: run `stardelt login` or set STARDELT_TOKEN` — run `stardelt login` or set `STARDELT_TOKEN`.

`stardelt doctor` names the rest.
