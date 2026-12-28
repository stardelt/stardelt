-- Platform-wide Agent tool policy (stardelt/stardelt#4139): one row that names which
-- managed MCP tools are disabled and how `web_fetch` may reach the network. The CHECK on
-- `id` keeps it a singleton; no row means the built-in defaults in `agent_tools.rs`.
-- NEVER edit this file after it has been merged; add 0057_*.sql instead.
CREATE TABLE agent_tool_policy (
    id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    disabled_tools TEXT[] NOT NULL DEFAULT '{}',
    web_fetch_mode TEXT NOT NULL DEFAULT 'allowlist'
        CHECK (web_fetch_mode IN ('off', 'allowlist', 'public_https')),
    web_fetch_domains TEXT[] NOT NULL DEFAULT ARRAY[
        'stardelt.io', 'docs.python.org', 'pypi.org', 'trino.io',
        'iceberg.apache.org', 'github.com', 'raw.githubusercontent.com', 'kaggle.com'
    ],
    updated_by TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
