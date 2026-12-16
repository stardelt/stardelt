-- The caller's own model usage (stardelt/stardelt#3715): `my_totals` filters one sub's month
-- and `my_calls` reads one sub's newest calls, like `mcp_call_sub_at_idx` for the agent trail.
CREATE INDEX model_call_sub_at_idx ON model_call (sub, at DESC);
