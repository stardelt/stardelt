-- Which mode a tool call was made in, and the approval a later slice hangs on it
-- (stardelt/stardelt#2874, Ask/Agent modes slice 2). `mode` is `ask`, `agent` or `sql`;
-- `approval_id` is written by slice 5 and is added here so the two slices do not race for
-- a migration number.
ALTER TABLE mcp_call
    ADD COLUMN mode TEXT,
    ADD COLUMN approval_id UUID;
