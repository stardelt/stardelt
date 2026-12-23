-- Where an Agent job came from: the UI, an MCP client or an autonomous run (#3794 slice 4).
ALTER TABLE agent_job
    ADD COLUMN origin TEXT NOT NULL DEFAULT 'ui'
    CHECK (origin IN ('ui', 'mcp', 'autonomous'));
