-- Who acted through which agent, on what (stardelt/stardelt#2344, phase 2).
ALTER TABLE mcp_call
    ADD COLUMN class TEXT,
    ADD COLUMN target TEXT,
    ADD COLUMN conversation_id BIGINT,
    ADD COLUMN endpoint TEXT;
CREATE INDEX mcp_call_sub_conversation_idx ON mcp_call (sub, conversation_id);
