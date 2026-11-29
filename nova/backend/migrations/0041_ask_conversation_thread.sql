-- History keeps conversations, not single questions (stardelt/stardelt#2344).
-- A conversation is the rows that share `conversation_id`; an existing row is one of its own.
-- `steps` never carries a step's `rows`: no query result is copied into Nova's database.
ALTER TABLE ask_conversation
    ADD COLUMN conversation_id BIGINT,
    ADD COLUMN text TEXT,
    ADD COLUMN steps JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN draft_sql TEXT,
    ADD COLUMN mode TEXT;
UPDATE ask_conversation SET conversation_id = id WHERE conversation_id IS NULL;
CREATE INDEX ask_conversation_thread_idx ON ask_conversation (sub, conversation_id, created_at);
