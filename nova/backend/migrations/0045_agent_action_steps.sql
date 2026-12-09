-- A plan of up to 5 SQL and pipeline_start steps the Agent proposes and one Approve runs (stardelt/stardelt#2877).
ALTER TABLE agent_action
    ALTER COLUMN statement DROP NOT NULL,
    ADD COLUMN steps JSONB,
    ADD CONSTRAINT agent_action_statement_or_steps CHECK (statement IS NOT NULL OR steps IS NOT NULL);
