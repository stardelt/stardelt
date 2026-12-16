-- Nightly Agent eval scores (stardelt/stardelt#3727 slice 2): one row per endpoint,
-- task and UTC day. A re-run of the same day replaces the row.
CREATE TABLE agent_eval_run (
    id BIGSERIAL PRIMARY KEY,
    day DATE NOT NULL,
    endpoint TEXT NOT NULL,
    model TEXT NOT NULL,
    task TEXT NOT NULL,
    passed BOOLEAN NOT NULL,
    detail TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (day, endpoint, task)
);
CREATE INDEX agent_eval_run_day_idx ON agent_eval_run (day DESC, endpoint, task);
