-- Durable Agent jobs, their events and approval continuations
-- (stardelt/stardelt#3729 slice 2, re-homing #3723 slice 1 and #3820's continuation store).
CREATE TABLE agent_job (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sub TEXT NOT NULL,
    conversation_id BIGINT,
    question TEXT NOT NULL,
    mode TEXT,
    endpoint TEXT,
    state TEXT NOT NULL DEFAULT 'running' CHECK (state IN ('running','answered','failed','interrupted','cancelled')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at TIMESTAMPTZ,
    step_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX agent_job_sub_started_idx ON agent_job (sub, started_at DESC);

CREATE TABLE agent_job_event (
    job_id UUID NOT NULL REFERENCES agent_job(id) ON DELETE CASCADE,
    seq BIGINT NOT NULL,
    event TEXT NOT NULL CHECK (event IN ('step','budget','pending','answer','error')),
    data JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, seq)
);

CREATE TABLE agent_continuation (
    action_id UUID PRIMARY KEY REFERENCES agent_action(id) ON DELETE CASCADE,
    context JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL DEFAULT now() + interval '15 minutes'
);
