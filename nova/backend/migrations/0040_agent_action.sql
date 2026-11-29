-- Data changes the Agent proposed and a person decides on (stardelt/stardelt#2344).
CREATE TABLE agent_action (
    id UUID PRIMARY KEY,
    sub TEXT NOT NULL,
    statement TEXT NOT NULL CHECK (char_length(statement) BETWEEN 1 AND 20000),
    reason TEXT NOT NULL CHECK (char_length(reason) BETWEEN 1 AND 500),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','approved','rejected','failed')),
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    decided_at TIMESTAMPTZ
);
CREATE INDEX agent_action_sub_idx ON agent_action (sub, created_at DESC);
