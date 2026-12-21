-- Agent job leases and the prune indexes (#3836).
ALTER TABLE agent_job ADD COLUMN owner TEXT;
ALTER TABLE agent_job ADD COLUMN heartbeat_at TIMESTAMPTZ;
CREATE INDEX agent_job_ended_at_idx ON agent_job (ended_at);
CREATE INDEX agent_continuation_expires_at_idx ON agent_continuation (expires_at);
