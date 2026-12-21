-- Managed pod jobs (#3729 slice 3): a durable job a managed pod runs, and the plan it waits on.
ALTER TABLE agent_job ADD COLUMN pod TEXT;
ALTER TABLE agent_job ADD COLUMN pending_action UUID;

-- The pod proposes a plan through Nova, so the job records the person's decision as one
-- more event.
ALTER TABLE agent_job_event DROP CONSTRAINT agent_job_event_event_check;
ALTER TABLE agent_job_event
    ADD CONSTRAINT agent_job_event_event_check
    CHECK (event IN ('step', 'budget', 'pending', 'answer', 'error', 'observation'));

-- One running pod job per person.
CREATE UNIQUE INDEX agent_job_one_running_pod_idx
    ON agent_job (sub) WHERE state = 'running' AND pod IS NOT NULL;
