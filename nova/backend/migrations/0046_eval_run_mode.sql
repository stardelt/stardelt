-- The mode an eval's answer was given in (stardelt/stardelt#125, #2344 slice 5): `ask` and
-- `agent` are the tool loop, `sql` the one-statement path. NULL for runs posted before it.
ALTER TABLE eval_run ADD COLUMN mode TEXT CHECK (mode IS NULL OR mode IN ('ask', 'agent', 'sql'));
