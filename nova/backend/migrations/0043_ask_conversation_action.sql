-- The proposal a stored turn carried, restored with it from History
-- (stardelt/stardelt#2466, stardelt/stardelt#2511, D1). No foreign key: History and the
-- actions are pruned on their own, and a missing row reads as `null`.
ALTER TABLE ask_conversation ADD COLUMN action_id UUID;
