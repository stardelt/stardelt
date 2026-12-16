-- Pin each issued bearer token to the Recipient's metadata.uid, so deleting a Recipient and
-- recreating another with the same name does not revive the old token (stardelt/stardelt#3719).
-- Existing rows keep '' and fail authentication, which is a safe revoke.
ALTER TABLE share_recipient_token ADD COLUMN recipient_uid TEXT NOT NULL DEFAULT '';
