-- One issued bearer token per Delta Sharing Recipient (stardelt/stardelt#49 slice 2).
-- Shown once by Nova; only its sha256 hex digest is stored. Re-issuing replaces the row;
-- deleting the Recipient or removing it from a Share revokes it without a row here.
CREATE TABLE share_recipient_token (
    recipient TEXT PRIMARY KEY,
    token_sha256 TEXT NOT NULL UNIQUE,
    issued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    issued_by TEXT NOT NULL
);
