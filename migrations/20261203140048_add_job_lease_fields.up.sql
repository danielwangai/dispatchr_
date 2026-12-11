ALTER TABLE jobs
    ADD COLUMN lease_expires_at timestamptz,
    ADD COLUMN claim_token uuid;

