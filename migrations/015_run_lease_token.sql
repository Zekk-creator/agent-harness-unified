-- Worker lease fencing token.
-- Every claim rotates the token; renew/release/update_run must present it, so a
-- worker whose lease was reclaimed can no longer overwrite the new owner's state.
ALTER TABLE harness_runs
    ADD COLUMN IF NOT EXISTS lease_token TEXT;
