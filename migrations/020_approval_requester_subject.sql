-- Server-authenticated requester identity for four-eyes approval checks.
-- Client-supplied user_id/reviewer labels are not sufficient for API-key auth.
ALTER TABLE harness_approvals
    ADD COLUMN IF NOT EXISTS requester_subject TEXT NOT NULL DEFAULT '';
