-- Jobs table. Every column and index is explained in docs/design.md §12.

CREATE TABLE jobs (
    id               uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    type             text        NOT NULL,
    payload          jsonb       NOT NULL,           -- max 2 MB, enforced at the API (design §9)
    idempotency_key  text,                           -- optional; unique per type when present
    payload_hash     text,                           -- set with idempotency_key; detects same key, different payload
    status           text        NOT NULL DEFAULT 'queued',
    run_at           timestamptz NOT NULL DEFAULT now(),
    attempts         int         NOT NULL DEFAULT 0, -- incremented on claim
    max_attempts     int         NOT NULL DEFAULT 4, -- 1 attempt + 3 retries
    last_error       text,
    claim_token      uuid,                           -- fencing token, new on every claim
    locked_by        text,
    lease_expires_at timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    completed_at     timestamptz,

    CONSTRAINT jobs_status_valid      CHECK (status IN ('queued', 'running', 'completed', 'dead')),
    CONSTRAINT jobs_attempts_valid    CHECK (attempts >= 0 AND max_attempts >= 1),
    -- A running job must carry its fence and lease, or fencing and the reaper cannot work.
    CONSTRAINT jobs_running_has_lease CHECK (status <> 'running' OR (claim_token IS NOT NULL AND lease_expires_at IS NOT NULL)),
    CONSTRAINT jobs_key_has_hash      CHECK (idempotency_key IS NULL OR payload_hash IS NOT NULL)
);

-- Idempotent enqueue (design §8). NULL keys never conflict, so jobs without a key are allowed.
CREATE UNIQUE INDEX jobs_type_idempotency_key_uq ON jobs (type, idempotency_key);

-- Claim: only claimable rows are in the index, so completed rows never slow it down (design §4).
CREATE INDEX jobs_claim_idx ON jobs (run_at) WHERE status = 'queued';

-- Reaper: finds expired leases among running rows only (design §5).
CREATE INDEX jobs_lease_idx ON jobs (lease_expires_at) WHERE status = 'running';
