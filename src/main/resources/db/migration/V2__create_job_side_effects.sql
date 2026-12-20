-- One row per side effect a job has done (design.md §1: handlers must be idempotent, atomically).
-- SideEffects.once inserts the row in the same transaction as the effect; the primary key makes a second run skip it.

CREATE TABLE job_side_effects (
    job_id     uuid        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE, -- cleanup of a job removes its markers
    effect     text        NOT NULL,                                        -- e.g. 'charge-card', 'send-receipt'
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, effect)
);
