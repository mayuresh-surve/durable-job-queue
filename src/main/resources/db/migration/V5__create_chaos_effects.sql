-- JQ-31: the chaos harness's side effect. ChaosHandler writes one row per job through SideEffects.once.
-- Deliberately no unique constraint on job_id: if a job's effect ever happened twice, the harness must
-- see two rows and count a duplicate, not have the database quietly reject the second one.
CREATE TABLE chaos_effects (
    id         bigserial   PRIMARY KEY,
    job_id     uuid        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX chaos_effects_job_id_idx ON chaos_effects (job_id); -- the report groups by job
