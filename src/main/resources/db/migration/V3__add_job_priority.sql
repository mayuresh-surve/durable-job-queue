-- Job priorities (JQ-25): higher is claimed first, 0 is normal, negative is background work.
-- Adding a column with a constant default is a metadata-only change in Postgres 11+, so this is instant.
ALTER TABLE jobs ADD COLUMN priority int NOT NULL DEFAULT 0;

-- Second claim tier: due jobs, highest priority first, then oldest due. The first tier (starved jobs,
-- oldest due first) keeps using jobs_claim_idx on (run_at).
CREATE INDEX jobs_claim_priority_idx ON jobs (priority DESC, run_at) WHERE status = 'queued';
