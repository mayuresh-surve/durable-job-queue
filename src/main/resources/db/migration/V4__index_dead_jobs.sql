-- JQ-27: the dead-letter gauge counts dead jobs every metrics refresh, and GET /jobs/dead lists them newest first.
-- Without this both scan the whole table, which also holds every completed job until cleanup.
CREATE INDEX jobs_dead_idx ON jobs (updated_at DESC, id) WHERE status = 'dead';
