-- JQ-46: the hourly cleanup finds completed jobs past their retention, oldest first. Without this every batch
-- scans the whole table. Dead jobs already have jobs_dead_idx on updated_at.
CREATE INDEX jobs_completed_idx ON jobs (completed_at) WHERE status = 'completed';
