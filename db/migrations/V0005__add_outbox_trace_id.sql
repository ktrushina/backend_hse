-- Older unpublished rows have no request identifier and remain publishable.
ALTER TABLE outbox ADD COLUMN trace_id TEXT;
