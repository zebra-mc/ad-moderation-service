ALTER TABLE outbox ADD COLUMN trace_id TEXT;
UPDATE outbox SET trace_id = event_id::text;
ALTER TABLE outbox ALTER COLUMN trace_id SET NOT NULL;
