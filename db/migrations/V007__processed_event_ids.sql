ALTER TABLE processed_events
    ADD COLUMN task_id BIGINT,
    ADD COLUMN item_id BIGINT,
    ADD CONSTRAINT processed_event_ids_pair CHECK ((task_id IS NULL) = (item_id IS NULL));

UPDATE processed_events AS p
SET task_id = (o.payload->>'task_id')::bigint,
    item_id = (o.payload->>'item_id')::bigint
FROM outbox AS o
WHERE o.event_id = p.event_id
  AND o.payload->>'task_id' ~ '^[1-9][0-9]*$'
  AND o.payload->>'item_id' ~ '^[1-9][0-9]*$'
  AND pg_input_is_valid(o.payload->>'task_id', 'bigint')
  AND pg_input_is_valid(o.payload->>'item_id', 'bigint');
