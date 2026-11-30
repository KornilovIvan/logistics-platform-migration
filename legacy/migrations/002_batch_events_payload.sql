-- Batches accepted by the API now keep their validated events here until the
-- Celery worker inserts them into events in chunks of EVENTS_INSERT_CHUNK_SIZE.
ALTER TABLE batches
    ADD COLUMN IF NOT EXISTS events_payload jsonb;

COMMENT ON COLUMN batches.events_payload IS
    'Validated events awaiting insertion by app.tasks.process_batch';
