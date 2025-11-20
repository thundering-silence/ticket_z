-- 1. The Schema
CREATE TABLE IF NOT EXISTS tickets (
    id BIGSERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL
);

-- 2. The Notification Function (The "Speaker")
-- This runs inside Postgres. It converts the row to JSON, checks the size,
-- and pushes it to the 'ticket_updates' channel.
CREATE OR REPLACE FUNCTION notify_ticket_changes()
RETURNS TRIGGER AS $$
DECLARE
  payload TEXT;
BEGIN
  -- Convert the NEW row state to a JSON string
  payload := row_to_json(NEW)::text;

  -- SAFETY CHECK: Postgres NOTIFY has a hard limit of 8000 bytes.
  -- If the payload is too big, we send a minimal JSON with an 'overflow' flag.
  IF octet_length(payload) >= 8000 THEN
    payload := json_build_object(
      'id', NEW.id, 
      'overflow', true
    )::text;
  END IF;

  -- Broadcast to the channel 'ticket_updates'
  PERFORM pg_notify('ticket_updates', payload);
  
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- 3. The Trigger (The "Hook")
-- We drop it first to ensure idempotency if you re-run this script.
DROP TRIGGER IF EXISTS ticket_update_trigger ON tickets;

CREATE TRIGGER ticket_update_trigger
AFTER INSERT OR UPDATE ON tickets
FOR EACH ROW
EXECUTE PROCEDURE notify_ticket_changes();