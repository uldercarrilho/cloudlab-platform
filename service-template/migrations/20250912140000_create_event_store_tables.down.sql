-- Drop event store tables and related objects
-- This migration rolls back the event sourcing infrastructure

-- Drop triggers first
DROP TRIGGER IF EXISTS tr_prevent_event_deletion ON events;
DROP TRIGGER IF EXISTS tr_update_events_timestamp ON events;

-- Drop trigger functions
DROP FUNCTION IF EXISTS prevent_event_deletion();
DROP FUNCTION IF EXISTS update_events_timestamp();

-- Drop indexes (will be automatically dropped with tables, but explicit for clarity)
DROP INDEX IF EXISTS idx_events_aggregate_id;
DROP INDEX IF EXISTS idx_events_aggregate_type;
DROP INDEX IF EXISTS idx_events_event_type;
DROP INDEX IF EXISTS idx_events_timestamp;
DROP INDEX IF EXISTS idx_events_aggregate_version;

DROP INDEX IF EXISTS idx_snapshots_version;
DROP INDEX IF EXISTS idx_snapshots_created_at;

-- Drop tables
DROP TABLE IF EXISTS event_snapshots;
DROP TABLE IF EXISTS events;
