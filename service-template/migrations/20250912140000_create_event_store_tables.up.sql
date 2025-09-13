-- Create event store tables for event sourcing pattern
-- This migration creates the necessary tables for storing domain events and snapshots

-- Events table for storing all domain events
CREATE TABLE IF NOT EXISTS events (
    id UUID PRIMARY KEY,
    event_type VARCHAR(255) NOT NULL COMMENT 'Type of domain event (e.g., UserCreated, OrderProcessed)',
    aggregate_id VARCHAR(255) NOT NULL COMMENT 'Unique identifier of the aggregate this event belongs to',
    aggregate_type VARCHAR(255) NOT NULL COMMENT 'Type of aggregate (e.g., User, Order, Product)',
    version BIGINT NOT NULL COMMENT 'Version number of this event within the aggregate sequence',
    event_data JSONB NOT NULL COMMENT 'Serialized event data containing the actual event payload',
    metadata JSONB DEFAULT '{}' COMMENT 'Additional metadata about the event (source, timestamp, etc.)',
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL COMMENT 'When this event occurred',
    
    -- Ensure each aggregate has unique sequential versions
    UNIQUE(aggregate_id, version)
);

-- Add comments to the events table
COMMENT ON TABLE events IS 'Event store table containing all domain events for event sourcing pattern. Each row represents a single domain event that occurred in the system.';

-- Indexes for optimal query performance
CREATE INDEX IF NOT EXISTS idx_events_aggregate_id ON events(aggregate_id)
    COMMENT 'Index for efficiently retrieving all events for a specific aggregate';
    
CREATE INDEX IF NOT EXISTS idx_events_aggregate_type ON events(aggregate_type)
    COMMENT 'Index for querying events by aggregate type across all instances';
    
CREATE INDEX IF NOT EXISTS idx_events_event_type ON events(event_type)
    COMMENT 'Index for querying events by event type across all aggregates';
    
CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp)
    COMMENT 'Index for temporal queries and event replay from specific timestamps';
    
CREATE INDEX IF NOT EXISTS idx_events_aggregate_version ON events(aggregate_id, version)
    COMMENT 'Composite index for efficiently retrieving events for an aggregate from a specific version';

-- Snapshots table for aggregate state snapshots (performance optimization)
CREATE TABLE IF NOT EXISTS event_snapshots (
    aggregate_id VARCHAR(255) PRIMARY KEY COMMENT 'Unique identifier of the aggregate this snapshot represents',
    version BIGINT NOT NULL COMMENT 'Version number at which this snapshot was taken',
    snapshot_data JSONB NOT NULL COMMENT 'Serialized aggregate state at the snapshot version',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL COMMENT 'When this snapshot was created'
);

-- Add comments to the snapshots table
COMMENT ON TABLE event_snapshots IS 'Aggregate state snapshots for performance optimization in event sourcing. Allows fast state reconstruction by starting from snapshot instead of replaying all events.';

-- Indexes for snapshot performance
CREATE INDEX IF NOT EXISTS idx_snapshots_version ON event_snapshots(version)
    COMMENT 'Index for querying snapshots by version number';
    
CREATE INDEX IF NOT EXISTS idx_snapshots_created_at ON event_snapshots(created_at)
    COMMENT 'Index for snapshot management and cleanup operations';

-- Add table constraints and triggers for data integrity

-- Ensure event versions are positive
ALTER TABLE events ADD CONSTRAINT chk_events_version_positive 
    CHECK (version > 0);

-- Ensure snapshot versions are positive  
ALTER TABLE event_snapshots ADD CONSTRAINT chk_snapshots_version_positive 
    CHECK (version > 0);

-- Function to update timestamp on event updates (though events should be immutable)
CREATE OR REPLACE FUNCTION update_events_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.timestamp = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Trigger to ensure event timestamps are updated if events are somehow modified
-- Note: In proper event sourcing, events should be immutable after creation
CREATE TRIGGER tr_update_events_timestamp
    BEFORE UPDATE ON events
    FOR EACH ROW
    EXECUTE FUNCTION update_events_timestamp();

-- Function to prevent event deletion (events should be immutable)
CREATE OR REPLACE FUNCTION prevent_event_deletion()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'Events cannot be deleted - they are immutable in event sourcing';
    RETURN NULL;
END;
$$ language 'plpgsql';

-- Trigger to prevent event deletion
CREATE TRIGGER tr_prevent_event_deletion
    BEFORE DELETE ON events
    FOR EACH ROW
    EXECUTE FUNCTION prevent_event_deletion();

-- Grant permissions for service user (assuming 'cloudlab' user exists)
GRANT SELECT, INSERT ON events TO cloudlab;
GRANT SELECT, INSERT, UPDATE, DELETE ON event_snapshots TO cloudlab;
GRANT USAGE ON SCHEMA public TO cloudlab;
