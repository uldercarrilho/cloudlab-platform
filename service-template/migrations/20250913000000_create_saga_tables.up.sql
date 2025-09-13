-- Migration: Create Saga State Management Tables
-- Description: Creates tables for storing saga instances, step states, and definitions
-- This supports choreography-based saga patterns with state persistence and monitoring

-- Enable UUID extension if not already enabled
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Saga state enum
CREATE TYPE saga_state AS ENUM (
    'started',
    'running', 
    'completed',
    'failed',
    'compensating',
    'compensated'
);
COMMENT ON TYPE saga_state IS 'Possible states for a saga instance';

-- Saga step state enum
CREATE TYPE saga_step_state AS ENUM (
    'pending',
    'running',
    'completed',
    'failed',
    'compensating',
    'compensated',
    'skipped'
);
COMMENT ON TYPE saga_step_state IS 'Possible states for individual saga steps';

-- Table: saga_definitions
-- Stores saga definitions/templates that can be instantiated
CREATE TABLE saga_definitions (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name VARCHAR(255) NOT NULL,
    description TEXT,
    version VARCHAR(50) NOT NULL DEFAULT '1.0',
    definition JSONB NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata JSONB DEFAULT '{}'::jsonb,
    
    -- Ensure unique name+version combinations
    CONSTRAINT saga_definitions_name_version_unique UNIQUE (name, version)
);

-- Indexes for saga_definitions
CREATE INDEX idx_saga_definitions_name ON saga_definitions (name);
CREATE INDEX idx_saga_definitions_active ON saga_definitions (is_active) WHERE is_active = true;
CREATE INDEX idx_saga_definitions_created_at ON saga_definitions (created_at);

-- Comments for saga_definitions
COMMENT ON TABLE saga_definitions IS 'Stores saga definitions/templates for choreography-based sagas';
COMMENT ON COLUMN saga_definitions.id IS 'Unique identifier for the saga definition';
COMMENT ON COLUMN saga_definitions.name IS 'Human-readable name of the saga type (e.g., "order-processing")';
COMMENT ON COLUMN saga_definitions.description IS 'Description of what this saga accomplishes';
COMMENT ON COLUMN saga_definitions.version IS 'Version of the saga definition for evolution tracking';
COMMENT ON COLUMN saga_definitions.definition IS 'Complete JSON definition of the saga including steps and compensation logic';
COMMENT ON COLUMN saga_definitions.is_active IS 'Whether this definition version is active and can be instantiated';
COMMENT ON COLUMN saga_definitions.metadata IS 'Additional metadata for the saga definition';

-- Table: saga_instances
-- Stores active and historical saga execution instances
CREATE TABLE saga_instances (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    saga_type VARCHAR(255) NOT NULL,
    state saga_state NOT NULL DEFAULT 'started',
    data JSONB NOT NULL DEFAULT '{}'::jsonb,
    steps JSONB NOT NULL DEFAULT '[]'::jsonb,
    current_step INTEGER NOT NULL DEFAULT 0,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    failed_at TIMESTAMPTZ,
    error TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 1,
    metadata JSONB DEFAULT '{}'::jsonb,
    
    -- Constraints
    CONSTRAINT saga_instances_current_step_non_negative CHECK (current_step >= 0),
    CONSTRAINT saga_instances_retry_count_non_negative CHECK (retry_count >= 0),
    CONSTRAINT saga_instances_version_positive CHECK (version > 0),
    CONSTRAINT saga_instances_completed_at_check CHECK (
        (state = 'completed' AND completed_at IS NOT NULL) OR
        (state != 'completed' AND completed_at IS NULL)
    ),
    CONSTRAINT saga_instances_failed_at_check CHECK (
        (state IN ('failed', 'compensating', 'compensated') AND failed_at IS NOT NULL) OR
        (state NOT IN ('failed', 'compensating', 'compensated') AND failed_at IS NULL)
    )
);

-- Indexes for saga_instances
CREATE INDEX idx_saga_instances_type ON saga_instances (saga_type);
CREATE INDEX idx_saga_instances_state ON saga_instances (state);
CREATE INDEX idx_saga_instances_started_at ON saga_instances (started_at);
CREATE INDEX idx_saga_instances_updated_at ON saga_instances (updated_at);
CREATE INDEX idx_saga_instances_active ON saga_instances (state) 
    WHERE state IN ('started', 'running', 'compensating');
CREATE INDEX idx_saga_instances_type_state ON saga_instances (saga_type, state);
CREATE INDEX idx_saga_instances_failed ON saga_instances (state, failed_at) 
    WHERE state IN ('failed', 'compensating', 'compensated');

-- Comments for saga_instances
COMMENT ON TABLE saga_instances IS 'Stores saga execution instances with their current state and progress';
COMMENT ON COLUMN saga_instances.id IS 'Unique identifier for the saga instance';
COMMENT ON COLUMN saga_instances.saga_type IS 'Type of saga (references saga_definitions.name)';
COMMENT ON COLUMN saga_instances.state IS 'Current execution state of the saga';
COMMENT ON COLUMN saga_instances.data IS 'Saga execution data and context';
COMMENT ON COLUMN saga_instances.steps IS 'Array of step instances with their states and results';
COMMENT ON COLUMN saga_instances.current_step IS 'Index of the currently executing step';
COMMENT ON COLUMN saga_instances.started_at IS 'When the saga execution began';
COMMENT ON COLUMN saga_instances.updated_at IS 'When the saga was last modified';
COMMENT ON COLUMN saga_instances.completed_at IS 'When the saga completed successfully';
COMMENT ON COLUMN saga_instances.failed_at IS 'When the saga failed (before compensation)';
COMMENT ON COLUMN saga_instances.error IS 'Error message if saga failed';
COMMENT ON COLUMN saga_instances.retry_count IS 'Number of times the saga has been retried';
COMMENT ON COLUMN saga_instances.version IS 'Version number for optimistic locking';
COMMENT ON COLUMN saga_instances.metadata IS 'Additional metadata for the saga instance';

-- Table: saga_step_states
-- Stores detailed state for individual saga steps (denormalized for querying)
CREATE TABLE saga_step_states (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    saga_id UUID NOT NULL REFERENCES saga_instances(id) ON DELETE CASCADE,
    step_id VARCHAR(255) NOT NULL,
    state saga_step_state NOT NULL DEFAULT 'pending',
    data JSONB DEFAULT '{}'::jsonb,
    result JSONB DEFAULT '{}'::jsonb,
    error TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    failed_at TIMESTAMPTZ,
    compensated_at TIMESTAMPTZ,
    next_retry_at TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 1,
    metadata JSONB DEFAULT '{}'::jsonb,
    
    -- Constraints
    CONSTRAINT saga_step_states_retry_count_non_negative CHECK (retry_count >= 0),
    CONSTRAINT saga_step_states_version_positive CHECK (version > 0),
    CONSTRAINT saga_step_states_unique_step_per_saga UNIQUE (saga_id, step_id)
);

-- Indexes for saga_step_states
CREATE INDEX idx_saga_step_states_saga_id ON saga_step_states (saga_id);
CREATE INDEX idx_saga_step_states_step_id ON saga_step_states (step_id);
CREATE INDEX idx_saga_step_states_state ON saga_step_states (state);
CREATE INDEX idx_saga_step_states_created_at ON saga_step_states (created_at);
CREATE INDEX idx_saga_step_states_next_retry ON saga_step_states (next_retry_at) 
    WHERE next_retry_at IS NOT NULL;
CREATE INDEX idx_saga_step_states_failed ON saga_step_states (state, failed_at) 
    WHERE state = 'failed';

-- Comments for saga_step_states
COMMENT ON TABLE saga_step_states IS 'Detailed state tracking for individual saga steps';
COMMENT ON COLUMN saga_step_states.id IS 'Unique identifier for the step state record';
COMMENT ON COLUMN saga_step_states.saga_id IS 'Reference to the parent saga instance';
COMMENT ON COLUMN saga_step_states.step_id IS 'Identifier of the step within the saga definition';
COMMENT ON COLUMN saga_step_states.state IS 'Current state of this step';
COMMENT ON COLUMN saga_step_states.data IS 'Input data for this step';
COMMENT ON COLUMN saga_step_states.result IS 'Output/result data from step execution';
COMMENT ON COLUMN saga_step_states.error IS 'Error message if step failed';
COMMENT ON COLUMN saga_step_states.retry_count IS 'Number of times this step has been retried';
COMMENT ON COLUMN saga_step_states.created_at IS 'When the step state was created';
COMMENT ON COLUMN saga_step_states.started_at IS 'When step execution began';
COMMENT ON COLUMN saga_step_states.completed_at IS 'When step completed successfully';
COMMENT ON COLUMN saga_step_states.failed_at IS 'When step failed';
COMMENT ON COLUMN saga_step_states.compensated_at IS 'When step compensation completed';
COMMENT ON COLUMN saga_step_states.next_retry_at IS 'Scheduled time for next retry attempt';
COMMENT ON COLUMN saga_step_states.version IS 'Version number for optimistic locking';
COMMENT ON COLUMN saga_step_states.metadata IS 'Additional metadata for the step state';

-- Table: saga_events
-- Stores saga-related events for auditing and debugging
CREATE TABLE saga_events (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    saga_id UUID NOT NULL REFERENCES saga_instances(id) ON DELETE CASCADE,
    step_id VARCHAR(255),
    event_type VARCHAR(100) NOT NULL,
    event_data JSONB DEFAULT '{}'::jsonb,
    source_service VARCHAR(255),
    correlation_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata JSONB DEFAULT '{}'::jsonb
);

-- Indexes for saga_events
CREATE INDEX idx_saga_events_saga_id ON saga_events (saga_id);
CREATE INDEX idx_saga_events_type ON saga_events (event_type);
CREATE INDEX idx_saga_events_created_at ON saga_events (created_at);
CREATE INDEX idx_saga_events_correlation_id ON saga_events (correlation_id) 
    WHERE correlation_id IS NOT NULL;

-- Comments for saga_events
COMMENT ON TABLE saga_events IS 'Audit trail of saga-related events for debugging and monitoring';
COMMENT ON COLUMN saga_events.id IS 'Unique identifier for the event';
COMMENT ON COLUMN saga_events.saga_id IS 'Reference to the saga instance';
COMMENT ON COLUMN saga_events.step_id IS 'Step identifier if event is step-specific';
COMMENT ON COLUMN saga_events.event_type IS 'Type of event (started, completed, failed, etc.)';
COMMENT ON COLUMN saga_events.event_data IS 'Event payload data';
COMMENT ON COLUMN saga_events.source_service IS 'Service that generated this event';
COMMENT ON COLUMN saga_events.correlation_id IS 'Correlation ID for tracing across services';
COMMENT ON COLUMN saga_events.created_at IS 'When the event was recorded';
COMMENT ON COLUMN saga_events.metadata IS 'Additional event metadata';

-- Table: saga_compensations
-- Tracks compensation operations for failed sagas
CREATE TABLE saga_compensations (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    saga_id UUID NOT NULL REFERENCES saga_instances(id) ON DELETE CASCADE,
    step_id VARCHAR(255) NOT NULL,
    compensation_type VARCHAR(100) NOT NULL,
    original_data JSONB DEFAULT '{}'::jsonb,
    compensation_data JSONB DEFAULT '{}'::jsonb,
    status VARCHAR(50) NOT NULL DEFAULT 'pending',
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata JSONB DEFAULT '{}'::jsonb,
    
    CONSTRAINT saga_compensations_retry_count_non_negative CHECK (retry_count >= 0)
);

-- Indexes for saga_compensations
CREATE INDEX idx_saga_compensations_saga_id ON saga_compensations (saga_id);
CREATE INDEX idx_saga_compensations_status ON saga_compensations (status);
CREATE INDEX idx_saga_compensations_type ON saga_compensations (compensation_type);
CREATE INDEX idx_saga_compensations_created_at ON saga_compensations (created_at);

-- Comments for saga_compensations
COMMENT ON TABLE saga_compensations IS 'Tracks compensation operations for failed saga steps';
COMMENT ON COLUMN saga_compensations.id IS 'Unique identifier for the compensation operation';
COMMENT ON COLUMN saga_compensations.saga_id IS 'Reference to the saga instance';
COMMENT ON COLUMN saga_compensations.step_id IS 'Step that needs compensation';
COMMENT ON COLUMN saga_compensations.compensation_type IS 'Type of compensation operation';
COMMENT ON COLUMN saga_compensations.original_data IS 'Original operation data';
COMMENT ON COLUMN saga_compensations.compensation_data IS 'Data for compensation operation';
COMMENT ON COLUMN saga_compensations.status IS 'Status of compensation (pending, completed, failed)';
COMMENT ON COLUMN saga_compensations.started_at IS 'When compensation started';
COMMENT ON COLUMN saga_compensations.completed_at IS 'When compensation completed';
COMMENT ON COLUMN saga_compensations.error IS 'Error message if compensation failed';
COMMENT ON COLUMN saga_compensations.retry_count IS 'Number of compensation retry attempts';
COMMENT ON COLUMN saga_compensations.created_at IS 'When compensation was created';
COMMENT ON COLUMN saga_compensations.metadata IS 'Additional compensation metadata';

-- Update triggers for updated_at columns
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Apply update triggers
CREATE TRIGGER update_saga_definitions_updated_at 
    BEFORE UPDATE ON saga_definitions 
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_saga_instances_updated_at 
    BEFORE UPDATE ON saga_instances 
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Grant permissions (adjust as needed for your application user)
-- GRANT SELECT, INSERT, UPDATE, DELETE ON saga_definitions TO your_app_user;
-- GRANT SELECT, INSERT, UPDATE, DELETE ON saga_instances TO your_app_user;
-- GRANT SELECT, INSERT, UPDATE, DELETE ON saga_step_states TO your_app_user;
-- GRANT SELECT, INSERT, UPDATE, DELETE ON saga_events TO your_app_user;
-- GRANT SELECT, INSERT, UPDATE, DELETE ON saga_compensations TO your_app_user;
-- GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO your_app_user;
