-- Migration Rollback: Drop Saga State Management Tables
-- Description: Removes all saga-related tables and types
-- This reverses the saga state management infrastructure

-- Drop triggers first
DROP TRIGGER IF EXISTS update_saga_definitions_updated_at ON saga_definitions;
DROP TRIGGER IF EXISTS update_saga_instances_updated_at ON saga_instances;

-- Drop the update function
DROP FUNCTION IF EXISTS update_updated_at_column();

-- Drop tables in reverse dependency order
DROP TABLE IF EXISTS saga_compensations;
DROP TABLE IF EXISTS saga_events;
DROP TABLE IF EXISTS saga_step_states;
DROP TABLE IF EXISTS saga_instances;
DROP TABLE IF EXISTS saga_definitions;

-- Drop custom types
DROP TYPE IF EXISTS saga_step_state;
DROP TYPE IF EXISTS saga_state;

-- Note: We don't drop the uuid-ossp extension as it might be used by other tables
