package saga

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
)

// StateManager handles persistence and state tracking for sagas
type StateManager struct {
	dbManager *database.Manager
	cache     cache.Cache
	config    *SagaConfig
	logger    *logrus.Logger

	// Connection pools
	pool *pgxpool.Pool

	// Runtime state
	isInitialized bool
	mutex         sync.RWMutex
	shutdownChan  chan struct{}
}

// SagaStateRecord represents a saga state record in the database
type SagaStateRecord struct {
	ID          string                 `db:"id" json:"id"`
	SagaType    string                 `db:"saga_type" json:"saga_type"`
	State       SagaState              `db:"state" json:"state"`
	Data        map[string]interface{} `db:"data" json:"data"`
	Steps       []SagaStepInstance     `db:"steps" json:"steps"`
	CurrentStep int                    `db:"current_step" json:"current_step"`
	StartedAt   time.Time              `db:"started_at" json:"started_at"`
	UpdatedAt   time.Time              `db:"updated_at" json:"updated_at"`
	CompletedAt *time.Time             `db:"completed_at" json:"completed_at,omitempty"`
	FailedAt    *time.Time             `db:"failed_at" json:"failed_at,omitempty"`
	Error       string                 `db:"error" json:"error,omitempty"`
	RetryCount  int                    `db:"retry_count" json:"retry_count"`
	Version     int64                  `db:"version" json:"version"`
	Metadata    map[string]interface{} `db:"metadata" json:"metadata,omitempty"`
}

// SagaStepStateRecord represents a saga step state record
type SagaStepStateRecord struct {
	ID            string                 `db:"id"`
	SagaID        string                 `db:"saga_id"`
	StepID        string                 `db:"step_id"`
	State         SagaStepState          `db:"state"`
	Data          map[string]interface{} `db:"data"`
	Result        map[string]interface{} `db:"result"`
	Error         string                 `db:"error"`
	RetryCount    int                    `db:"retry_count"`
	CreatedAt     time.Time              `db:"created_at"`
	StartedAt     *time.Time             `db:"started_at"`
	CompletedAt   *time.Time             `db:"completed_at"`
	FailedAt      *time.Time             `db:"failed_at"`
	CompensatedAt *time.Time             `db:"compensated_at"`
	NextRetryAt   *time.Time             `db:"next_retry_at"`
	Version       int64                  `db:"version"`
	Metadata      map[string]interface{} `db:"metadata"`
}

// SagaDefinitionRecord represents a stored saga definition
type SagaDefinitionRecord struct {
	ID          string                 `db:"id"`
	Name        string                 `db:"name"`
	Description string                 `db:"description"`
	Version     string                 `db:"version"`
	Definition  *SagaDefinition        `db:"definition"`
	IsActive    bool                   `db:"is_active"`
	CreatedAt   time.Time              `db:"created_at"`
	UpdatedAt   time.Time              `db:"updated_at"`
	Metadata    map[string]interface{} `db:"metadata"`
}

// StateManagerConfig holds configuration for state management
type StateManagerConfig struct {
	CacheTTL           time.Duration `yaml:"cache_ttl" json:"cache_ttl"`
	CacheKeyPrefix     string        `yaml:"cache_key_prefix" json:"cache_key_prefix"`
	DatabaseTimeout    time.Duration `yaml:"database_timeout" json:"database_timeout"`
	PersistenceEnabled bool          `yaml:"persistence_enabled" json:"persistence_enabled"`
	VersioningEnabled  bool          `yaml:"versioning_enabled" json:"versioning_enabled"`
}

// DefaultStateManagerConfig returns default configuration for state management
func DefaultStateManagerConfig() *StateManagerConfig {
	return &StateManagerConfig{
		CacheTTL:           300 * time.Second, // 5 minutes
		CacheKeyPrefix:     "saga:",
		DatabaseTimeout:    30 * time.Second,
		PersistenceEnabled: true,
		VersioningEnabled:  true,
	}
}

// NewStateManager creates a new saga state manager
func NewStateManager(
	dbManager *database.Manager,
	cache cache.Cache,
	config *SagaConfig,
	logger *logrus.Logger,
) (*StateManager, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	sm := &StateManager{
		dbManager:    dbManager,
		cache:        cache,
		config:       config,
		logger:       logger,
		shutdownChan: make(chan struct{}),
	}

	// Initialize database connection
	if dbManager != nil && dbManager.PostgreSQL != nil {
		sm.pool = dbManager.PostgreSQL.Pool()
	}

	return sm, nil
}

// StoreSagaInstance stores a saga instance in persistent storage and cache
func (sm *StateManager) StoreSagaInstance(ctx context.Context, instance *SagaInstance) error {
	sm.logger.WithField("saga_id", instance.ID).Debug("Storing saga instance")

	// Store in database if persistence is enabled
	if sm.config.PersistenceEnabled && sm.pool != nil {
		if err := sm.storeSagaInDatabase(ctx, instance); err != nil {
			return fmt.Errorf("failed to store saga in database: %w", err)
		}
	}

	// Store in cache
	if sm.cache != nil {
		cacheKey := sm.getSagaCacheKey(instance.ID)
		ttl := sm.config.StateStorageTTL
		if ttl == 0 {
			ttl = 24 * time.Hour // Default TTL
		}

		if err := sm.cache.Set(ctx, cacheKey, instance, ttl); err != nil {
			sm.logger.WithError(err).Warning("Failed to store saga in cache")
			// Don't fail the operation if cache fails
		}
	}

	return nil
}

// storeSagaInDatabase stores saga instance in PostgreSQL database
func (sm *StateManager) storeSagaInDatabase(ctx context.Context, instance *SagaInstance) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Start transaction
	tx, err := sm.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Convert data and metadata to JSON
	dataJSON, err := json.Marshal(instance.Data)
	if err != nil {
		return fmt.Errorf("failed to marshal saga data: %w", err)
	}

	stepsJSON, err := json.Marshal(instance.Steps)
	if err != nil {
		return fmt.Errorf("failed to marshal saga steps: %w", err)
	}

	metadataJSON, err := json.Marshal(instance.Metadata)
	if err != nil {
		return fmt.Errorf("failed to marshal saga metadata: %w", err)
	}

	sagaType := ""
	if instance.Definition != nil {
		sagaType = instance.Definition.Name
	}

	// Insert or update saga record
	query := `
		INSERT INTO saga_instances (
			id, saga_type, state, data, steps, current_step,
			started_at, updated_at, completed_at, failed_at,
			error, retry_count, version, metadata
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 1, $13
		) ON CONFLICT (id) DO UPDATE SET
			state = EXCLUDED.state,
			data = EXCLUDED.data,
			steps = EXCLUDED.steps,
			current_step = EXCLUDED.current_step,
			updated_at = EXCLUDED.updated_at,
			completed_at = EXCLUDED.completed_at,
			failed_at = EXCLUDED.failed_at,
			error = EXCLUDED.error,
			retry_count = EXCLUDED.retry_count,
			version = saga_instances.version + 1,
			metadata = EXCLUDED.metadata
		RETURNING version`

	var version int64
	err = tx.QueryRow(ctx, query,
		instance.ID, sagaType, instance.State, dataJSON, stepsJSON,
		instance.CurrentStep, instance.StartedAt, instance.UpdatedAt,
		instance.CompletedAt, instance.FailedAt, instance.Error,
		instance.RetryCount, metadataJSON,
	).Scan(&version)

	if err != nil {
		return fmt.Errorf("failed to store saga instance: %w", err)
	}

	// Store individual step states
	if err := sm.storeSagaStepsInDatabase(ctx, tx, instance); err != nil {
		return fmt.Errorf("failed to store saga steps: %w", err)
	}

	// Commit transaction
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	sm.logger.WithFields(logrus.Fields{
		"saga_id": instance.ID,
		"version": version,
	}).Debug("Saga instance stored in database")

	return nil
}

// storeSagaStepsInDatabase stores individual saga step states
func (sm *StateManager) storeSagaStepsInDatabase(ctx context.Context, tx pgx.Tx, instance *SagaInstance) error {
	// Delete existing step records for this saga
	_, err := tx.Exec(ctx, "DELETE FROM saga_step_states WHERE saga_id = $1", instance.ID)
	if err != nil {
		return fmt.Errorf("failed to delete existing step states: %w", err)
	}

	// Insert current step states
	for _, step := range instance.Steps {
		dataJSON, _ := json.Marshal(step.Data)
		resultJSON, _ := json.Marshal(step.Result)
		metadataJSON, _ := json.Marshal(step.Metadata)

		query := `
			INSERT INTO saga_step_states (
				id, saga_id, step_id, state, data, result, error,
				retry_count, created_at, started_at, completed_at,
				failed_at, compensated_at, next_retry_at, version, metadata
			) VALUES (
				gen_random_uuid(), $1, $2, $3, $4, $5, $6, $7,
				$8, $9, $10, $11, $12, $13, 1, $14
			)`

		_, err := tx.Exec(ctx, query,
			instance.ID, step.StepID, step.State, dataJSON, resultJSON,
			step.Error, step.RetryCount, step.CreatedAt, step.StartedAt,
			step.CompletedAt, step.FailedAt, step.CompensatedAt,
			step.NextRetryAt, metadataJSON,
		)

		if err != nil {
			return fmt.Errorf("failed to store step state %s: %w", step.StepID, err)
		}
	}

	return nil
}

// GetSagaInstance retrieves a saga instance from cache or database
func (sm *StateManager) GetSagaInstance(ctx context.Context, sagaID string) (*SagaInstance, error) {
	sm.logger.WithField("saga_id", sagaID).Debug("Retrieving saga instance")

	// Try cache first
	if sm.cache != nil {
		cacheKey := sm.getSagaCacheKey(sagaID)
		var instance SagaInstance

		if err := sm.cache.Get(ctx, cacheKey, &instance); err == nil {
			sm.logger.WithField("saga_id", sagaID).Debug("Saga instance found in cache")
			return &instance, nil
		}
	}

	// Load from database if not in cache
	if sm.config.PersistenceEnabled && sm.pool != nil {
		instance, err := sm.getSagaFromDatabase(ctx, sagaID)
		if err != nil {
			return nil, fmt.Errorf("failed to get saga from database: %w", err)
		}

		// Store back in cache for future use
		if sm.cache != nil {
			cacheKey := sm.getSagaCacheKey(sagaID)
			ttl := sm.config.StateStorageTTL
			if ttl == 0 {
				ttl = 24 * time.Hour
			}

			if err := sm.cache.Set(ctx, cacheKey, instance, ttl); err != nil {
				sm.logger.WithError(err).Warning("Failed to cache retrieved saga")
			}
		}

		return instance, nil
	}

	return nil, fmt.Errorf("saga instance not found: %s", sagaID)
}

// getSagaFromDatabase retrieves saga instance from PostgreSQL database
func (sm *StateManager) getSagaFromDatabase(ctx context.Context, sagaID string) (*SagaInstance, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Query saga instance
	query := `
		SELECT id, saga_type, state, data, steps, current_step,
		       started_at, updated_at, completed_at, failed_at,
		       error, retry_count, version, metadata
		FROM saga_instances 
		WHERE id = $1`

	row := sm.pool.QueryRow(ctx, query, sagaID)

	var record SagaStateRecord
	var dataJSON, stepsJSON, metadataJSON []byte

	err := row.Scan(
		&record.ID, &record.SagaType, &record.State,
		&dataJSON, &stepsJSON, &record.CurrentStep,
		&record.StartedAt, &record.UpdatedAt, &record.CompletedAt,
		&record.FailedAt, &record.Error, &record.RetryCount,
		&record.Version, &metadataJSON,
	)

	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("saga instance not found: %s", sagaID)
		}
		return nil, fmt.Errorf("failed to scan saga record: %w", err)
	}

	// Unmarshal JSON fields
	if err := json.Unmarshal(dataJSON, &record.Data); err != nil {
		return nil, fmt.Errorf("failed to unmarshal saga data: %w", err)
	}

	if err := json.Unmarshal(stepsJSON, &record.Steps); err != nil {
		return nil, fmt.Errorf("failed to unmarshal saga steps: %w", err)
	}

	if err := json.Unmarshal(metadataJSON, &record.Metadata); err != nil {
		return nil, fmt.Errorf("failed to unmarshal saga metadata: %w", err)
	}

	// Convert to SagaInstance
	instance := &SagaInstance{
		ID:          record.ID,
		State:       record.State,
		Data:        record.Data,
		Steps:       record.Steps,
		CurrentStep: record.CurrentStep,
		StartedAt:   record.StartedAt,
		UpdatedAt:   record.UpdatedAt,
		CompletedAt: record.CompletedAt,
		FailedAt:    record.FailedAt,
		Error:       record.Error,
		RetryCount:  record.RetryCount,
		Metadata:    record.Metadata,
	}

	// Load saga definition if available
	if record.SagaType != "" {
		definition, err := sm.GetSagaDefinition(ctx, record.SagaType)
		if err != nil {
			sm.logger.WithError(err).Warning("Failed to load saga definition")
		} else {
			instance.Definition = definition
		}
	}

	sm.logger.WithFields(logrus.Fields{
		"saga_id": sagaID,
		"version": record.Version,
	}).Debug("Saga instance loaded from database")

	return instance, nil
}

// UpdateSagaInstance updates an existing saga instance
func (sm *StateManager) UpdateSagaInstance(ctx context.Context, instance *SagaInstance) error {
	instance.UpdatedAt = time.Now().UTC()
	return sm.StoreSagaInstance(ctx, instance)
}

// DeleteSagaInstance removes a saga instance from storage
func (sm *StateManager) DeleteSagaInstance(ctx context.Context, sagaID string) error {
	sm.logger.WithField("saga_id", sagaID).Debug("Deleting saga instance")

	// Remove from cache
	if sm.cache != nil {
		cacheKey := sm.getSagaCacheKey(sagaID)
		if err := sm.cache.Delete(ctx, cacheKey); err != nil {
			sm.logger.WithError(err).Warning("Failed to delete saga from cache")
		}
	}

	// Remove from database if persistence is enabled
	if sm.config.PersistenceEnabled && sm.pool != nil {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		// Start transaction
		tx, err := sm.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("failed to begin transaction: %w", err)
		}
		defer tx.Rollback(ctx)

		// Delete step states first
		_, err = tx.Exec(ctx, "DELETE FROM saga_step_states WHERE saga_id = $1", sagaID)
		if err != nil {
			return fmt.Errorf("failed to delete saga step states: %w", err)
		}

		// Delete saga instance
		_, err = tx.Exec(ctx, "DELETE FROM saga_instances WHERE id = $1", sagaID)
		if err != nil {
			return fmt.Errorf("failed to delete saga instance: %w", err)
		}

		// Commit transaction
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("failed to commit deletion transaction: %w", err)
		}
	}

	return nil
}

// StoreSagaDefinition stores a saga definition
func (sm *StateManager) StoreSagaDefinition(ctx context.Context, definition *SagaDefinition) error {
	if sm.pool == nil {
		return fmt.Errorf("database not available")
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	definitionJSON, err := json.Marshal(definition)
	if err != nil {
		return fmt.Errorf("failed to marshal saga definition: %w", err)
	}

	query := `
		INSERT INTO saga_definitions (
			id, name, description, version, definition, is_active,
			created_at, updated_at, metadata
		) VALUES (
			$1, $2, $3, $4, $5, true, NOW(), NOW(), '{}'::jsonb
		) ON CONFLICT (name, version) DO UPDATE SET
			description = EXCLUDED.description,
			definition = EXCLUDED.definition,
			updated_at = NOW()`

	_, err = sm.pool.Exec(ctx, query,
		definition.ID, definition.Name, definition.Description,
		definition.Version, definitionJSON,
	)

	if err != nil {
		return fmt.Errorf("failed to store saga definition: %w", err)
	}

	sm.logger.WithFields(logrus.Fields{
		"definition_id": definition.ID,
		"name":          definition.Name,
		"version":       definition.Version,
	}).Info("Saga definition stored")

	return nil
}

// GetSagaDefinition retrieves a saga definition by name and version
func (sm *StateManager) GetSagaDefinition(ctx context.Context, name string) (*SagaDefinition, error) {
	if sm.pool == nil {
		return nil, fmt.Errorf("database not available")
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Get the most recent active version
	query := `
		SELECT id, name, description, version, definition
		FROM saga_definitions 
		WHERE name = $1 AND is_active = true
		ORDER BY created_at DESC
		LIMIT 1`

	row := sm.pool.QueryRow(ctx, query, name)

	var record SagaDefinitionRecord
	var definitionJSON []byte

	err := row.Scan(
		&record.ID, &record.Name, &record.Description,
		&record.Version, &definitionJSON,
	)

	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("saga definition not found: %s", name)
		}
		return nil, fmt.Errorf("failed to scan saga definition: %w", err)
	}

	// Unmarshal definition
	var definition SagaDefinition
	if err := json.Unmarshal(definitionJSON, &definition); err != nil {
		return nil, fmt.Errorf("failed to unmarshal saga definition: %w", err)
	}

	return &definition, nil
}

// ListActiveSagas returns a list of active saga instances
func (sm *StateManager) ListActiveSagas(ctx context.Context, limit, offset int) ([]*SagaInstance, error) {
	if sm.pool == nil {
		return nil, fmt.Errorf("database not available")
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	query := `
		SELECT id, saga_type, state, data, steps, current_step,
		       started_at, updated_at, completed_at, failed_at,
		       error, retry_count, version, metadata
		FROM saga_instances 
		WHERE state IN ('started', 'running', 'compensating')
		ORDER BY started_at DESC
		LIMIT $1 OFFSET $2`

	rows, err := sm.pool.Query(ctx, query, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("failed to query active sagas: %w", err)
	}
	defer rows.Close()

	var instances []*SagaInstance

	for rows.Next() {
		var record SagaStateRecord
		var dataJSON, stepsJSON, metadataJSON []byte

		err := rows.Scan(
			&record.ID, &record.SagaType, &record.State,
			&dataJSON, &stepsJSON, &record.CurrentStep,
			&record.StartedAt, &record.UpdatedAt, &record.CompletedAt,
			&record.FailedAt, &record.Error, &record.RetryCount,
			&record.Version, &metadataJSON,
		)

		if err != nil {
			return nil, fmt.Errorf("failed to scan saga record: %w", err)
		}

		// Unmarshal JSON fields
		if err := json.Unmarshal(dataJSON, &record.Data); err != nil {
			continue // Skip malformed records
		}
		if err := json.Unmarshal(stepsJSON, &record.Steps); err != nil {
			continue
		}
		if err := json.Unmarshal(metadataJSON, &record.Metadata); err != nil {
			continue
		}

		instance := &SagaInstance{
			ID:          record.ID,
			State:       record.State,
			Data:        record.Data,
			Steps:       record.Steps,
			CurrentStep: record.CurrentStep,
			StartedAt:   record.StartedAt,
			UpdatedAt:   record.UpdatedAt,
			CompletedAt: record.CompletedAt,
			FailedAt:    record.FailedAt,
			Error:       record.Error,
			RetryCount:  record.RetryCount,
			Metadata:    record.Metadata,
		}

		instances = append(instances, instance)
	}

	return instances, nil
}

// GetSagaStatistics returns statistics about saga instances
func (sm *StateManager) GetSagaStatistics(ctx context.Context) (*SagaMetrics, error) {
	if sm.pool == nil {
		return nil, fmt.Errorf("database not available")
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	query := `
		SELECT 
			COUNT(*) as total_sagas,
			COUNT(CASE WHEN state IN ('started', 'running', 'compensating') THEN 1 END) as active_sagas,
			COUNT(CASE WHEN state = 'completed' THEN 1 END) as completed_sagas,
			COUNT(CASE WHEN state = 'failed' THEN 1 END) as failed_sagas,
			COUNT(CASE WHEN state = 'compensated' THEN 1 END) as compensated_sagas,
			AVG(CASE WHEN completed_at IS NOT NULL THEN 
				EXTRACT(EPOCH FROM (completed_at - started_at)) 
			END) as avg_completion_seconds
		FROM saga_instances`

	row := sm.pool.QueryRow(ctx, query)

	var metrics SagaMetrics
	var avgCompletionSeconds sql.NullFloat64

	err := row.Scan(
		&metrics.TotalSagas,
		&metrics.ActiveSagas,
		&metrics.CompletedSagas,
		&metrics.FailedSagas,
		&metrics.CompensatedSagas,
		&avgCompletionSeconds,
	)

	if err != nil {
		return nil, fmt.Errorf("failed to get saga statistics: %w", err)
	}

	if avgCompletionSeconds.Valid {
		metrics.AverageCompletionTime = time.Duration(avgCompletionSeconds.Float64) * time.Second
	}

	// Get saga counts by type
	typeQuery := `
		SELECT saga_type, COUNT(*) 
		FROM saga_instances 
		WHERE saga_type != ''
		GROUP BY saga_type`

	typeRows, err := sm.pool.Query(ctx, typeQuery)
	if err == nil {
		defer typeRows.Close()
		metrics.SagasByType = make(map[string]int64)

		for typeRows.Next() {
			var sagaType string
			var count int64
			if typeRows.Scan(&sagaType, &count) == nil {
				metrics.SagasByType[sagaType] = count
			}
		}
	}

	metrics.LastUpdated = time.Now().UTC()

	return &metrics, nil
}

// getSagaCacheKey generates a cache key for a saga instance
func (sm *StateManager) getSagaCacheKey(sagaID string) string {
	return fmt.Sprintf("%sinstance:%s", sm.config.StateStorageTTL, sagaID)
}

// GetHealthStatus returns the health status of the state manager
func (sm *StateManager) GetHealthStatus(ctx context.Context) map[string]interface{} {
	sm.mutex.RLock()
	defer sm.mutex.RUnlock()

	status := map[string]interface{}{
		"initialized":         sm.isInitialized,
		"persistence_enabled": sm.config.PersistenceEnabled,
		"cache_available":     sm.cache != nil,
		"database_available":  sm.pool != nil,
		"timestamp":           time.Now().UTC(),
	}

	// Test database connection
	if sm.pool != nil {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		if err := sm.pool.Ping(ctx); err != nil {
			status["database_status"] = "unhealthy"
			status["database_error"] = err.Error()
		} else {
			status["database_status"] = "healthy"
		}
	}

	// Get statistics if available
	if sm.pool != nil {
		if stats, err := sm.GetSagaStatistics(ctx); err == nil {
			status["total_sagas"] = stats.TotalSagas
			status["active_sagas"] = stats.ActiveSagas
		}
	}

	return status
}

// Shutdown gracefully shuts down the state manager
func (sm *StateManager) Shutdown(ctx context.Context) error {
	sm.logger.Info("Shutting down State Manager")

	// Signal shutdown
	close(sm.shutdownChan)

	sm.logger.Info("State Manager shutdown completed")
	return nil
}
