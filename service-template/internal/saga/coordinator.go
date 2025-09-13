package saga

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/kafka"
)

// SagaCoordinator manages saga orchestration and choreography
type SagaCoordinator struct {
	stateManager  *StateManager
	choreographer *ChoreographyManager
	compensator   *CompensationManager
	monitor       *SagaMonitor
	kafkaManager  *kafka.Manager
	cache         cache.Cache
	dbManager     *database.Manager
	logger        *logrus.Logger
	config        *SagaConfig

	// Runtime state
	activeSagas   map[string]*SagaInstance
	sagaHandlers  map[string]SagaHandler
	eventHandlers map[string]func(ctx context.Context, event *domain.BaseEvent) error
	mutex         sync.RWMutex
	shutdownChan  chan struct{}
	isInitialized bool
}

// SagaConfig holds configuration for saga coordination
type SagaConfig struct {
	// Choreography settings
	EventTimeout         time.Duration `yaml:"event_timeout" json:"event_timeout"`
	MaxRetries           int           `yaml:"max_retries" json:"max_retries"`
	RetryBackoffInterval time.Duration `yaml:"retry_backoff_interval" json:"retry_backoff_interval"`

	// State management
	StateStorageTTL    time.Duration `yaml:"state_storage_ttl" json:"state_storage_ttl"`
	CleanupInterval    time.Duration `yaml:"cleanup_interval" json:"cleanup_interval"`
	PersistenceEnabled bool          `yaml:"persistence_enabled" json:"persistence_enabled"`

	// Monitoring
	MetricsEnabled  bool `yaml:"metrics_enabled" json:"metrics_enabled"`
	TracingEnabled  bool `yaml:"tracing_enabled" json:"tracing_enabled"`
	AuditLogEnabled bool `yaml:"audit_log_enabled" json:"audit_log_enabled"`

	// Kafka topics
	SagaEventTopic    string `yaml:"saga_event_topic" json:"saga_event_topic"`
	CompensationTopic string `yaml:"compensation_topic" json:"compensation_topic"`
	MonitoringTopic   string `yaml:"monitoring_topic" json:"monitoring_topic"`
}

// DefaultSagaConfig returns default configuration for saga coordination
func DefaultSagaConfig() *SagaConfig {
	return &SagaConfig{
		EventTimeout:         30 * time.Second,
		MaxRetries:           3,
		RetryBackoffInterval: 5 * time.Second,
		StateStorageTTL:      24 * time.Hour,
		CleanupInterval:      1 * time.Hour,
		PersistenceEnabled:   true,
		MetricsEnabled:       true,
		TracingEnabled:       true,
		AuditLogEnabled:      true,
		SagaEventTopic:       "saga-events",
		CompensationTopic:    "saga-compensations",
		MonitoringTopic:      "saga-monitoring",
	}
}

// NewSagaCoordinator creates a new saga coordinator
func NewSagaCoordinator(
	dbManager *database.Manager,
	kafkaManager *kafka.Manager,
	cache cache.Cache,
	config *SagaConfig,
	logger *logrus.Logger,
) (*SagaCoordinator, error) {
	if dbManager == nil {
		return nil, fmt.Errorf("database manager is required")
	}
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	// Use default config if not provided
	if config == nil {
		config = DefaultSagaConfig()
	}

	coordinator := &SagaCoordinator{
		dbManager:     dbManager,
		kafkaManager:  kafkaManager,
		cache:         cache,
		config:        config,
		logger:        logger,
		activeSagas:   make(map[string]*SagaInstance),
		sagaHandlers:  make(map[string]SagaHandler),
		eventHandlers: make(map[string]func(ctx context.Context, event *domain.BaseEvent) error),
		shutdownChan:  make(chan struct{}),
	}

	return coordinator, nil
}

// Initialize sets up all saga components
func (sc *SagaCoordinator) Initialize(ctx context.Context) error {
	sc.mutex.Lock()
	defer sc.mutex.Unlock()

	if sc.isInitialized {
		return nil
	}

	sc.logger.Info("Initializing Saga Coordinator")

	// Initialize state manager
	if err := sc.initializeStateManager(); err != nil {
		return fmt.Errorf("failed to initialize state manager: %w", err)
	}

	// Initialize choreography manager
	if err := sc.initializeChoreographyManager(); err != nil {
		return fmt.Errorf("failed to initialize choreography manager: %w", err)
	}

	// Initialize compensation manager
	if err := sc.initializeCompensationManager(); err != nil {
		return fmt.Errorf("failed to initialize compensation manager: %w", err)
	}

	// Initialize monitoring
	if err := sc.initializeMonitoring(); err != nil {
		return fmt.Errorf("failed to initialize monitoring: %w", err)
	}

	// Start background processes
	if err := sc.startBackgroundProcesses(ctx); err != nil {
		return fmt.Errorf("failed to start background processes: %w", err)
	}

	sc.isInitialized = true
	sc.logger.Info("Saga Coordinator initialized successfully")

	return nil
}

// initializeStateManager creates and configures the saga state manager
func (sc *SagaCoordinator) initializeStateManager() error {
	var err error
	sc.stateManager, err = NewStateManager(sc.dbManager, sc.cache, sc.config, sc.logger)
	if err != nil {
		return fmt.Errorf("failed to create state manager: %w", err)
	}

	sc.logger.Info("Saga state manager initialized")
	return nil
}

// initializeChoreographyManager creates and configures the choreography manager
func (sc *SagaCoordinator) initializeChoreographyManager() error {
	var err error
	sc.choreographer, err = NewChoreographyManager(sc.kafkaManager, sc.stateManager, sc.config, sc.logger)
	if err != nil {
		return fmt.Errorf("failed to create choreography manager: %w", err)
	}

	sc.logger.Info("Saga choreography manager initialized")
	return nil
}

// initializeCompensationManager creates and configures the compensation manager
func (sc *SagaCoordinator) initializeCompensationManager() error {
	var err error
	sc.compensator, err = NewCompensationManager(sc.kafkaManager, sc.stateManager, sc.config, sc.logger)
	if err != nil {
		return fmt.Errorf("failed to create compensation manager: %w", err)
	}

	sc.logger.Info("Saga compensation manager initialized")
	return nil
}

// initializeMonitoring creates and configures saga monitoring
func (sc *SagaCoordinator) initializeMonitoring() error {
	var err error
	sc.monitor, err = NewSagaMonitor(sc.kafkaManager, sc.stateManager, sc.config, sc.logger)
	if err != nil {
		return fmt.Errorf("failed to create saga monitor: %w", err)
	}

	sc.logger.Info("Saga monitoring initialized")
	return nil
}

// startBackgroundProcesses starts cleanup and monitoring processes
func (sc *SagaCoordinator) startBackgroundProcesses(ctx context.Context) error {
	// Start cleanup process
	go sc.runCleanupProcess(ctx)

	// Start saga monitoring
	if sc.config.MetricsEnabled {
		go sc.runMonitoringProcess(ctx)
	}

	// Start event processing from Kafka
	if sc.kafkaManager != nil && sc.kafkaManager.IsEnabled() {
		go sc.runEventProcessing(ctx)
	}

	sc.logger.Info("Saga background processes started")
	return nil
}

// StartSaga initiates a new saga
func (sc *SagaCoordinator) StartSaga(ctx context.Context, sagaDefinition *SagaDefinition, initialData map[string]interface{}) (*SagaInstance, error) {
	sc.mutex.Lock()
	defer sc.mutex.Unlock()

	sagaID := uuid.New().String()
	instance := &SagaInstance{
		ID:         sagaID,
		Definition: sagaDefinition,
		State:      SagaStateStarted,
		Data:       initialData,
		Steps:      make([]SagaStepInstance, len(sagaDefinition.Steps)),
		StartedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}

	// Initialize step instances
	for i, step := range sagaDefinition.Steps {
		instance.Steps[i] = SagaStepInstance{
			StepID:    step.ID,
			State:     SagaStepStatePending,
			CreatedAt: time.Now().UTC(),
		}
	}

	// Store saga instance
	if err := sc.stateManager.StoreSagaInstance(ctx, instance); err != nil {
		return nil, fmt.Errorf("failed to store saga instance: %w", err)
	}

	// Add to active sagas
	sc.activeSagas[sagaID] = instance

	// Start choreography execution
	if err := sc.choreographer.StartSaga(ctx, instance); err != nil {
		return nil, fmt.Errorf("failed to start saga choreography: %w", err)
	}

	// Record saga start event
	if err := sc.monitor.RecordSagaEvent(ctx, sagaID, SagaEventTypeStarted, "Saga started successfully", instance); err != nil {
		sc.logger.WithError(err).Warning("Failed to record saga start event")
	}

	sc.logger.WithFields(logrus.Fields{
		"saga_id":   sagaID,
		"saga_type": sagaDefinition.Name,
	}).Info("Saga started successfully")

	return instance, nil
}

// ProcessSagaEvent processes an incoming saga event
func (sc *SagaCoordinator) ProcessSagaEvent(ctx context.Context, event *SagaEvent) error {
	sc.mutex.RLock()
	instance, exists := sc.activeSagas[event.SagaID]
	sc.mutex.RUnlock()

	if !exists {
		// Try to load from persistent storage
		var err error
		instance, err = sc.stateManager.GetSagaInstance(ctx, event.SagaID)
		if err != nil {
			return fmt.Errorf("saga instance %s not found: %w", event.SagaID, err)
		}

		sc.mutex.Lock()
		sc.activeSagas[event.SagaID] = instance
		sc.mutex.Unlock()
	}

	// Process the event through choreography manager
	if err := sc.choreographer.ProcessEvent(ctx, event, instance); err != nil {
		return fmt.Errorf("failed to process saga event: %w", err)
	}

	// Update saga state
	if err := sc.stateManager.UpdateSagaInstance(ctx, instance); err != nil {
		return fmt.Errorf("failed to update saga state: %w", err)
	}

	return nil
}

// RegisterSagaHandler registers a handler for a specific saga type
func (sc *SagaCoordinator) RegisterSagaHandler(sagaType string, handler SagaHandler) error {
	sc.mutex.Lock()
	defer sc.mutex.Unlock()

	sc.sagaHandlers[sagaType] = handler
	sc.logger.WithField("saga_type", sagaType).Info("Saga handler registered")

	return nil
}

// GetSagaInstance retrieves a saga instance by ID
func (sc *SagaCoordinator) GetSagaInstance(ctx context.Context, sagaID string) (*SagaInstance, error) {
	// Try active sagas first
	sc.mutex.RLock()
	if instance, exists := sc.activeSagas[sagaID]; exists {
		sc.mutex.RUnlock()
		return instance, nil
	}
	sc.mutex.RUnlock()

	// Load from persistent storage
	return sc.stateManager.GetSagaInstance(ctx, sagaID)
}

// GetActiveSagas returns all currently active sagas
func (sc *SagaCoordinator) GetActiveSagas() map[string]*SagaInstance {
	sc.mutex.RLock()
	defer sc.mutex.RUnlock()

	// Create a copy to avoid data races
	result := make(map[string]*SagaInstance, len(sc.activeSagas))
	for k, v := range sc.activeSagas {
		result[k] = v
	}

	return result
}

// runCleanupProcess periodically cleans up completed and expired sagas
func (sc *SagaCoordinator) runCleanupProcess(ctx context.Context) {
	ticker := time.NewTicker(sc.config.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-sc.shutdownChan:
			return
		case <-ticker.C:
			sc.performCleanup(ctx)
		}
	}
}

// performCleanup removes completed and expired sagas
func (sc *SagaCoordinator) performCleanup(ctx context.Context) {
	sc.mutex.Lock()
	defer sc.mutex.Unlock()

	now := time.Now().UTC()
	expiredSagas := make([]string, 0)

	for sagaID, instance := range sc.activeSagas {
		// Check if saga is completed or expired
		if instance.State == SagaStateCompleted || instance.State == SagaStateFailed ||
			now.Sub(instance.UpdatedAt) > sc.config.StateStorageTTL {
			expiredSagas = append(expiredSagas, sagaID)
		}
	}

	// Remove expired sagas from active list
	for _, sagaID := range expiredSagas {
		delete(sc.activeSagas, sagaID)
	}

	if len(expiredSagas) > 0 {
		sc.logger.WithField("cleaned_sagas", len(expiredSagas)).Info("Saga cleanup completed")
	}
}

// runMonitoringProcess periodically collects and reports saga metrics
func (sc *SagaCoordinator) runMonitoringProcess(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-sc.shutdownChan:
			return
		case <-ticker.C:
			if err := sc.monitor.CollectMetrics(ctx); err != nil {
				sc.logger.WithError(err).Warning("Failed to collect saga metrics")
			}
		}
	}
}

// runEventProcessing processes events from Kafka
func (sc *SagaCoordinator) runEventProcessing(ctx context.Context) {
	if sc.kafkaManager == nil {
		return
	}

	// This would be implemented to consume saga events from Kafka
	// For now, it's a placeholder for the event processing loop
	sc.logger.Info("Saga event processing started")
}

// GetHealthStatus returns the health status of saga components
func (sc *SagaCoordinator) GetHealthStatus(ctx context.Context) map[string]interface{} {
	sc.mutex.RLock()
	defer sc.mutex.RUnlock()

	status := map[string]interface{}{
		"initialized":    sc.isInitialized,
		"active_sagas":   len(sc.activeSagas),
		"total_handlers": len(sc.sagaHandlers),
		"timestamp":      time.Now().UTC(),
	}

	// Add component health status
	if sc.stateManager != nil {
		status["state_manager"] = sc.stateManager.GetHealthStatus(ctx)
	}
	if sc.choreographer != nil {
		status["choreography"] = sc.choreographer.GetHealthStatus()
	}
	if sc.compensator != nil {
		status["compensation"] = sc.compensator.GetHealthStatus()
	}
	if sc.monitor != nil {
		status["monitoring"] = sc.monitor.GetHealthStatus()
	}

	return status
}

// Shutdown gracefully shuts down the saga coordinator
func (sc *SagaCoordinator) Shutdown(ctx context.Context) error {
	sc.mutex.Lock()
	defer sc.mutex.Unlock()

	if !sc.isInitialized {
		return nil
	}

	sc.logger.Info("Shutting down Saga Coordinator")

	// Signal shutdown
	close(sc.shutdownChan)

	// Shutdown components
	var shutdownErrors []error

	if sc.monitor != nil {
		if err := sc.monitor.Shutdown(ctx); err != nil {
			shutdownErrors = append(shutdownErrors, fmt.Errorf("monitor shutdown error: %w", err))
		}
	}

	if sc.compensator != nil {
		if err := sc.compensator.Shutdown(ctx); err != nil {
			shutdownErrors = append(shutdownErrors, fmt.Errorf("compensator shutdown error: %w", err))
		}
	}

	if sc.choreographer != nil {
		if err := sc.choreographer.Shutdown(ctx); err != nil {
			shutdownErrors = append(shutdownErrors, fmt.Errorf("choreographer shutdown error: %w", err))
		}
	}

	if sc.stateManager != nil {
		if err := sc.stateManager.Shutdown(ctx); err != nil {
			shutdownErrors = append(shutdownErrors, fmt.Errorf("state manager shutdown error: %w", err))
		}
	}

	sc.isInitialized = false

	if len(shutdownErrors) > 0 {
		sc.logger.WithField("errors", shutdownErrors).Warning("Some components had shutdown errors")
		return fmt.Errorf("shutdown errors occurred: %v", shutdownErrors)
	}

	sc.logger.Info("Saga Coordinator shutdown completed")
	return nil
}
