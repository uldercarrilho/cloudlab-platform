package eventsourcing

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/examples"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/kafka"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/repositories"
)

// EventSourcingCoordinator manages all event sourcing components
type EventSourcingCoordinator struct {
	eventStore          domain.EventStore
	aggregateRepository domain.AggregateRepository
	aggregateFactory    domain.AggregateFactory
	projectionManager   domain.ProjectionManager
	eventReplay         domain.EventReplay
	kafkaManager        *kafka.Manager
	cache               cache.Cache
	dbManager           *database.Manager
	logger              *logrus.Logger

	// Runtime state
	isInitialized bool
	eventHandlers map[string]func(ctx context.Context, event domain.DomainEvent) error
	mutex         sync.RWMutex
	shutdownChan  chan struct{}
}

// EventSourcingConfig holds configuration for event sourcing
type EventSourcingConfig struct {
	SnapshotThreshold    int64         `yaml:"snapshot_threshold" json:"snapshot_threshold"`
	EventReplayBatchSize int           `yaml:"event_replay_batch_size" json:"event_replay_batch_size"`
	ProjectionUpdateMode string        `yaml:"projection_update_mode" json:"projection_update_mode"` // sync, async
	KafkaTopicPrefix     string        `yaml:"kafka_topic_prefix" json:"kafka_topic_prefix"`
	EnableSnapshots      bool          `yaml:"enable_snapshots" json:"enable_snapshots"`
	EnableProjections    bool          `yaml:"enable_projections" json:"enable_projections"`
	CacheTTL             time.Duration `yaml:"cache_ttl" json:"cache_ttl"`
}

// NewEventSourcingCoordinator creates a new event sourcing coordinator
func NewEventSourcingCoordinator(
	dbManager *database.Manager,
	kafkaManager *kafka.Manager,
	cache cache.Cache,
	config *EventSourcingConfig,
	logger *logrus.Logger,
) (*EventSourcingCoordinator, error) {
	if dbManager == nil {
		return nil, fmt.Errorf("database manager is required")
	}
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	// Set default config if not provided
	if config == nil {
		config = &EventSourcingConfig{
			SnapshotThreshold:    20,
			EventReplayBatchSize: 100,
			ProjectionUpdateMode: "async",
			KafkaTopicPrefix:     "eventsourcing",
			EnableSnapshots:      true,
			EnableProjections:    true,
			CacheTTL:             300 * time.Second,
		}
	}

	coordinator := &EventSourcingCoordinator{
		dbManager:     dbManager,
		kafkaManager:  kafkaManager,
		cache:         cache,
		logger:        logger,
		eventHandlers: make(map[string]func(ctx context.Context, event domain.DomainEvent) error),
		shutdownChan:  make(chan struct{}),
	}

	return coordinator, nil
}

// Initialize sets up all event sourcing components
func (c *EventSourcingCoordinator) Initialize(ctx context.Context) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.isInitialized {
		return nil
	}

	c.logger.Info("Initializing Event Sourcing Coordinator")

	// Initialize event store
	if err := c.initializeEventStore(); err != nil {
		return fmt.Errorf("failed to initialize event store: %w", err)
	}

	// Initialize aggregate factory
	if err := c.initializeAggregateFactory(); err != nil {
		return fmt.Errorf("failed to initialize aggregate factory: %w", err)
	}

	// Initialize Kafka components
	if err := c.initializeKafkaComponents(ctx); err != nil {
		return fmt.Errorf("failed to initialize Kafka components: %w", err)
	}

	// Initialize aggregate repository
	if err := c.initializeAggregateRepository(); err != nil {
		return fmt.Errorf("failed to initialize aggregate repository: %w", err)
	}

	// Initialize projection manager
	if err := c.initializeProjectionManager(); err != nil {
		return fmt.Errorf("failed to initialize projection manager: %w", err)
	}

	// Initialize event replay
	if err := c.initializeEventReplay(); err != nil {
		return fmt.Errorf("failed to initialize event replay: %w", err)
	}

	// Start event processing
	if err := c.startEventProcessing(ctx); err != nil {
		return fmt.Errorf("failed to start event processing: %w", err)
	}

	c.isInitialized = true
	c.logger.Info("Event Sourcing Coordinator initialized successfully")

	return nil
}

// initializeEventStore creates and configures the event store
func (c *EventSourcingCoordinator) initializeEventStore() error {
	c.eventStore = repositories.NewEventStore(c.dbManager, c.cache, c.logger)
	if c.eventStore == nil {
		return fmt.Errorf("failed to create event store")
	}

	c.logger.Info("Event store initialized")
	return nil
}

// initializeAggregateFactory sets up the aggregate factory with known types
func (c *EventSourcingCoordinator) initializeAggregateFactory() error {
	factory := domain.NewDefaultAggregateFactory()

	// Register known aggregate types
	userFactory := examples.NewUserAggregateFactory(c.logger)
	factory.RegisterType("User", userFactory.Create)

	// TODO: Register other aggregate types as they are implemented
	// factory.RegisterType("Order", orderFactory.Create)
	// factory.RegisterType("Product", productFactory.Create)

	c.aggregateFactory = factory
	c.logger.WithField("supported_types", factory.GetSupportedTypes()).Info("Aggregate factory initialized")

	return nil
}

// initializeKafkaComponents sets up Kafka producer and consumer
func (c *EventSourcingCoordinator) initializeKafkaComponents(ctx context.Context) error {
	if c.kafkaManager == nil {
		c.logger.Warning("Kafka manager not available, event publishing will be disabled")
		return nil
	}

	// For now, we'll use the basic Kafka manager functionality
	// The producer and consumer will be created when needed
	c.logger.Info("Kafka components initialized")
	return nil
}

// initializeAggregateRepository creates the aggregate repository
func (c *EventSourcingCoordinator) initializeAggregateRepository() error {
	c.aggregateRepository = repositories.NewEventSourcingAggregateRepository(
		c.dbManager,
		c.eventStore,
		c.cache,
		nil, // No Kafka producer for now
		c.aggregateFactory,
		c.logger,
	)

	c.logger.Info("Aggregate repository initialized")
	return nil
}

// initializeProjectionManager sets up projection management
func (c *EventSourcingCoordinator) initializeProjectionManager() error {
	c.projectionManager = domain.NewDefaultProjectionManager(c.cache, c.logger)

	// Register built-in projections
	userProjection := domain.NewUserProjection(c.cache, c.logger)
	if err := c.projectionManager.RegisterProjection(userProjection); err != nil {
		return fmt.Errorf("failed to register user projection: %w", err)
	}

	c.logger.WithField("projections_count", len(c.projectionManager.GetAllProjections())).Info("Projection manager initialized")
	return nil
}

// initializeEventReplay sets up event replay functionality
func (c *EventSourcingCoordinator) initializeEventReplay() error {
	c.eventReplay = domain.NewDefaultEventReplay(
		c.eventStore,
		c.aggregateFactory,
		c.projectionManager,
		c.logger,
	)

	c.logger.Info("Event replay initialized")
	return nil
}

// startEventProcessing begins processing events from Kafka
func (c *EventSourcingCoordinator) startEventProcessing(ctx context.Context) error {
	if c.kafkaManager == nil {
		c.logger.Warning("Kafka manager not available, event processing will be disabled")
		return nil
	}

	// For now, event processing will be handled separately
	// This can be implemented later when needed
	c.logger.Info("Event processing placeholder initialized")
	return nil
}

// GetAggregateRepository returns the aggregate repository
func (c *EventSourcingCoordinator) GetAggregateRepository() domain.AggregateRepository {
	return c.aggregateRepository
}

// GetProjectionManager returns the projection manager
func (c *EventSourcingCoordinator) GetProjectionManager() domain.ProjectionManager {
	return c.projectionManager
}

// GetEventReplay returns the event replay component
func (c *EventSourcingCoordinator) GetEventReplay() domain.EventReplay {
	return c.eventReplay
}

// GetEventStore returns the event store
func (c *EventSourcingCoordinator) GetEventStore() domain.EventStore {
	return c.eventStore
}

// GetAggregateFactory returns the aggregate factory
func (c *EventSourcingCoordinator) GetAggregateFactory() domain.AggregateFactory {
	return c.aggregateFactory
}

// ReplayEvents replays events from a specific timestamp
func (c *EventSourcingCoordinator) ReplayEvents(ctx context.Context, fromTimestamp time.Time) error {
	c.logger.WithField("from_timestamp", fromTimestamp).Info("Starting event replay")

	if err := c.eventReplay.ReplayAll(ctx, fromTimestamp); err != nil {
		return fmt.Errorf("failed to replay events: %w", err)
	}

	if err := c.eventReplay.ReplayToProjections(ctx, fromTimestamp); err != nil {
		return fmt.Errorf("failed to replay events to projections: %w", err)
	}

	c.logger.Info("Event replay completed successfully")
	return nil
}

// Shutdown gracefully shuts down the event sourcing coordinator
func (c *EventSourcingCoordinator) Shutdown(ctx context.Context) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if !c.isInitialized {
		return nil
	}

	c.logger.Info("Shutting down Event Sourcing Coordinator")

	// Signal shutdown
	close(c.shutdownChan)

	// Close Kafka manager if available
	if c.kafkaManager != nil {
		if err := c.kafkaManager.Close(); err != nil {
			c.logger.WithError(err).Warning("Error closing Kafka manager")
		}
	}

	c.isInitialized = false
	c.logger.Info("Event Sourcing Coordinator shutdown completed")

	return nil
}

// GetHealthStatus returns the health status of event sourcing components
func (c *EventSourcingCoordinator) GetHealthStatus(ctx context.Context) map[string]interface{} {
	status := map[string]interface{}{
		"initialized": c.isInitialized,
		"timestamp":   time.Now().UTC(),
	}

	// Check event store health
	if c.eventStore != nil {
		if stats, err := c.eventStore.GetStatistics(ctx); err == nil {
			status["event_store"] = map[string]interface{}{
				"status":            "healthy",
				"total_events":      stats.TotalEvents,
				"unique_aggregates": stats.UniqueAggregates,
				"total_snapshots":   stats.TotalSnapshots,
			}
		} else {
			status["event_store"] = map[string]interface{}{
				"status": "unhealthy",
				"error":  err.Error(),
			}
		}
	}

	// Check projection manager health
	if c.projectionManager != nil {
		projections := c.projectionManager.GetAllProjections()
		status["projections"] = map[string]interface{}{
			"status": "healthy",
			"count":  len(projections),
		}
	}

	// Check aggregate factory health
	if c.aggregateFactory != nil {
		status["aggregate_factory"] = map[string]interface{}{
			"status":          "healthy",
			"supported_types": c.aggregateFactory.GetSupportedTypes(),
		}
	}

	return status
}
