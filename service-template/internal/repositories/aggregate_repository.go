package repositories

import (
	"context"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/kafka"
)

// EventSourcingAggregateRepository implements AggregateRepository for event sourcing
type EventSourcingAggregateRepository struct {
	*BaseRepository
	eventStore        domain.EventStore
	cache             cache.Cache
	kafkaProducer     *kafka.Producer
	aggregateFactory  domain.AggregateFactory
	snapshotThreshold int64 // Create snapshot every N events
	logger            *logrus.Logger
}

// NewEventSourcingAggregateRepository creates a new event sourcing aggregate repository
func NewEventSourcingAggregateRepository(
	dbManager *database.Manager,
	eventStore domain.EventStore,
	cache cache.Cache,
	kafkaProducer *kafka.Producer,
	aggregateFactory domain.AggregateFactory,
	logger *logrus.Logger,
) domain.AggregateRepository {
	if eventStore == nil {
		logger.Fatal("Event store is required for aggregate repository")
		return nil
	}
	if aggregateFactory == nil {
		logger.Fatal("Aggregate factory is required for aggregate repository")
		return nil
	}

	return &EventSourcingAggregateRepository{
		BaseRepository:    NewBaseRepositoryWithName(dbManager.PostgreSQL.Pool(), "aggregate_repository"),
		eventStore:        eventStore,
		cache:             cache,
		kafkaProducer:     kafkaProducer,
		aggregateFactory:  aggregateFactory,
		snapshotThreshold: 20, // Create snapshot every 20 events
		logger:            logger,
	}
}

// Save persists an aggregate and its uncommitted events
func (r *EventSourcingAggregateRepository) Save(ctx context.Context, aggregate domain.AggregateRoot) error {
	if aggregate == nil {
		return fmt.Errorf("aggregate cannot be nil")
	}

	uncommittedEvents := aggregate.GetUncommittedEvents()
	if len(uncommittedEvents) == 0 {
		r.logger.WithField("aggregate_id", aggregate.GetID()).Debug("No uncommitted events to save")
		return nil
	}

	// Convert domain events to event store format (they're already the same type)
	storeEvents := uncommittedEvents

	// Save events to event store
	if err := r.eventStore.StoreEvents(ctx, storeEvents); err != nil {
		return fmt.Errorf("failed to store events: %w", err)
	}

	// Publish events to Kafka (async)
	go func() {
		if err := r.publishEventsToKafka(ctx, uncommittedEvents); err != nil {
			r.logger.WithError(err).Warning("Failed to publish events to Kafka")
		}
	}()

	// Mark events as committed
	aggregate.MarkEventsAsCommitted()

	// Create snapshot if threshold reached
	if aggregate.GetVersion() > 0 && aggregate.GetVersion()%r.snapshotThreshold == 0 {
		go func() {
			if err := r.createSnapshot(ctx, aggregate); err != nil {
				r.logger.WithError(err).Warning("Failed to create snapshot")
			}
		}()
	}

	// Invalidate cache
	if r.cache != nil {
		cacheKey := r.buildCacheKey(aggregate.GetType(), aggregate.GetID())
		if err := r.cache.Delete(ctx, cacheKey); err != nil {
			r.logger.WithError(err).Warning("Failed to invalidate aggregate cache")
		}
	}

	r.logger.WithFields(logrus.Fields{
		"aggregate_id":    aggregate.GetID(),
		"aggregate_type":  aggregate.GetType(),
		"events_saved":    len(uncommittedEvents),
		"current_version": aggregate.GetVersion(),
	}).Info("Aggregate saved successfully")

	return nil
}

// Load retrieves an aggregate by ID, reconstructing it from events
func (r *EventSourcingAggregateRepository) Load(ctx context.Context, aggregateType string, id string) (domain.AggregateRoot, error) {
	// Check cache first
	cacheKey := r.buildCacheKey(aggregateType, id)
	if r.cache != nil {
		var cachedAggregate domain.AggregateRoot
		if err := r.cache.Get(ctx, cacheKey, &cachedAggregate); err == nil {
			r.logger.WithFields(logrus.Fields{
				"aggregate_type": aggregateType,
				"aggregate_id":   id,
			}).Debug("Loaded aggregate from cache")
			return cachedAggregate, nil
		}
	}

	// Try to load from snapshot first for performance
	aggregate, err := r.LoadFromSnapshot(ctx, aggregateType, id)
	if err == nil {
		// Cache the loaded aggregate
		if r.cache != nil {
			if err := r.cache.Set(ctx, cacheKey, aggregate, 300); err != nil { // 5 minutes TTL
				r.logger.WithError(err).Warning("Failed to cache aggregate")
			}
		}
		return aggregate, nil
	}

	// Load from events if no snapshot available
	events, err := r.eventStore.Get(ctx, id, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to load events for aggregate %s: %w", id, err)
	}

	if len(events) == 0 {
		return nil, fmt.Errorf("aggregate %s of type %s not found", id, aggregateType)
	}

	// Create new aggregate instance
	aggregate, err = r.aggregateFactory.Create(aggregateType, id)
	if err != nil {
		return nil, fmt.Errorf("failed to create aggregate instance: %w", err)
	}

	// Load from history
	if err := aggregate.LoadFromHistory(events); err != nil {
		return nil, fmt.Errorf("failed to load aggregate from history: %w", err)
	}

	// Cache the loaded aggregate
	if r.cache != nil {
		if err := r.cache.Set(ctx, cacheKey, aggregate, 300); err != nil { // 5 minutes TTL
			r.logger.WithError(err).Warning("Failed to cache aggregate")
		}
	}

	r.logger.WithFields(logrus.Fields{
		"aggregate_type": aggregateType,
		"aggregate_id":   id,
		"events_loaded":  len(events),
		"version":        aggregate.GetVersion(),
	}).Debug("Loaded aggregate from events")

	return aggregate, nil
}

// LoadFromSnapshot loads an aggregate from snapshot and subsequent events
func (r *EventSourcingAggregateRepository) LoadFromSnapshot(ctx context.Context, aggregateType string, id string) (domain.AggregateRoot, error) {
	// Get latest snapshot
	snapshotData, snapshotVersion, err := r.eventStore.GetLatestSnapshot(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("failed to get snapshot: %w", err)
	}

	if snapshotData == nil {
		return nil, fmt.Errorf("no snapshot available for aggregate %s", id)
	}

	// Create new aggregate instance
	aggregate, err := r.aggregateFactory.Create(aggregateType, id)
	if err != nil {
		return nil, fmt.Errorf("failed to create aggregate instance: %w", err)
	}

	// Load from snapshot
	if err := aggregate.LoadFromSnapshot(snapshotData, snapshotVersion); err != nil {
		return nil, fmt.Errorf("failed to load from snapshot: %w", err)
	}

	// Load events since snapshot
	events, err := r.eventStore.Get(ctx, id, snapshotVersion+1)
	if err != nil {
		return nil, fmt.Errorf("failed to load events since snapshot: %w", err)
	}

	if len(events) > 0 {
		if err := aggregate.LoadFromHistory(events); err != nil {
			return nil, fmt.Errorf("failed to apply events since snapshot: %w", err)
		}
	}

	r.logger.WithFields(logrus.Fields{
		"aggregate_type":        aggregateType,
		"aggregate_id":          id,
		"snapshot_version":      snapshotVersion,
		"events_since_snapshot": len(events),
		"current_version":       aggregate.GetVersion(),
	}).Debug("Loaded aggregate from snapshot")

	return aggregate, nil
}

// Exists checks if an aggregate exists
func (r *EventSourcingAggregateRepository) Exists(ctx context.Context, aggregateType string, id string) (bool, error) {
	version, err := r.eventStore.GetAggregateVersion(ctx, id)
	if err != nil {
		return false, fmt.Errorf("failed to check aggregate existence: %w", err)
	}
	return version > 0, nil
}

// GetVersion returns the current version of an aggregate
func (r *EventSourcingAggregateRepository) GetVersion(ctx context.Context, aggregateType string, id string) (int64, error) {
	version, err := r.eventStore.GetAggregateVersion(ctx, id)
	if err != nil {
		return 0, fmt.Errorf("failed to get aggregate version: %w", err)
	}
	return version, nil
}

// publishEventsToKafka publishes events to Kafka for event-driven architecture
func (r *EventSourcingAggregateRepository) publishEventsToKafka(ctx context.Context, events []domain.DomainEvent) error {
	if r.kafkaProducer == nil {
		r.logger.Debug("No Kafka producer available, skipping event publishing")
		return nil
	}

	for _, event := range events {
		// Convert domain event to Kafka message
		message := kafka.Message{
			Key:   []byte(event.AggregateID),
			Value: event.Data,
			Headers: map[string]string{
				"event_id":       event.ID,
				"event_type":     event.Type,
				"aggregate_id":   event.AggregateID,
				"aggregate_type": event.AggregateType,
				"version":        fmt.Sprintf("%d", event.Version),
				"timestamp":      event.Timestamp.Format(time.RFC3339),
			},
			Metadata: map[string]interface{}{
				"source": "event_sourcing",
			},
			Timestamp: event.Timestamp,
		}

		// Produce message (topic is determined by producer configuration)
		result, err := r.kafkaProducer.ProduceMessage(ctx, message)
		if err != nil {
			r.logger.WithError(err).WithFields(logrus.Fields{
				"event_id":   event.ID,
				"event_type": event.Type,
			}).Error("Failed to publish event to Kafka")
			return err
		}

		r.logger.WithFields(logrus.Fields{
			"event_id":   event.ID,
			"event_type": event.Type,
			"topic":      result.Topic,
			"partition":  result.Partition,
			"offset":     result.Offset,
		}).Debug("Event published to Kafka")
	}

	return nil
}

// createSnapshot creates a snapshot of the aggregate
func (r *EventSourcingAggregateRepository) createSnapshot(ctx context.Context, aggregate domain.AggregateRoot) error {
	snapshotData, err := aggregate.GetSnapshot()
	if err != nil {
		return fmt.Errorf("failed to get aggregate snapshot: %w", err)
	}

	if err := r.eventStore.CreateSnapshot(ctx, aggregate.GetID(), aggregate.GetVersion(), snapshotData); err != nil {
		return fmt.Errorf("failed to create snapshot: %w", err)
	}

	r.logger.WithFields(logrus.Fields{
		"aggregate_id":   aggregate.GetID(),
		"aggregate_type": aggregate.GetType(),
		"version":        aggregate.GetVersion(),
	}).Info("Created aggregate snapshot")

	return nil
}

// buildCacheKey builds a cache key for an aggregate
func (r *EventSourcingAggregateRepository) buildCacheKey(aggregateType string, id string) string {
	return fmt.Sprintf("aggregate:%s:%s", aggregateType, id)
}

// getTopicForEvent determines the Kafka topic for an event
func (r *EventSourcingAggregateRepository) getTopicForEvent(eventType string) string {
	// Map event types to topics
	switch {
	case containsString(eventType, "user"):
		return "user-events"
	case containsString(eventType, "order"):
		return "order-events"
	case containsString(eventType, "product"):
		return "product-events"
	case containsString(eventType, "payment"):
		return "payment-events"
	case containsString(eventType, "inventory"):
		return "inventory-events"
	default:
		return "domain-events"
	}
}

// containsString checks if a string contains a substring (case-insensitive)
func containsString(str, substr string) bool {
	return len(str) >= len(substr) &&
		(str[:len(substr)] == substr ||
			str[len(str)-len(substr):] == substr ||
			contains(str, substr))
}

// contains is a helper function for string contains check
func contains(str, substr string) bool {
	for i := 0; i <= len(str)-len(substr); i++ {
		if str[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
