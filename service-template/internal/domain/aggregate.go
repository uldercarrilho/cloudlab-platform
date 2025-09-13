package domain

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
)

// AggregateRoot defines the interface that all aggregate roots must implement
type AggregateRoot interface {
	// GetID returns the aggregate's unique identifier
	GetID() string

	// GetType returns the aggregate's type name
	GetType() string

	// GetVersion returns the current version of the aggregate
	GetVersion() int64

	// GetUncommittedEvents returns events that have not been persisted yet
	GetUncommittedEvents() []DomainEvent

	// MarkEventsAsCommitted marks all uncommitted events as committed
	MarkEventsAsCommitted()

	// LoadFromHistory reconstructs the aggregate state from historical events
	LoadFromHistory(events []DomainEvent) error

	// ApplyEvent applies a single event to the aggregate
	ApplyEvent(event DomainEvent) error

	// GetSnapshot returns the current state for snapshotting
	GetSnapshot() (interface{}, error)

	// LoadFromSnapshot reconstructs the aggregate from a snapshot
	LoadFromSnapshot(snapshot interface{}, version int64) error
}

// BaseAggregate provides common functionality for all aggregates
type BaseAggregate struct {
	id                string
	aggregateType     string
	version           int64
	uncommittedEvents []DomainEvent
	appliedEventIDs   map[string]bool
	createdAt         time.Time
	updatedAt         time.Time
	logger            *logrus.Logger
}

// NewBaseAggregate creates a new base aggregate
func NewBaseAggregate(id string, aggregateType string, logger *logrus.Logger) *BaseAggregate {
	if id == "" {
		id = uuid.New().String()
	}

	return &BaseAggregate{
		id:                id,
		aggregateType:     aggregateType,
		version:           0,
		uncommittedEvents: make([]DomainEvent, 0),
		appliedEventIDs:   make(map[string]bool),
		createdAt:         time.Now().UTC(),
		updatedAt:         time.Now().UTC(),
		logger:            logger,
	}
}

// GetID returns the aggregate's unique identifier
func (a *BaseAggregate) GetID() string {
	return a.id
}

// GetType returns the aggregate's type name
func (a *BaseAggregate) GetType() string {
	return a.aggregateType
}

// GetVersion returns the current version of the aggregate
func (a *BaseAggregate) GetVersion() int64 {
	return a.version
}

// GetUncommittedEvents returns events that have not been persisted yet
func (a *BaseAggregate) GetUncommittedEvents() []DomainEvent {
	return a.uncommittedEvents
}

// MarkEventsAsCommitted marks all uncommitted events as committed
func (a *BaseAggregate) MarkEventsAsCommitted() {
	a.uncommittedEvents = make([]DomainEvent, 0)
	a.updatedAt = time.Now().UTC()
}

// LoadFromHistory reconstructs the aggregate state from historical events
func (a *BaseAggregate) LoadFromHistory(events []DomainEvent) error {
	for _, event := range events {
		if err := a.ApplyEvent(event); err != nil {
			return fmt.Errorf("failed to apply event %s: %w", event.ID, err)
		}
	}
	return nil
}

// ApplyEvent applies a single event to the aggregate (must be implemented by concrete aggregates)
func (a *BaseAggregate) ApplyEvent(event DomainEvent) error {
	// Check if event has already been applied
	if a.appliedEventIDs[event.ID] {
		return nil // Event already applied, skip
	}

	// Update version and mark event as applied
	a.version = event.Version
	a.appliedEventIDs[event.ID] = true
	a.updatedAt = time.Now().UTC()

	// Log event application
	if a.logger != nil {
		a.logger.WithFields(logrus.Fields{
			"aggregate_id":   a.id,
			"aggregate_type": a.aggregateType,
			"event_id":       event.ID,
			"event_type":     event.Type,
			"version":        event.Version,
		}).Debug("Applied event to aggregate")
	}

	return nil
}

// GetSnapshot returns the current state for snapshotting
func (a *BaseAggregate) GetSnapshot() (interface{}, error) {
	return map[string]interface{}{
		"id":             a.id,
		"aggregate_type": a.aggregateType,
		"version":        a.version,
		"created_at":     a.createdAt,
		"updated_at":     a.updatedAt,
	}, nil
}

// LoadFromSnapshot reconstructs the aggregate from a snapshot
func (a *BaseAggregate) LoadFromSnapshot(snapshot interface{}, version int64) error {
	snapshotMap, ok := snapshot.(map[string]interface{})
	if !ok {
		return fmt.Errorf("invalid snapshot format")
	}

	// Load base fields
	if id, ok := snapshotMap["id"].(string); ok {
		a.id = id
	}
	if aggregateType, ok := snapshotMap["aggregate_type"].(string); ok {
		a.aggregateType = aggregateType
	}
	if createdAt, ok := snapshotMap["created_at"].(string); ok {
		if parsed, err := time.Parse(time.RFC3339, createdAt); err == nil {
			a.createdAt = parsed
		}
	}
	if updatedAt, ok := snapshotMap["updated_at"].(string); ok {
		if parsed, err := time.Parse(time.RFC3339, updatedAt); err == nil {
			a.updatedAt = parsed
		}
	}

	a.version = version
	return nil
}

// RaiseEvent adds a new event to the uncommitted events list
func (a *BaseAggregate) RaiseEvent(eventType EventType, data interface{}) error {
	// Create the domain event
	eventDataBytes, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("failed to marshal event data: %w", err)
	}

	event := DomainEvent{
		ID:            uuid.New().String(),
		Type:          string(eventType),
		AggregateID:   a.id,
		AggregateType: a.aggregateType,
		Version:       a.version + 1,
		Data:          eventDataBytes,
		Metadata: map[string]interface{}{
			"source":     "aggregate",
			"created_by": "event_sourcing",
		},
		Timestamp: time.Now().UTC(),
	}

	// Add to uncommitted events
	a.uncommittedEvents = append(a.uncommittedEvents, event)

	// Apply the event immediately to update state
	if err := a.ApplyEvent(event); err != nil {
		return fmt.Errorf("failed to apply raised event: %w", err)
	}

	return nil
}

// GetCreatedAt returns when the aggregate was created
func (a *BaseAggregate) GetCreatedAt() time.Time {
	return a.createdAt
}

// GetUpdatedAt returns when the aggregate was last updated
func (a *BaseAggregate) GetUpdatedAt() time.Time {
	return a.updatedAt
}

// DomainEvent represents an event in the domain (redefining to match event store expectations)
type DomainEvent struct {
	ID            string                 `json:"id"`
	Type          string                 `json:"type"`
	AggregateID   string                 `json:"aggregate_id"`
	AggregateType string                 `json:"aggregate_type"`
	Version       int64                  `json:"version"`
	Data          json.RawMessage        `json:"data"`
	Metadata      map[string]interface{} `json:"metadata,omitempty"`
	Timestamp     time.Time              `json:"timestamp"`
}

// GetData unmarshals the event data into the provided struct
func (e *DomainEvent) GetData(target interface{}) error {
	return json.Unmarshal(e.Data, target)
}

// EventSourcingAggregate extends BaseAggregate with event sourcing specific methods
type EventSourcingAggregate struct {
	*BaseAggregate
	eventHandlers map[string]func(event DomainEvent) error
}

// NewEventSourcingAggregate creates a new event sourcing aggregate
func NewEventSourcingAggregate(id string, aggregateType string, logger *logrus.Logger) *EventSourcingAggregate {
	return &EventSourcingAggregate{
		BaseAggregate: NewBaseAggregate(id, aggregateType, logger),
		eventHandlers: make(map[string]func(event DomainEvent) error),
	}
}

// RegisterEventHandler registers an event handler for a specific event type
func (a *EventSourcingAggregate) RegisterEventHandler(eventType string, handler func(event DomainEvent) error) {
	a.eventHandlers[eventType] = handler
}

// ApplyEvent applies an event using registered handlers
func (a *EventSourcingAggregate) ApplyEvent(event DomainEvent) error {
	// Apply base event logic first
	if err := a.BaseAggregate.ApplyEvent(event); err != nil {
		return err
	}

	// Apply specific event handler if registered
	if handler, exists := a.eventHandlers[event.Type]; exists {
		if err := handler(event); err != nil {
			return fmt.Errorf("failed to handle event %s: %w", event.Type, err)
		}
	} else if a.logger != nil {
		a.logger.WithFields(logrus.Fields{
			"event_type":     event.Type,
			"aggregate_type": a.aggregateType,
		}).Warning("No handler registered for event type")
	}

	return nil
}

// AggregateRepository defines the interface for aggregate persistence
type AggregateRepository interface {
	// Save persists an aggregate and its uncommitted events
	Save(ctx context.Context, aggregate AggregateRoot) error

	// Load retrieves an aggregate by ID, reconstructing it from events
	Load(ctx context.Context, aggregateType string, id string) (AggregateRoot, error)

	// LoadFromSnapshot loads an aggregate from snapshot and subsequent events
	LoadFromSnapshot(ctx context.Context, aggregateType string, id string) (AggregateRoot, error)

	// Exists checks if an aggregate exists
	Exists(ctx context.Context, aggregateType string, id string) (bool, error)

	// GetVersion returns the current version of an aggregate
	GetVersion(ctx context.Context, aggregateType string, id string) (int64, error)
}

// AggregateFactory defines the interface for creating aggregate instances
type AggregateFactory interface {
	// Create creates a new aggregate instance of the specified type
	Create(aggregateType string, id string) (AggregateRoot, error)

	// RegisterType registers an aggregate type with the factory
	RegisterType(aggregateType string, constructor func(id string) (AggregateRoot, error))

	// GetSupportedTypes returns all supported aggregate types
	GetSupportedTypes() []string
}

// DefaultAggregateFactory provides a default implementation of AggregateFactory
type DefaultAggregateFactory struct {
	constructors map[string]func(id string) (AggregateRoot, error)
}

// NewDefaultAggregateFactory creates a new default aggregate factory
func NewDefaultAggregateFactory() *DefaultAggregateFactory {
	return &DefaultAggregateFactory{
		constructors: make(map[string]func(id string) (AggregateRoot, error)),
	}
}

// RegisterType registers an aggregate type with the factory
func (f *DefaultAggregateFactory) RegisterType(aggregateType string, constructor func(id string) (AggregateRoot, error)) {
	f.constructors[aggregateType] = constructor
}

// Create creates a new aggregate instance of the specified type
func (f *DefaultAggregateFactory) Create(aggregateType string, id string) (AggregateRoot, error) {
	constructor, exists := f.constructors[aggregateType]
	if !exists {
		return nil, fmt.Errorf("unsupported aggregate type: %s", aggregateType)
	}

	return constructor(id)
}

// GetSupportedTypes returns all supported aggregate types
func (f *DefaultAggregateFactory) GetSupportedTypes() []string {
	types := make([]string, 0, len(f.constructors))
	for aggregateType := range f.constructors {
		types = append(types, aggregateType)
	}
	return types
}

// Projection defines the interface for read model projections
type Projection interface {
	// GetName returns the projection name
	GetName() string

	// Apply applies an event to update the projection
	Apply(ctx context.Context, event DomainEvent) error

	// Reset clears the projection state
	Reset(ctx context.Context) error

	// GetState returns the current projection state
	GetState(ctx context.Context) (interface{}, error)
}

// ProjectionManager manages multiple projections
type ProjectionManager interface {
	// RegisterProjection registers a projection
	RegisterProjection(projection Projection) error

	// ProjectEvent applies an event to all relevant projections
	ProjectEvent(ctx context.Context, event DomainEvent) error

	// ProjectEvents applies multiple events to projections
	ProjectEvents(ctx context.Context, events []DomainEvent) error

	// ReplayEvents replays events to rebuild projections
	ReplayEvents(ctx context.Context, fromTimestamp time.Time) error

	// GetProjection returns a specific projection by name
	GetProjection(name string) (Projection, error)

	// GetAllProjections returns all registered projections
	GetAllProjections() []Projection
}

// EventReplay handles event replay functionality
type EventReplay interface {
	// ReplayEvents replays events for a specific aggregate
	ReplayAggregate(ctx context.Context, aggregateType string, id string) (AggregateRoot, error)

	// ReplayFromSnapshot replays events from a snapshot
	ReplayFromSnapshot(ctx context.Context, aggregateType string, id string, fromVersion int64) (AggregateRoot, error)

	// ReplayAll replays all events from a specific timestamp
	ReplayAll(ctx context.Context, fromTimestamp time.Time) error

	// ReplayToProjections replays events to update projections
	ReplayToProjections(ctx context.Context, fromTimestamp time.Time) error
}
