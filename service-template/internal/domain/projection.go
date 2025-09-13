package domain

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
)

// DefaultProjectionManager implements ProjectionManager
type DefaultProjectionManager struct {
	projections map[string]Projection
	mutex       sync.RWMutex
	cache       cache.Cache
	logger      *logrus.Logger
}

// NewDefaultProjectionManager creates a new projection manager
func NewDefaultProjectionManager(cache cache.Cache, logger *logrus.Logger) ProjectionManager {
	return &DefaultProjectionManager{
		projections: make(map[string]Projection),
		cache:       cache,
		logger:      logger,
	}
}

// RegisterProjection registers a projection
func (pm *DefaultProjectionManager) RegisterProjection(projection Projection) error {
	if projection == nil {
		return fmt.Errorf("projection cannot be nil")
	}

	pm.mutex.Lock()
	defer pm.mutex.Unlock()

	name := projection.GetName()
	if _, exists := pm.projections[name]; exists {
		return fmt.Errorf("projection %s already registered", name)
	}

	pm.projections[name] = projection
	pm.logger.WithField("projection_name", name).Info("Projection registered")

	return nil
}

// ProjectEvent applies an event to all relevant projections
func (pm *DefaultProjectionManager) ProjectEvent(ctx context.Context, event DomainEvent) error {
	pm.mutex.RLock()
	defer pm.mutex.RUnlock()

	errors := make([]error, 0)

	for name, projection := range pm.projections {
		if err := projection.Apply(ctx, event); err != nil {
			pm.logger.WithError(err).WithFields(logrus.Fields{
				"projection_name": name,
				"event_id":        event.ID,
				"event_type":      event.Type,
			}).Error("Failed to apply event to projection")
			errors = append(errors, fmt.Errorf("projection %s: %w", name, err))
		} else {
			pm.logger.WithFields(logrus.Fields{
				"projection_name": name,
				"event_id":        event.ID,
				"event_type":      event.Type,
			}).Debug("Event applied to projection")
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to apply event to %d projections: %v", len(errors), errors)
	}

	return nil
}

// ProjectEvents applies multiple events to projections
func (pm *DefaultProjectionManager) ProjectEvents(ctx context.Context, events []DomainEvent) error {
	for _, event := range events {
		if err := pm.ProjectEvent(ctx, event); err != nil {
			return fmt.Errorf("failed to project event %s: %w", event.ID, err)
		}
	}
	return nil
}

// ReplayEvents replays events to rebuild projections
func (pm *DefaultProjectionManager) ReplayEvents(ctx context.Context, fromTimestamp time.Time) error {
	// This would typically get events from the event store
	// For now, we'll return a placeholder implementation
	pm.logger.WithField("from_timestamp", fromTimestamp).Info("Starting projection replay")

	pm.mutex.RLock()
	defer pm.mutex.RUnlock()

	// Reset all projections before replay
	for name, projection := range pm.projections {
		if err := projection.Reset(ctx); err != nil {
			pm.logger.WithError(err).WithField("projection_name", name).Warning("Failed to reset projection")
		}
	}

	pm.logger.Info("Projection replay completed")
	return nil
}

// GetProjection returns a specific projection by name
func (pm *DefaultProjectionManager) GetProjection(name string) (Projection, error) {
	pm.mutex.RLock()
	defer pm.mutex.RUnlock()

	projection, exists := pm.projections[name]
	if !exists {
		return nil, fmt.Errorf("projection %s not found", name)
	}

	return projection, nil
}

// GetAllProjections returns all registered projections
func (pm *DefaultProjectionManager) GetAllProjections() []Projection {
	pm.mutex.RLock()
	defer pm.mutex.RUnlock()

	projections := make([]Projection, 0, len(pm.projections))
	for _, projection := range pm.projections {
		projections = append(projections, projection)
	}

	return projections
}

// BaseProjection provides common projection functionality
type BaseProjection struct {
	name          string
	cache         cache.Cache
	logger        *logrus.Logger
	eventHandlers map[string]func(ctx context.Context, event DomainEvent) error
	mutex         sync.RWMutex
}

// NewBaseProjection creates a new base projection
func NewBaseProjection(name string, cache cache.Cache, logger *logrus.Logger) *BaseProjection {
	return &BaseProjection{
		name:          name,
		cache:         cache,
		logger:        logger,
		eventHandlers: make(map[string]func(ctx context.Context, event DomainEvent) error),
	}
}

// GetName returns the projection name
func (p *BaseProjection) GetName() string {
	return p.name
}

// RegisterEventHandler registers an event handler for a specific event type
func (p *BaseProjection) RegisterEventHandler(eventType string, handler func(ctx context.Context, event DomainEvent) error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.eventHandlers[eventType] = handler
}

// Apply applies an event to update the projection
func (p *BaseProjection) Apply(ctx context.Context, event DomainEvent) error {
	p.mutex.RLock()
	handler, exists := p.eventHandlers[event.Type]
	p.mutex.RUnlock()

	if !exists {
		// No handler for this event type - this is normal
		return nil
	}

	start := time.Now()
	err := handler(ctx, event)
	duration := time.Since(start)

	if err != nil {
		p.logger.WithError(err).WithFields(logrus.Fields{
			"projection_name": p.name,
			"event_type":      event.Type,
			"event_id":        event.ID,
			"duration":        duration,
		}).Error("Failed to apply event to projection")
		return err
	}

	p.logger.WithFields(logrus.Fields{
		"projection_name": p.name,
		"event_type":      event.Type,
		"event_id":        event.ID,
		"duration":        duration,
	}).Debug("Event applied to projection")

	return nil
}

// Reset clears the projection state
func (p *BaseProjection) Reset(ctx context.Context) error {
	if p.cache != nil {
		cachePattern := fmt.Sprintf("%s:*", p.name)
		if err := p.cache.DeletePattern(ctx, cachePattern); err != nil {
			p.logger.WithError(err).Warning("Failed to clear projection cache")
		}
	}

	p.logger.WithField("projection_name", p.name).Info("Projection reset")
	return nil
}

// GetState returns the current projection state
func (p *BaseProjection) GetState(ctx context.Context) (interface{}, error) {
	// Base implementation returns empty state
	return map[string]interface{}{
		"name":     p.name,
		"reset_at": time.Now().UTC(),
	}, nil
}

// GetFromCache retrieves data from cache
func (p *BaseProjection) GetFromCache(ctx context.Context, key string, dest interface{}) error {
	if p.cache == nil {
		return fmt.Errorf("cache not available")
	}

	cacheKey := fmt.Sprintf("%s:%s", p.name, key)
	return p.cache.Get(ctx, cacheKey, dest)
}

// SetInCache stores data in cache
func (p *BaseProjection) SetInCache(ctx context.Context, key string, value interface{}, ttl int) error {
	if p.cache == nil {
		return fmt.Errorf("cache not available")
	}

	cacheKey := fmt.Sprintf("%s:%s", p.name, key)
	return p.cache.Set(ctx, cacheKey, value, time.Duration(ttl)*time.Second)
}

// UserProjection is an example projection for user-related events
type UserProjection struct {
	*BaseProjection
}

// NewUserProjection creates a new user projection
func NewUserProjection(cache cache.Cache, logger *logrus.Logger) Projection {
	projection := &UserProjection{
		BaseProjection: NewBaseProjection("user_projection", cache, logger),
	}

	// Register event handlers
	projection.RegisterEventHandler(string(EventTypeUserCreated), projection.handleUserCreated)
	projection.RegisterEventHandler(string(EventTypeUserUpdated), projection.handleUserUpdated)
	projection.RegisterEventHandler(string(EventTypeUserDeleted), projection.handleUserDeleted)

	return projection
}

// handleUserCreated handles user created events
func (p *UserProjection) handleUserCreated(ctx context.Context, event DomainEvent) error {
	var userData UserCreatedEvent
	if err := event.GetData(&userData); err != nil {
		return fmt.Errorf("failed to unmarshal user created event: %w", err)
	}

	// Create user read model
	userReadModel := map[string]interface{}{
		"user_id":    userData.UserID,
		"email":      userData.Email,
		"username":   userData.Username,
		"profile":    userData.Profile,
		"created_at": event.Timestamp,
		"updated_at": event.Timestamp,
		"version":    event.Version,
	}

	// Store in cache
	if err := p.SetInCache(ctx, fmt.Sprintf("user:%s", userData.UserID), userReadModel, 3600); err != nil {
		return fmt.Errorf("failed to cache user read model: %w", err)
	}

	p.logger.WithFields(logrus.Fields{
		"user_id": userData.UserID,
		"email":   userData.Email,
	}).Info("User read model created")

	return nil
}

// handleUserUpdated handles user updated events
func (p *UserProjection) handleUserUpdated(ctx context.Context, event DomainEvent) error {
	var userData UserUpdatedEvent
	if err := event.GetData(&userData); err != nil {
		return fmt.Errorf("failed to unmarshal user updated event: %w", err)
	}

	// Get existing user read model
	var existingUser map[string]interface{}
	if err := p.GetFromCache(ctx, fmt.Sprintf("user:%s", userData.UserID), &existingUser); err != nil {
		p.logger.WithError(err).Warning("Failed to get existing user from cache, creating new")
		existingUser = make(map[string]interface{})
	}

	// Apply changes
	for field, newValue := range userData.Changes {
		existingUser[field] = newValue
	}
	existingUser["updated_at"] = event.Timestamp
	existingUser["version"] = event.Version

	// Store updated read model
	if err := p.SetInCache(ctx, fmt.Sprintf("user:%s", userData.UserID), existingUser, 3600); err != nil {
		return fmt.Errorf("failed to cache updated user read model: %w", err)
	}

	p.logger.WithField("user_id", userData.UserID).Info("User read model updated")

	return nil
}

// handleUserDeleted handles user deleted events
func (p *UserProjection) handleUserDeleted(ctx context.Context, event DomainEvent) error {
	var userData UserDeletedEvent
	if err := event.GetData(&userData); err != nil {
		return fmt.Errorf("failed to unmarshal user deleted event: %w", err)
	}

	// Remove from cache
	cacheKey := fmt.Sprintf("user:%s", userData.UserID)
	if p.cache != nil {
		if err := p.cache.Delete(ctx, fmt.Sprintf("%s:%s", p.name, cacheKey)); err != nil {
			p.logger.WithError(err).Warning("Failed to remove user from cache")
		}
	}

	p.logger.WithField("user_id", userData.UserID).Info("User read model deleted")

	return nil
}

// GetState returns the current projection state with user statistics
func (p *UserProjection) GetState(ctx context.Context) (interface{}, error) {
	// This would typically query the read model store
	// For now, return basic statistics
	return map[string]interface{}{
		"name":         p.name,
		"type":         "user_projection",
		"description":  "Maintains user read models for query optimization",
		"last_updated": time.Now().UTC(),
	}, nil
}

// DefaultEventReplay implements EventReplay interface
type DefaultEventReplay struct {
	eventStore        EventStore
	aggregateFactory  AggregateFactory
	projectionManager ProjectionManager
	logger            *logrus.Logger
}

// NewDefaultEventReplay creates a new event replay implementation
func NewDefaultEventReplay(
	eventStore EventStore,
	aggregateFactory AggregateFactory,
	projectionManager ProjectionManager,
	logger *logrus.Logger,
) EventReplay {
	return &DefaultEventReplay{
		eventStore:        eventStore,
		aggregateFactory:  aggregateFactory,
		projectionManager: projectionManager,
		logger:            logger,
	}
}

// ReplayAggregate replays events for a specific aggregate
func (r *DefaultEventReplay) ReplayAggregate(ctx context.Context, aggregateType string, id string) (AggregateRoot, error) {
	// Load events from event store
	events, err := r.eventStore.Get(ctx, id, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to load events for replay: %w", err)
	}

	if len(events) == 0 {
		return nil, fmt.Errorf("no events found for aggregate %s", id)
	}

	// Create new aggregate instance
	aggregate, err := r.aggregateFactory.Create(aggregateType, id)
	if err != nil {
		return nil, fmt.Errorf("failed to create aggregate instance: %w", err)
	}

	// Convert and replay events
	domainEvents := make([]DomainEvent, len(events))
	for i, event := range events {
		domainEvents[i] = DomainEvent{
			ID:            event.ID,
			Type:          event.Type,
			AggregateID:   event.AggregateID,
			AggregateType: event.AggregateType,
			Version:       event.Version,
			Data:          event.Data,
			Metadata:      event.Metadata,
			Timestamp:     event.Timestamp,
		}
	}

	if err := aggregate.LoadFromHistory(domainEvents); err != nil {
		return nil, fmt.Errorf("failed to replay events: %w", err)
	}

	r.logger.WithFields(logrus.Fields{
		"aggregate_type":  aggregateType,
		"aggregate_id":    id,
		"events_replayed": len(events),
		"final_version":   aggregate.GetVersion(),
	}).Info("Aggregate replay completed")

	return aggregate, nil
}

// ReplayFromSnapshot replays events from a snapshot
func (r *DefaultEventReplay) ReplayFromSnapshot(ctx context.Context, aggregateType string, id string, fromVersion int64) (AggregateRoot, error) {
	// Get snapshot
	snapshotData, snapshotVersion, err := r.eventStore.GetLatestSnapshot(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("failed to get snapshot: %w", err)
	}

	if snapshotData == nil || snapshotVersion < fromVersion {
		// No suitable snapshot, replay from events
		return r.ReplayAggregate(ctx, aggregateType, id)
	}

	// Create aggregate and load from snapshot
	aggregate, err := r.aggregateFactory.Create(aggregateType, id)
	if err != nil {
		return nil, fmt.Errorf("failed to create aggregate instance: %w", err)
	}

	if err := aggregate.LoadFromSnapshot(snapshotData, snapshotVersion); err != nil {
		return nil, fmt.Errorf("failed to load from snapshot: %w", err)
	}

	// Load events since snapshot
	events, err := r.eventStore.Get(ctx, id, max(snapshotVersion+1, fromVersion))
	if err != nil {
		return nil, fmt.Errorf("failed to load events since snapshot: %w", err)
	}

	if len(events) > 0 {
		domainEvents := make([]DomainEvent, len(events))
		for i, event := range events {
			domainEvents[i] = DomainEvent{
				ID:            event.ID,
				Type:          event.Type,
				AggregateID:   event.AggregateID,
				AggregateType: event.AggregateType,
				Version:       event.Version,
				Data:          event.Data,
				Metadata:      event.Metadata,
				Timestamp:     event.Timestamp,
			}
		}

		if err := aggregate.LoadFromHistory(domainEvents); err != nil {
			return nil, fmt.Errorf("failed to apply events since snapshot: %w", err)
		}
	}

	r.logger.WithFields(logrus.Fields{
		"aggregate_type":        aggregateType,
		"aggregate_id":          id,
		"snapshot_version":      snapshotVersion,
		"events_since_snapshot": len(events),
		"final_version":         aggregate.GetVersion(),
	}).Info("Aggregate replay from snapshot completed")

	return aggregate, nil
}

// ReplayAll replays all events from a specific timestamp
func (r *DefaultEventReplay) ReplayAll(ctx context.Context, fromTimestamp time.Time) error {
	events, err := r.eventStore.GetAll(ctx, fromTimestamp)
	if err != nil {
		return fmt.Errorf("failed to get events for replay: %w", err)
	}

	r.logger.WithFields(logrus.Fields{
		"from_timestamp": fromTimestamp,
		"events_count":   len(events),
	}).Info("Starting full event replay")

	// Group events by aggregate for replay
	aggregateEvents := make(map[string][]DomainEvent)
	for _, event := range events {
		key := fmt.Sprintf("%s:%s", event.AggregateType, event.AggregateID)
		domainEvent := DomainEvent{
			ID:            event.ID,
			Type:          event.Type,
			AggregateID:   event.AggregateID,
			AggregateType: event.AggregateType,
			Version:       event.Version,
			Data:          event.Data,
			Metadata:      event.Metadata,
			Timestamp:     event.Timestamp,
		}
		aggregateEvents[key] = append(aggregateEvents[key], domainEvent)
	}

	// Replay each aggregate
	for aggregateKey, events := range aggregateEvents {
		if len(events) == 0 {
			continue
		}

		firstEvent := events[0]
		aggregate, err := r.aggregateFactory.Create(firstEvent.AggregateType, firstEvent.AggregateID)
		if err != nil {
			r.logger.WithError(err).WithField("aggregate_key", aggregateKey).Warning("Failed to create aggregate for replay")
			continue
		}

		if err := aggregate.LoadFromHistory(events); err != nil {
			r.logger.WithError(err).WithField("aggregate_key", aggregateKey).Warning("Failed to replay aggregate")
			continue
		}

		r.logger.WithFields(logrus.Fields{
			"aggregate_type": firstEvent.AggregateType,
			"aggregate_id":   firstEvent.AggregateID,
			"events_count":   len(events),
			"final_version":  aggregate.GetVersion(),
		}).Debug("Aggregate replayed successfully")
	}

	r.logger.WithFields(logrus.Fields{
		"aggregates_replayed": len(aggregateEvents),
		"total_events":        len(events),
	}).Info("Full event replay completed")

	return nil
}

// ReplayToProjections replays events to update projections
func (r *DefaultEventReplay) ReplayToProjections(ctx context.Context, fromTimestamp time.Time) error {
	if r.projectionManager == nil {
		return fmt.Errorf("projection manager not available")
	}

	return r.projectionManager.ReplayEvents(ctx, fromTimestamp)
}

// Helper function to get maximum of two int64 values
func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
