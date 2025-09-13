package repositories

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
)

// EventStoreImpl implements the EventStore interface using PostgreSQL
type EventStoreImpl struct {
	*BaseRepository
	cache  cache.Cache
	logger *logrus.Logger
}

// NewEventStore creates a new event store implementation
func NewEventStore(dbManager *database.Manager, cache cache.Cache, logger *logrus.Logger) EventStore {
	if dbManager == nil || dbManager.PostgreSQL == nil {
		logger.Fatal("PostgreSQL connection is required for event store")
		return nil
	}

	eventStore := &EventStoreImpl{
		BaseRepository: NewBaseRepositoryWithName(dbManager.PostgreSQL.Pool(), "event_store"),
		cache:          cache,
		logger:         logger,
	}

	// Initialize event store tables if needed
	if err := eventStore.initializeTables(context.Background()); err != nil {
		logger.WithError(err).Error("Failed to initialize event store tables")
	}

	return eventStore
}

// Store stores a domain event in the event store
func (es *EventStoreImpl) Store(ctx context.Context, event DomainEvent) error {
	if es.DB() == nil {
		return fmt.Errorf("no database connection available")
	}

	// Serialize event data to JSON
	eventDataJSON, err := json.Marshal(event.Data)
	if err != nil {
		return fmt.Errorf("serialize event data: %w", err)
	}

	metadataJSON, err := json.Marshal(event.Metadata)
	if err != nil {
		return fmt.Errorf("serialize event metadata: %w", err)
	}

	// Insert event into database
	query := `
		INSERT INTO events (
			id, event_type, aggregate_id, aggregate_type, version, 
			event_data, metadata, timestamp
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`

	_, err = es.DB().Exec(ctx, query,
		event.ID,
		event.Type,
		event.AggregateID,
		event.AggregateType,
		event.Version,
		eventDataJSON,
		metadataJSON,
		event.Timestamp,
	)

	if err != nil {
		es.metrics.FailedOps++
		return fmt.Errorf("store event: %w", err)
	}

	es.metrics.SuccessfulOps++
	es.logger.WithFields(logrus.Fields{
		"event_id":       event.ID,
		"aggregate_id":   event.AggregateID,
		"aggregate_type": event.AggregateType,
		"event_type":     event.Type,
		"version":        event.Version,
	}).Debug("Event stored successfully")

	// Invalidate cache for aggregate
	if es.cache != nil {
		cachePattern := fmt.Sprintf("events:%s:*", event.AggregateID)
		if err := es.cache.DeletePattern(ctx, cachePattern); err != nil {
			es.logger.WithError(err).Warning("Failed to invalidate event cache")
		}
	}

	return nil
}

// Get retrieves events for a specific aggregate starting from a version
func (es *EventStoreImpl) Get(ctx context.Context, aggregateID string, fromVersion int64) ([]DomainEvent, error) {
	if es.DB() == nil {
		return nil, fmt.Errorf("no database connection available")
	}

	// Check cache first
	cacheKey := fmt.Sprintf("events:%s:from:%d", aggregateID, fromVersion)
	if es.cache != nil {
		var cachedEvents []DomainEvent
		if err := es.cache.Get(ctx, cacheKey, &cachedEvents); err == nil {
			es.logger.WithField("aggregate_id", aggregateID).Debug("Retrieved events from cache")
			return cachedEvents, nil
		}
	}

	query := `
		SELECT id, event_type, aggregate_id, aggregate_type, version, 
			   event_data, metadata, timestamp
		FROM events 
		WHERE aggregate_id = $1 AND version >= $2 
		ORDER BY version ASC
	`

	rows, err := es.DB().Query(ctx, query, aggregateID, fromVersion)
	if err != nil {
		es.metrics.FailedOps++
		return nil, fmt.Errorf("query events: %w", err)
	}
	defer rows.Close()

	var events []DomainEvent
	for rows.Next() {
		var event DomainEvent
		var eventDataJSON, metadataJSON []byte

		err := rows.Scan(
			&event.ID,
			&event.Type,
			&event.AggregateID,
			&event.AggregateType,
			&event.Version,
			&eventDataJSON,
			&metadataJSON,
			&event.Timestamp,
		)
		if err != nil {
			es.metrics.FailedOps++
			return nil, fmt.Errorf("scan event row: %w", err)
		}

		// Deserialize JSON data
		if err := json.Unmarshal(eventDataJSON, &event.Data); err != nil {
			es.logger.WithError(err).WithField("event_id", event.ID).Warning("Failed to unmarshal event data")
			event.Data = json.RawMessage(eventDataJSON)
		}

		if err := json.Unmarshal(metadataJSON, &event.Metadata); err != nil {
			es.logger.WithError(err).WithField("event_id", event.ID).Warning("Failed to unmarshal event metadata")
			event.Metadata = make(map[string]interface{})
		}

		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		es.metrics.FailedOps++
		return nil, fmt.Errorf("iterate event rows: %w", err)
	}

	es.metrics.SuccessfulOps++

	// Cache the results
	if es.cache != nil && len(events) > 0 {
		if err := es.cache.Set(ctx, cacheKey, events, 300); err != nil { // 5 minutes TTL
			es.logger.WithError(err).Warning("Failed to cache events")
		}
	}

	es.logger.WithFields(logrus.Fields{
		"aggregate_id": aggregateID,
		"from_version": fromVersion,
		"event_count":  len(events),
	}).Debug("Retrieved events from database")

	return events, nil
}

// GetAll retrieves all events since a specific timestamp
func (es *EventStoreImpl) GetAll(ctx context.Context, fromTimestamp time.Time) ([]DomainEvent, error) {
	if es.DB() == nil {
		return nil, fmt.Errorf("no database connection available")
	}

	query := `
		SELECT id, event_type, aggregate_id, aggregate_type, version, 
			   event_data, metadata, timestamp
		FROM events 
		WHERE timestamp >= $1 
		ORDER BY timestamp ASC
	`

	rows, err := es.DB().Query(ctx, query, fromTimestamp)
	if err != nil {
		es.metrics.FailedOps++
		return nil, fmt.Errorf("query all events: %w", err)
	}
	defer rows.Close()

	var events []DomainEvent
	for rows.Next() {
		var event DomainEvent
		var eventDataJSON, metadataJSON []byte

		err := rows.Scan(
			&event.ID,
			&event.Type,
			&event.AggregateID,
			&event.AggregateType,
			&event.Version,
			&eventDataJSON,
			&metadataJSON,
			&event.Timestamp,
		)
		if err != nil {
			es.metrics.FailedOps++
			return nil, fmt.Errorf("scan event row: %w", err)
		}

		// Deserialize JSON data
		if err := json.Unmarshal(eventDataJSON, &event.Data); err != nil {
			es.logger.WithError(err).WithField("event_id", event.ID).Warning("Failed to unmarshal event data")
			event.Data = json.RawMessage(eventDataJSON)
		}

		if err := json.Unmarshal(metadataJSON, &event.Metadata); err != nil {
			es.logger.WithError(err).WithField("event_id", event.ID).Warning("Failed to unmarshal event metadata")
			event.Metadata = make(map[string]interface{})
		}

		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		es.metrics.FailedOps++
		return nil, fmt.Errorf("iterate all event rows: %w", err)
	}

	es.metrics.SuccessfulOps++

	es.logger.WithFields(logrus.Fields{
		"from_timestamp": fromTimestamp,
		"event_count":    len(events),
	}).Debug("Retrieved all events from database")

	return events, nil
}

// GetEventsByType retrieves events by type since a specific timestamp
func (es *EventStoreImpl) GetEventsByType(ctx context.Context, eventType string, fromTimestamp time.Time) ([]DomainEvent, error) {
	if es.DB() == nil {
		return nil, fmt.Errorf("no database connection available")
	}

	query := `
		SELECT id, event_type, aggregate_id, aggregate_type, version, 
			   event_data, metadata, timestamp
		FROM events 
		WHERE event_type = $1 AND timestamp >= $2 
		ORDER BY timestamp ASC
	`

	rows, err := es.DB().Query(ctx, query, eventType, fromTimestamp)
	if err != nil {
		es.metrics.FailedOps++
		return nil, fmt.Errorf("query events by type: %w", err)
	}
	defer rows.Close()

	var events []DomainEvent
	for rows.Next() {
		var event DomainEvent
		var eventDataJSON, metadataJSON []byte

		err := rows.Scan(
			&event.ID,
			&event.Type,
			&event.AggregateID,
			&event.AggregateType,
			&event.Version,
			&eventDataJSON,
			&metadataJSON,
			&event.Timestamp,
		)
		if err != nil {
			es.metrics.FailedOps++
			return nil, fmt.Errorf("scan event row: %w", err)
		}

		// Deserialize JSON data
		if err := json.Unmarshal(eventDataJSON, &event.Data); err != nil {
			es.logger.WithError(err).WithField("event_id", event.ID).Warning("Failed to unmarshal event data")
			event.Data = json.RawMessage(eventDataJSON)
		}

		if err := json.Unmarshal(metadataJSON, &event.Metadata); err != nil {
			es.logger.WithError(err).WithField("event_id", event.ID).Warning("Failed to unmarshal event metadata")
			event.Metadata = make(map[string]interface{})
		}

		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		es.metrics.FailedOps++
		return nil, fmt.Errorf("iterate event rows by type: %w", err)
	}

	es.metrics.SuccessfulOps++

	es.logger.WithFields(logrus.Fields{
		"event_type":     eventType,
		"from_timestamp": fromTimestamp,
		"event_count":    len(events),
	}).Debug("Retrieved events by type from database")

	return events, nil
}

// StoreEvents stores multiple events atomically within a transaction
func (es *EventStoreImpl) StoreEvents(ctx context.Context, events []DomainEvent) error {
	if es.DB() == nil {
		return fmt.Errorf("no database connection available")
	}

	if len(events) == 0 {
		return nil
	}

	return es.WithTransaction(ctx, func(tx pgx.Tx) error {
		query := `
			INSERT INTO events (
				id, event_type, aggregate_id, aggregate_type, version, 
				event_data, metadata, timestamp
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		`

		for _, event := range events {
			// Serialize event data to JSON
			eventDataJSON, err := json.Marshal(event.Data)
			if err != nil {
				return fmt.Errorf("serialize event data for event %s: %w", event.ID, err)
			}

			metadataJSON, err := json.Marshal(event.Metadata)
			if err != nil {
				return fmt.Errorf("serialize event metadata for event %s: %w", event.ID, err)
			}

			_, err = tx.Exec(ctx, query,
				event.ID,
				event.Type,
				event.AggregateID,
				event.AggregateType,
				event.Version,
				eventDataJSON,
				metadataJSON,
				event.Timestamp,
			)

			if err != nil {
				return fmt.Errorf("store event %s: %w", event.ID, err)
			}
		}

		es.logger.WithField("event_count", len(events)).Info("Stored events atomically")
		return nil
	})
}

// GetAggregateVersion gets the current version of an aggregate
func (es *EventStoreImpl) GetAggregateVersion(ctx context.Context, aggregateID string) (int64, error) {
	if es.DB() == nil {
		return 0, fmt.Errorf("no database connection available")
	}

	var version int64
	query := "SELECT COALESCE(MAX(version), 0) FROM events WHERE aggregate_id = $1"

	err := es.DB().QueryRow(ctx, query, aggregateID).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("get aggregate version: %w", err)
	}

	return version, nil
}

// CreateSnapshot creates a snapshot of an aggregate at a specific version
func (es *EventStoreImpl) CreateSnapshot(ctx context.Context, aggregateID string, version int64, data interface{}) error {
	if es.DB() == nil {
		return fmt.Errorf("no database connection available")
	}

	snapshotDataJSON, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("serialize snapshot data: %w", err)
	}

	query := `
		INSERT INTO event_snapshots (aggregate_id, version, snapshot_data, created_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (aggregate_id) 
		DO UPDATE SET 
			version = EXCLUDED.version,
			snapshot_data = EXCLUDED.snapshot_data,
			created_at = EXCLUDED.created_at
	`

	_, err = es.DB().Exec(ctx, query, aggregateID, version, snapshotDataJSON, time.Now())
	if err != nil {
		return fmt.Errorf("create snapshot: %w", err)
	}

	es.logger.WithFields(logrus.Fields{
		"aggregate_id": aggregateID,
		"version":      version,
	}).Info("Created aggregate snapshot")

	return nil
}

// GetLatestSnapshot retrieves the latest snapshot for an aggregate
func (es *EventStoreImpl) GetLatestSnapshot(ctx context.Context, aggregateID string) (interface{}, int64, error) {
	if es.DB() == nil {
		return nil, 0, fmt.Errorf("no database connection available")
	}

	var version int64
	var snapshotDataJSON []byte
	var createdAt time.Time

	query := "SELECT version, snapshot_data, created_at FROM event_snapshots WHERE aggregate_id = $1"

	err := es.DB().QueryRow(ctx, query, aggregateID).Scan(&version, &snapshotDataJSON, &createdAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, 0, nil // No snapshot found
		}
		return nil, 0, fmt.Errorf("get latest snapshot: %w", err)
	}

	var snapshotData interface{}
	if err := json.Unmarshal(snapshotDataJSON, &snapshotData); err != nil {
		return nil, 0, fmt.Errorf("unmarshal snapshot data: %w", err)
	}

	es.logger.WithFields(logrus.Fields{
		"aggregate_id": aggregateID,
		"version":      version,
		"created_at":   createdAt,
	}).Debug("Retrieved aggregate snapshot")

	return snapshotData, version, nil
}

// initializeTables creates the necessary tables for event store
func (es *EventStoreImpl) initializeTables(ctx context.Context) error {
	// Create events table
	eventsTable := `
		CREATE TABLE IF NOT EXISTS events (
			id UUID PRIMARY KEY,
			event_type VARCHAR(255) NOT NULL,
			aggregate_id VARCHAR(255) NOT NULL,
			aggregate_type VARCHAR(255) NOT NULL,
			version BIGINT NOT NULL,
			event_data JSONB NOT NULL,
			metadata JSONB DEFAULT '{}',
			timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
			UNIQUE(aggregate_id, version)
		);

		CREATE INDEX IF NOT EXISTS idx_events_aggregate_id ON events(aggregate_id);
		CREATE INDEX IF NOT EXISTS idx_events_aggregate_type ON events(aggregate_type);
		CREATE INDEX IF NOT EXISTS idx_events_event_type ON events(event_type);
		CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp);
		CREATE INDEX IF NOT EXISTS idx_events_aggregate_version ON events(aggregate_id, version);
	`

	// Create snapshots table
	snapshotsTable := `
		CREATE TABLE IF NOT EXISTS event_snapshots (
			aggregate_id VARCHAR(255) PRIMARY KEY,
			version BIGINT NOT NULL,
			snapshot_data JSONB NOT NULL,
			created_at TIMESTAMP WITH TIME ZONE NOT NULL
		);

		CREATE INDEX IF NOT EXISTS idx_snapshots_version ON event_snapshots(version);
		CREATE INDEX IF NOT EXISTS idx_snapshots_created_at ON event_snapshots(created_at);
	`

	if _, err := es.DB().Exec(ctx, eventsTable); err != nil {
		return fmt.Errorf("create events table: %w", err)
	}

	if _, err := es.DB().Exec(ctx, snapshotsTable); err != nil {
		return fmt.Errorf("create snapshots table: %w", err)
	}

	es.logger.Info("Event store tables initialized successfully")
	return nil
}

// GetStatistics returns statistics about the event store
func (es *EventStoreImpl) GetStatistics(ctx context.Context) (*EventStoreStatistics, error) {
	if es.DB() == nil {
		return nil, fmt.Errorf("no database connection available")
	}

	stats := &EventStoreStatistics{}

	// Get total events count
	err := es.DB().QueryRow(ctx, "SELECT COUNT(*) FROM events").Scan(&stats.TotalEvents)
	if err != nil {
		return nil, fmt.Errorf("get total events count: %w", err)
	}

	// Get unique aggregates count
	err = es.DB().QueryRow(ctx, "SELECT COUNT(DISTINCT aggregate_id) FROM events").Scan(&stats.UniqueAggregates)
	if err != nil {
		return nil, fmt.Errorf("get unique aggregates count: %w", err)
	}

	// Get event types count
	err = es.DB().QueryRow(ctx, "SELECT COUNT(DISTINCT event_type) FROM events").Scan(&stats.EventTypes)
	if err != nil {
		return nil, fmt.Errorf("get event types count: %w", err)
	}

	// Get snapshots count
	err = es.DB().QueryRow(ctx, "SELECT COUNT(*) FROM event_snapshots").Scan(&stats.TotalSnapshots)
	if err != nil {
		return nil, fmt.Errorf("get snapshots count: %w", err)
	}

	// Get oldest event timestamp
	err = es.DB().QueryRow(ctx, "SELECT MIN(timestamp) FROM events").Scan(&stats.OldestEvent)
	if err != nil {
		es.logger.WithError(err).Debug("No events found for oldest timestamp")
	}

	// Get newest event timestamp
	err = es.DB().QueryRow(ctx, "SELECT MAX(timestamp) FROM events").Scan(&stats.NewestEvent)
	if err != nil {
		es.logger.WithError(err).Debug("No events found for newest timestamp")
	}

	return stats, nil
}

// EventStoreStatistics contains statistics about the event store
type EventStoreStatistics struct {
	TotalEvents      int64      `json:"total_events"`
	UniqueAggregates int64      `json:"unique_aggregates"`
	EventTypes       int64      `json:"event_types"`
	TotalSnapshots   int64      `json:"total_snapshots"`
	OldestEvent      *time.Time `json:"oldest_event,omitempty"`
	NewestEvent      *time.Time `json:"newest_event,omitempty"`
}
