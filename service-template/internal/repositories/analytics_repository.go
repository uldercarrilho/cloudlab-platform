package repositories

import (
	"context"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
)

// AnalyticsRepository provides analytics data operations using ClickHouse
type AnalyticsRepository struct {
	clickhouse *database.ClickHouseManager
	logger     *logrus.Logger
}

// NewAnalyticsRepository creates a new analytics repository
func NewAnalyticsRepository(clickhouse *database.ClickHouseManager, logger *logrus.Logger) *AnalyticsRepository {
	return &AnalyticsRepository{
		clickhouse: clickhouse,
		logger:     logger,
	}
}

// RecordEvent records an analytics event in ClickHouse
func (r *AnalyticsRepository) RecordEvent(ctx context.Context, event *domain.AnalyticsTrackingEvent) error {
	if !r.clickhouse.IsEnabled() {
		r.logger.Debug("ClickHouse is disabled, skipping event recording")
		return nil
	}

	// Insert single event
	columns := []string{
		"event_id", "event_type", "user_id", "session_id", "timestamp",
		"properties", "page_url", "user_agent", "ip_address",
	}

	data := [][]interface{}{
		{
			event.EventID,
			event.EventType,
			event.UserID,
			event.SessionID,
			event.Timestamp,
			event.PropertiesJSON,
			event.PageURL,
			event.UserAgent,
			event.IPAddress,
		},
	}

	err := r.clickhouse.Insert(ctx, "analytics_events", columns, data)
	if err != nil {
		return fmt.Errorf("insert analytics event: %w", err)
	}

	r.logger.WithFields(logrus.Fields{
		"event_id":   event.EventID,
		"event_type": event.EventType,
		"user_id":    event.UserID,
	}).Debug("Analytics event recorded")

	return nil
}

// RecordEvents records multiple analytics events in a batch
func (r *AnalyticsRepository) RecordEvents(ctx context.Context, events []*domain.AnalyticsTrackingEvent) error {
	if !r.clickhouse.IsEnabled() {
		r.logger.Debug("ClickHouse is disabled, skipping batch event recording")
		return nil
	}

	if len(events) == 0 {
		return nil
	}

	// Prepare batch data
	columns := []string{
		"event_id", "event_type", "user_id", "session_id", "timestamp",
		"properties", "page_url", "user_agent", "ip_address",
	}

	data := make([][]interface{}, len(events))
	for i, event := range events {
		data[i] = []interface{}{
			event.EventID,
			event.EventType,
			event.UserID,
			event.SessionID,
			event.Timestamp,
			event.PropertiesJSON,
			event.PageURL,
			event.UserAgent,
			event.IPAddress,
		}
	}

	// Use batch insert for better performance
	err := r.clickhouse.BatchInsert(ctx, "analytics_events", columns, data)
	if err != nil {
		return fmt.Errorf("batch insert analytics events: %w", err)
	}

	r.logger.WithField("count", len(events)).Debug("Analytics events batch recorded")

	return nil
}

// GetEventCountsByType returns event counts grouped by event type for a time range
func (r *AnalyticsRepository) GetEventCountsByType(ctx context.Context, startTime, endTime time.Time) (map[string]int64, error) {
	if !r.clickhouse.IsEnabled() {
		return map[string]int64{}, nil
	}

	query := `
		SELECT 
			event_type,
			count(*) as count
		FROM analytics_events 
		WHERE timestamp >= ? AND timestamp < ?
		GROUP BY event_type
		ORDER BY count DESC
	`

	result, err := r.clickhouse.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query event counts by type: %w", err)
	}

	counts := make(map[string]int64)
	for _, row := range result.Data {
		eventType, ok := row["event_type"].(string)
		if !ok {
			continue
		}

		var count int64
		switch v := row["count"].(type) {
		case float64:
			count = int64(v)
		case int64:
			count = v
		case int:
			count = int64(v)
		default:
			continue
		}

		counts[eventType] = count
	}

	return counts, nil
}

// GetUserEventCount returns the total event count for a specific user
func (r *AnalyticsRepository) GetUserEventCount(ctx context.Context, userID string, startTime, endTime time.Time) (int64, error) {
	if !r.clickhouse.IsEnabled() {
		return 0, nil
	}

	query := `
		SELECT count(*) as count
		FROM analytics_events 
		WHERE user_id = ? AND timestamp >= ? AND timestamp < ?
	`

	result, err := r.clickhouse.Query(ctx, query)
	if err != nil {
		return 0, fmt.Errorf("query user event count: %w", err)
	}

	if len(result.Data) == 0 {
		return 0, nil
	}

	row := result.Data[0]
	switch v := row["count"].(type) {
	case float64:
		return int64(v), nil
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	default:
		return 0, nil
	}
}

// GetTopPages returns the most visited pages for a time range
func (r *AnalyticsRepository) GetTopPages(ctx context.Context, startTime, endTime time.Time, limit int) ([]*domain.PageStats, error) {
	if !r.clickhouse.IsEnabled() {
		return []*domain.PageStats{}, nil
	}

	query := `
		SELECT 
			page_url,
			count(*) as page_views,
			uniq(user_id) as unique_users,
			uniq(session_id) as unique_sessions
		FROM analytics_events 
		WHERE timestamp >= ? AND timestamp < ?
		  AND event_type = 'page_view'
		  AND page_url != ''
		GROUP BY page_url
		ORDER BY page_views DESC
		LIMIT ?
	`

	result, err := r.clickhouse.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query top pages: %w", err)
	}

	pages := make([]*domain.PageStats, 0, len(result.Data))
	for _, row := range result.Data {
		pageURL, ok := row["page_url"].(string)
		if !ok {
			continue
		}

		pageViews := getInt64FromInterface(row["page_views"])
		uniqueUsers := getInt64FromInterface(row["unique_users"])
		uniqueSessions := getInt64FromInterface(row["unique_sessions"])

		pages = append(pages, &domain.PageStats{
			PageURL:        pageURL,
			PageViews:      pageViews,
			UniqueUsers:    uniqueUsers,
			UniqueSessions: uniqueSessions,
		})
	}

	return pages, nil
}

// GetHourlyEventCounts returns event counts grouped by hour for a time range
func (r *AnalyticsRepository) GetHourlyEventCounts(ctx context.Context, startTime, endTime time.Time) ([]*domain.HourlyStats, error) {
	if !r.clickhouse.IsEnabled() {
		return []*domain.HourlyStats{}, nil
	}

	query := `
		SELECT 
			toStartOfHour(timestamp) as hour,
			count(*) as event_count,
			uniq(user_id) as unique_users
		FROM analytics_events 
		WHERE timestamp >= ? AND timestamp < ?
		GROUP BY hour
		ORDER BY hour
	`

	result, err := r.clickhouse.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query hourly event counts: %w", err)
	}

	stats := make([]*domain.HourlyStats, 0, len(result.Data))
	for _, row := range result.Data {
		hourStr, ok := row["hour"].(string)
		if !ok {
			continue
		}

		// Parse ClickHouse datetime format
		hour, err := time.Parse("2006-01-02 15:04:05", hourStr)
		if err != nil {
			r.logger.WithError(err).Warn("Failed to parse hour from ClickHouse")
			continue
		}

		eventCount := getInt64FromInterface(row["event_count"])
		uniqueUsers := getInt64FromInterface(row["unique_users"])

		stats = append(stats, &domain.HourlyStats{
			Hour:        hour,
			EventCount:  eventCount,
			UniqueUsers: uniqueUsers,
		})
	}

	return stats, nil
}

// CreateAnalyticsTable creates the analytics_events table if it doesn't exist
func (r *AnalyticsRepository) CreateAnalyticsTable(ctx context.Context) error {
	if !r.clickhouse.IsEnabled() {
		r.logger.Debug("ClickHouse is disabled, skipping table creation")
		return nil
	}

	query := `
		CREATE TABLE IF NOT EXISTS analytics_events (
			event_id String,
			event_type LowCardinality(String),
			user_id String,
			session_id String,
			timestamp DateTime64(3),
			properties String,
			page_url String,
			user_agent String,
			ip_address String
		) ENGINE = MergeTree()
		PARTITION BY toYYYYMM(timestamp)
		ORDER BY (event_type, timestamp)
		TTL timestamp + INTERVAL 1 YEAR DELETE
		SETTINGS index_granularity = 8192
	`

	err := r.clickhouse.Execute(ctx, query)
	if err != nil {
		return fmt.Errorf("create analytics table: %w", err)
	}

	r.logger.Info("Analytics table created or verified")
	return nil
}

// getInt64FromInterface safely converts interface{} to int64
func getInt64FromInterface(v interface{}) int64 {
	switch val := v.(type) {
	case float64:
		return int64(val)
	case int64:
		return val
	case int:
		return int64(val)
	case int32:
		return int64(val)
	default:
		return 0
	}
}
