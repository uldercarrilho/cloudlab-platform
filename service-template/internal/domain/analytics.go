package domain

import (
	"encoding/json"
	"fmt"
	"time"
)

// AnalyticsTrackingEvent represents an analytics event for tracking user behavior
type AnalyticsTrackingEvent struct {
	EventID        string                 `json:"event_id" db:"event_id"`
	EventType      string                 `json:"event_type" db:"event_type"`
	UserID         string                 `json:"user_id" db:"user_id"`
	SessionID      string                 `json:"session_id" db:"session_id"`
	Timestamp      time.Time              `json:"timestamp" db:"timestamp"`
	Properties     map[string]interface{} `json:"properties" db:"-"`
	PropertiesJSON string                 `json:"-" db:"properties"`
	PageURL        string                 `json:"page_url" db:"page_url"`
	UserAgent      string                 `json:"user_agent" db:"user_agent"`
	IPAddress      string                 `json:"ip_address" db:"ip_address"`
}

// AnalyticsEventType represents different types of analytics events
type AnalyticsEventType string

const (
	EventPageView      AnalyticsEventType = "page_view"
	EventClick         AnalyticsEventType = "click"
	EventFormSubmit    AnalyticsEventType = "form_submit"
	EventSignUp        AnalyticsEventType = "sign_up"
	EventSignIn        AnalyticsEventType = "sign_in"
	EventSignOut       AnalyticsEventType = "sign_out"
	EventPurchase      AnalyticsEventType = "purchase"
	EventAddToCart     AnalyticsEventType = "add_to_cart"
	EventSearchQuery   AnalyticsEventType = "search_query"
	EventVideoPlay     AnalyticsEventType = "video_play"
	EventVideoComplete AnalyticsEventType = "video_complete"
	EventDownload      AnalyticsEventType = "download"
	EventShare         AnalyticsEventType = "share"
	EventCustom        AnalyticsEventType = "custom"
)

// IsValid checks if the event type is valid
func (e AnalyticsEventType) IsValid() bool {
	switch e {
	case EventPageView, EventClick, EventFormSubmit, EventSignUp, EventSignIn, EventSignOut,
		EventPurchase, EventAddToCart, EventSearchQuery, EventVideoPlay, EventVideoComplete,
		EventDownload, EventShare, EventCustom:
		return true
	default:
		return false
	}
}

// String returns the string representation of the event type
func (e AnalyticsEventType) String() string {
	return string(e)
}

// SetProperties marshals the Properties map into PropertiesJSON
func (e *AnalyticsTrackingEvent) SetProperties() error {
	if e.Properties != nil {
		data, err := json.Marshal(e.Properties)
		if err != nil {
			return err
		}
		e.PropertiesJSON = string(data)
	}
	return nil
}

// GetProperties unmarshals PropertiesJSON into the Properties map
func (e *AnalyticsTrackingEvent) GetProperties() error {
	if e.PropertiesJSON != "" {
		return json.Unmarshal([]byte(e.PropertiesJSON), &e.Properties)
	}
	e.Properties = make(map[string]interface{})
	return nil
}

// PageStats represents page visit statistics
type PageStats struct {
	PageURL        string `json:"page_url"`
	PageViews      int64  `json:"page_views"`
	UniqueUsers    int64  `json:"unique_users"`
	UniqueSessions int64  `json:"unique_sessions"`
}

// HourlyStats represents hourly analytics statistics
type HourlyStats struct {
	Hour        time.Time `json:"hour"`
	EventCount  int64     `json:"event_count"`
	UniqueUsers int64     `json:"unique_users"`
}

// DailyStats represents daily analytics statistics
type DailyStats struct {
	Date        time.Time `json:"date"`
	EventCount  int64     `json:"event_count"`
	UniqueUsers int64     `json:"unique_users"`
	PageViews   int64     `json:"page_views"`
	Sessions    int64     `json:"sessions"`
}

// UserAnalytics represents analytics data for a specific user
type UserAnalytics struct {
	UserID                 string    `json:"user_id"`
	FirstSeen              time.Time `json:"first_seen"`
	LastSeen               time.Time `json:"last_seen"`
	TotalEvents            int64     `json:"total_events"`
	TotalPageViews         int64     `json:"total_page_views"`
	TotalSessions          int64     `json:"total_sessions"`
	AverageSessionDuration float64   `json:"average_session_duration"`
}

// SessionAnalytics represents analytics data for a specific session
type SessionAnalytics struct {
	SessionID   string    `json:"session_id"`
	UserID      string    `json:"user_id"`
	StartTime   time.Time `json:"start_time"`
	EndTime     time.Time `json:"end_time"`
	Duration    int64     `json:"duration"` // in seconds
	EventCount  int64     `json:"event_count"`
	PageViews   int64     `json:"page_views"`
	LastPageURL string    `json:"last_page_url"`
	UserAgent   string    `json:"user_agent"`
	IPAddress   string    `json:"ip_address"`
}

// EventAnalytics represents aggregate analytics for specific events
type EventAnalytics struct {
	EventType     string    `json:"event_type"`
	TotalCount    int64     `json:"total_count"`
	UniqueUsers   int64     `json:"unique_users"`
	FirstOccurred time.Time `json:"first_occurred"`
	LastOccurred  time.Time `json:"last_occurred"`
}

// AnalyticsFilter represents filters for analytics queries
type AnalyticsFilter struct {
	StartTime  time.Time              `json:"start_time"`
	EndTime    time.Time              `json:"end_time"`
	EventTypes []string               `json:"event_types,omitempty"`
	UserIDs    []string               `json:"user_ids,omitempty"`
	PageURLs   []string               `json:"page_urls,omitempty"`
	Properties map[string]interface{} `json:"properties,omitempty"`
}

// AnalyticsSummary represents a summary of analytics data
type AnalyticsSummary struct {
	TotalEvents     int64            `json:"total_events"`
	UniqueUsers     int64            `json:"unique_users"`
	UniqueSessions  int64            `json:"unique_sessions"`
	TotalPageViews  int64            `json:"total_page_views"`
	TopPages        []*PageStats     `json:"top_pages"`
	EventsByType    map[string]int64 `json:"events_by_type"`
	HourlyBreakdown []*HourlyStats   `json:"hourly_breakdown"`
	UserAgentStats  map[string]int64 `json:"user_agent_stats"`
	ReferrerStats   map[string]int64 `json:"referrer_stats"`
}

// AnalyticsQuery represents a complex analytics query
type AnalyticsQuery struct {
	Metrics    []string         `json:"metrics"`    // e.g., ["count", "uniq(user_id)", "avg(session_duration)"]
	Dimensions []string         `json:"dimensions"` // e.g., ["event_type", "page_url", "toStartOfDay(timestamp)"]
	Filters    *AnalyticsFilter `json:"filters"`
	GroupBy    []string         `json:"group_by"`
	OrderBy    []string         `json:"order_by"`
	Limit      int              `json:"limit"`
}

// CreateAnalyticsTrackingEvent creates a new analytics event with proper initialization
func CreateAnalyticsTrackingEvent(eventType AnalyticsEventType, userID, sessionID, pageURL, userAgent, ipAddress string, properties map[string]interface{}) (*AnalyticsTrackingEvent, error) {
	event := &AnalyticsTrackingEvent{
		EventID:    generateEventID(),
		EventType:  eventType.String(),
		UserID:     userID,
		SessionID:  sessionID,
		Timestamp:  time.Now(),
		Properties: properties,
		PageURL:    pageURL,
		UserAgent:  userAgent,
		IPAddress:  ipAddress,
	}

	// Marshal properties to JSON
	if err := event.SetProperties(); err != nil {
		return nil, err
	}

	return event, nil
}

// generateEventID generates a unique event ID
// In a real implementation, you might use UUID or another unique ID generator
func generateEventID() string {
	// For demonstration, using timestamp + random suffix
	// In production, use proper UUID generation
	return "evt_" + time.Now().Format("20060102150405") + "_" + generateRandomString(8)
}

// generateRandomString generates a random string of specified length
// This is a simple implementation for demonstration
func generateRandomString(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyz0123456789"
	result := make([]byte, length)
	for i := range result {
		result[i] = charset[time.Now().Nanosecond()%len(charset)]
	}
	return string(result)
}

// Validate validates the analytics event data
func (e *AnalyticsTrackingEvent) Validate() error {
	if e.EventID == "" {
		return fmt.Errorf("event_id is required")
	}
	if e.EventType == "" {
		return fmt.Errorf("event_type is required")
	}
	if !AnalyticsEventType(e.EventType).IsValid() {
		return fmt.Errorf("invalid event_type: %s", e.EventType)
	}
	if e.UserID == "" {
		return fmt.Errorf("user_id is required")
	}
	if e.SessionID == "" {
		return fmt.Errorf("session_id is required")
	}
	if e.Timestamp.IsZero() {
		return fmt.Errorf("timestamp is required")
	}
	return nil
}
