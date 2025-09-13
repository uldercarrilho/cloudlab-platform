package domain

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// EventType defines the type of event
type EventType string

// Common event types across the system
const (
	// User events
	EventTypeUserCreated     EventType = "user.created"
	EventTypeUserUpdated     EventType = "user.updated"
	EventTypeUserDeleted     EventType = "user.deleted"
	EventTypeUserActivated   EventType = "user.activated"
	EventTypeUserDeactivated EventType = "user.deactivated"

	// Order events (for e-commerce system)
	EventTypeOrderCreated   EventType = "order.created"
	EventTypeOrderUpdated   EventType = "order.updated"
	EventTypeOrderCancelled EventType = "order.cancelled"
	EventTypeOrderCompleted EventType = "order.completed"
	EventTypeOrderShipped   EventType = "order.shipped"
	EventTypeOrderDelivered EventType = "order.delivered"

	// Product events
	EventTypeProductCreated      EventType = "product.created"
	EventTypeProductUpdated      EventType = "product.updated"
	EventTypeProductDeleted      EventType = "product.deleted"
	EventTypeProductPriceChanged EventType = "product.price_changed"
	EventTypeProductStockChanged EventType = "product.stock_changed"

	// Payment events
	EventTypePaymentInitiated EventType = "payment.initiated"
	EventTypePaymentSucceeded EventType = "payment.succeeded"
	EventTypePaymentFailed    EventType = "payment.failed"
	EventTypePaymentRefunded  EventType = "payment.refunded"

	// Inventory events
	EventTypeInventoryReserved EventType = "inventory.reserved"
	EventTypeInventoryReleased EventType = "inventory.released"
	EventTypeInventoryUpdated  EventType = "inventory.updated"

	// Search events
	EventTypeSearchPerformed EventType = "search.performed"
	EventTypeSearchIndexed   EventType = "search.indexed"

	// Analytics events
	EventTypeAnalyticsTracked EventType = "analytics.tracked"
	EventTypeMetricsRecorded  EventType = "metrics.recorded"

	// System events
	EventTypeSystemHealthCheck EventType = "system.health_check"
	EventTypeSystemAlert       EventType = "system.alert"
	EventTypeSystemMaintenance EventType = "system.maintenance"
)

// EventStatus represents the processing status of an event
type EventStatus string

const (
	EventStatusPending    EventStatus = "pending"
	EventStatusProcessing EventStatus = "processing"
	EventStatusProcessed  EventStatus = "processed"
	EventStatusFailed     EventStatus = "failed"
	EventStatusRetrying   EventStatus = "retrying"
)

// BaseEvent defines the common structure for all events
type BaseEvent struct {
	ID            string                 `json:"id" validate:"required"`
	Type          EventType              `json:"type" validate:"required"`
	Version       string                 `json:"version" validate:"required"`
	Source        string                 `json:"source" validate:"required"`
	Subject       string                 `json:"subject,omitempty"`
	Timestamp     time.Time              `json:"timestamp" validate:"required"`
	CorrelationID string                 `json:"correlation_id,omitempty"`
	CausationID   string                 `json:"causation_id,omitempty"`
	UserID        string                 `json:"user_id,omitempty"`
	SessionID     string                 `json:"session_id,omitempty"`
	Metadata      map[string]interface{} `json:"metadata,omitempty"`
	Data          json.RawMessage        `json:"data" validate:"required"`
	Status        EventStatus            `json:"status,omitempty"`
	ProcessedAt   *time.Time             `json:"processed_at,omitempty"`
	RetryCount    int                    `json:"retry_count,omitempty"`
	LastError     string                 `json:"last_error,omitempty"`
}

// EventEnvelope wraps events with additional processing metadata
type EventEnvelope struct {
	BaseEvent
	ProcessingStarted time.Time     `json:"processing_started,omitempty"`
	ProcessingEnded   time.Time     `json:"processing_ended,omitempty"`
	ProcessingTime    time.Duration `json:"processing_time,omitempty"`
	Topic             string        `json:"topic,omitempty"`
	Partition         int           `json:"partition,omitempty"`
	Offset            int64         `json:"offset,omitempty"`
}

// NewBaseEvent creates a new base event with default values
func NewBaseEvent(eventType EventType, source string, data interface{}) (*BaseEvent, error) {
	dataBytes, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal event data: %w", err)
	}

	return &BaseEvent{
		ID:        uuid.New().String(),
		Type:      eventType,
		Version:   "1.0",
		Source:    source,
		Timestamp: time.Now().UTC(),
		Data:      dataBytes,
		Status:    EventStatusPending,
	}, nil
}

// GetData unmarshals the event data into the provided struct
func (e *BaseEvent) GetData(target interface{}) error {
	return json.Unmarshal(e.Data, target)
}

// SetData marshals the provided data and sets it as event data
func (e *BaseEvent) SetData(data interface{}) error {
	dataBytes, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("failed to marshal event data: %w", err)
	}
	e.Data = dataBytes
	return nil
}

// IsRetryable checks if the event can be retried based on type and retry count
func (e *BaseEvent) IsRetryable(maxRetries int) bool {
	return e.RetryCount < maxRetries && e.Status != EventStatusProcessed
}

// MarkAsProcessing updates the event status to processing
func (e *BaseEvent) MarkAsProcessing() {
	e.Status = EventStatusProcessing
}

// MarkAsProcessed updates the event status to processed
func (e *BaseEvent) MarkAsProcessed() {
	e.Status = EventStatusProcessed
	now := time.Now().UTC()
	e.ProcessedAt = &now
}

// MarkAsFailed updates the event status to failed with error details
func (e *BaseEvent) MarkAsFailed(err error) {
	e.Status = EventStatusFailed
	e.LastError = err.Error()
}

// IncrementRetryCount increments the retry count and updates status
func (e *BaseEvent) IncrementRetryCount() {
	e.RetryCount++
	e.Status = EventStatusRetrying
}

// User Events
// UserCreatedEvent represents a user creation event
type UserCreatedEvent struct {
	UserID    string                 `json:"user_id" validate:"required"`
	Email     string                 `json:"email" validate:"required,email"`
	Username  string                 `json:"username" validate:"required"`
	Profile   map[string]interface{} `json:"profile,omitempty"`
	CreatedBy string                 `json:"created_by,omitempty"`
}

// UserUpdatedEvent represents a user update event
type UserUpdatedEvent struct {
	UserID         string                 `json:"user_id" validate:"required"`
	Changes        map[string]interface{} `json:"changes" validate:"required"`
	PreviousValues map[string]interface{} `json:"previous_values,omitempty"`
	UpdatedBy      string                 `json:"updated_by,omitempty"`
}

// UserDeletedEvent represents a user deletion event
type UserDeletedEvent struct {
	UserID    string `json:"user_id" validate:"required"`
	DeletedBy string `json:"deleted_by,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// Order Events (for e-commerce scenarios)
// OrderCreatedEvent represents an order creation event
type OrderCreatedEvent struct {
	OrderID         string                 `json:"order_id" validate:"required"`
	CustomerID      string                 `json:"customer_id" validate:"required"`
	Items           []OrderItem            `json:"items" validate:"required,dive"`
	TotalAmount     float64                `json:"total_amount" validate:"required,gt=0"`
	Currency        string                 `json:"currency" validate:"required"`
	ShippingAddress Address                `json:"shipping_address" validate:"required"`
	BillingAddress  *Address               `json:"billing_address,omitempty"`
	Metadata        map[string]interface{} `json:"metadata,omitempty"`
}

// OrderItem represents an item in an order
type OrderItem struct {
	ProductID string  `json:"product_id" validate:"required"`
	SKU       string  `json:"sku" validate:"required"`
	Name      string  `json:"name" validate:"required"`
	Quantity  int     `json:"quantity" validate:"required,gt=0"`
	Price     float64 `json:"price" validate:"required,gte=0"`
	Total     float64 `json:"total" validate:"required,gte=0"`
}

// Address represents a shipping or billing address
type Address struct {
	Street     string `json:"street" validate:"required"`
	City       string `json:"city" validate:"required"`
	State      string `json:"state" validate:"required"`
	PostalCode string `json:"postal_code" validate:"required"`
	Country    string `json:"country" validate:"required"`
}

// OrderStatusChangedEvent represents an order status change
type OrderStatusChangedEvent struct {
	OrderID        string `json:"order_id" validate:"required"`
	PreviousStatus string `json:"previous_status" validate:"required"`
	NewStatus      string `json:"new_status" validate:"required"`
	Reason         string `json:"reason,omitempty"`
	ChangedBy      string `json:"changed_by,omitempty"`
}

// Product Events
// ProductCreatedEvent represents a product creation event
type ProductCreatedEvent struct {
	ProductID   string                 `json:"product_id" validate:"required"`
	SKU         string                 `json:"sku" validate:"required"`
	Name        string                 `json:"name" validate:"required"`
	Category    string                 `json:"category" validate:"required"`
	Price       float64                `json:"price" validate:"required,gte=0"`
	Currency    string                 `json:"currency" validate:"required"`
	Stock       int                    `json:"stock" validate:"required,gte=0"`
	Description string                 `json:"description,omitempty"`
	Attributes  map[string]interface{} `json:"attributes,omitempty"`
	CreatedBy   string                 `json:"created_by,omitempty"`
}

// ProductPriceChangedEvent represents a product price change
type ProductPriceChangedEvent struct {
	ProductID     string  `json:"product_id" validate:"required"`
	SKU           string  `json:"sku" validate:"required"`
	PreviousPrice float64 `json:"previous_price" validate:"required,gte=0"`
	NewPrice      float64 `json:"new_price" validate:"required,gte=0"`
	Currency      string  `json:"currency" validate:"required"`
	Reason        string  `json:"reason,omitempty"`
	ChangedBy     string  `json:"changed_by,omitempty"`
}

// Payment Events
// PaymentInitiatedEvent represents a payment initiation
type PaymentInitiatedEvent struct {
	PaymentID       string                 `json:"payment_id" validate:"required"`
	OrderID         string                 `json:"order_id" validate:"required"`
	CustomerID      string                 `json:"customer_id" validate:"required"`
	Amount          float64                `json:"amount" validate:"required,gt=0"`
	Currency        string                 `json:"currency" validate:"required"`
	PaymentMethod   string                 `json:"payment_method" validate:"required"`
	PaymentProvider string                 `json:"payment_provider" validate:"required"`
	Metadata        map[string]interface{} `json:"metadata,omitempty"`
}

// PaymentProcessedEvent represents a completed payment (success or failure)
type PaymentProcessedEvent struct {
	PaymentID       string                 `json:"payment_id" validate:"required"`
	OrderID         string                 `json:"order_id" validate:"required"`
	Success         bool                   `json:"success"`
	Amount          float64                `json:"amount" validate:"required,gt=0"`
	Currency        string                 `json:"currency" validate:"required"`
	TransactionID   string                 `json:"transaction_id,omitempty"`
	FailureReason   string                 `json:"failure_reason,omitempty"`
	PaymentProvider string                 `json:"payment_provider" validate:"required"`
	ProcessedAt     time.Time              `json:"processed_at" validate:"required"`
	Metadata        map[string]interface{} `json:"metadata,omitempty"`
}

// Inventory Events
// InventoryChangedEvent represents inventory level changes
type InventoryChangedEvent struct {
	ProductID     string `json:"product_id" validate:"required"`
	SKU           string `json:"sku" validate:"required"`
	PreviousStock int    `json:"previous_stock" validate:"gte=0"`
	NewStock      int    `json:"new_stock" validate:"gte=0"`
	ChangeType    string `json:"change_type" validate:"required"` // reserved, released, sold, restocked
	OrderID       string `json:"order_id,omitempty"`
	Reason        string `json:"reason,omitempty"`
	ChangedBy     string `json:"changed_by,omitempty"`
}

// Search Events
// SearchPerformedEvent represents a search query
type SearchPerformedEvent struct {
	SearchID     string                 `json:"search_id" validate:"required"`
	Query        string                 `json:"query" validate:"required"`
	UserID       string                 `json:"user_id,omitempty"`
	SessionID    string                 `json:"session_id,omitempty"`
	Filters      map[string]interface{} `json:"filters,omitempty"`
	ResultCount  int                    `json:"result_count" validate:"gte=0"`
	ResponseTime time.Duration          `json:"response_time" validate:"required"`
	Page         int                    `json:"page,omitempty"`
	PageSize     int                    `json:"page_size,omitempty"`
}

// Analytics Events
// AnalyticsEvent represents a generic analytics tracking event
type AnalyticsEvent struct {
	EventName  string                 `json:"event_name" validate:"required"`
	UserID     string                 `json:"user_id,omitempty"`
	SessionID  string                 `json:"session_id,omitempty"`
	Properties map[string]interface{} `json:"properties,omitempty"`
	Context    map[string]interface{} `json:"context,omitempty"`
	Page       string                 `json:"page,omitempty"`
	Referrer   string                 `json:"referrer,omitempty"`
	UserAgent  string                 `json:"user_agent,omitempty"`
	IPAddress  string                 `json:"ip_address,omitempty"`
}

// System Events
// SystemHealthCheckEvent represents a health check event
type SystemHealthCheckEvent struct {
	ServiceName  string                 `json:"service_name" validate:"required"`
	Status       string                 `json:"status" validate:"required"`
	ResponseTime time.Duration          `json:"response_time" validate:"required"`
	Checks       map[string]interface{} `json:"checks,omitempty"`
	Version      string                 `json:"version,omitempty"`
	Environment  string                 `json:"environment,omitempty"`
}

// SystemAlertEvent represents a system alert
type SystemAlertEvent struct {
	AlertID     string                 `json:"alert_id" validate:"required"`
	Severity    string                 `json:"severity" validate:"required"` // critical, warning, info
	ServiceName string                 `json:"service_name" validate:"required"`
	Message     string                 `json:"message" validate:"required"`
	Details     map[string]interface{} `json:"details,omitempty"`
	Resolved    bool                   `json:"resolved"`
	ResolvedAt  *time.Time             `json:"resolved_at,omitempty"`
}

// Event Validation
// ValidateEvent validates an event structure
func ValidateEvent(event *BaseEvent) error {
	if event == nil {
		return fmt.Errorf("event cannot be nil")
	}

	if event.ID == "" {
		return fmt.Errorf("event ID is required")
	}

	if event.Type == "" {
		return fmt.Errorf("event type is required")
	}

	if event.Source == "" {
		return fmt.Errorf("event source is required")
	}

	if event.Timestamp.IsZero() {
		return fmt.Errorf("event timestamp is required")
	}

	if len(event.Data) == 0 {
		return fmt.Errorf("event data is required")
	}

	// Validate that data is valid JSON
	var temp interface{}
	if err := json.Unmarshal(event.Data, &temp); err != nil {
		return fmt.Errorf("event data must be valid JSON: %w", err)
	}

	return nil
}

// EventStore interface for storing and retrieving domain events
type EventStore interface {
	Store(ctx context.Context, event DomainEvent) error
	StoreEvents(ctx context.Context, events []DomainEvent) error
	Get(ctx context.Context, aggregateID string, fromVersion int64) ([]DomainEvent, error)
	GetAll(ctx context.Context, fromTimestamp time.Time) ([]DomainEvent, error)
	GetAggregateVersion(ctx context.Context, aggregateID string) (int64, error)
	CreateSnapshot(ctx context.Context, aggregateID string, version int64, data interface{}) error
	GetLatestSnapshot(ctx context.Context, aggregateID string) (interface{}, int64, error)
	GetStatistics(ctx context.Context) (*EventStoreStatistics, error)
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

// GetTopicName returns the recommended topic name for an event type
func (et EventType) GetTopicName() string {
	// Convert event type to topic name (e.g., "user.created" -> "user-events")
	switch et {
	case EventTypeUserCreated, EventTypeUserUpdated, EventTypeUserDeleted, EventTypeUserActivated, EventTypeUserDeactivated:
		return "user-events"
	case EventTypeOrderCreated, EventTypeOrderUpdated, EventTypeOrderCancelled, EventTypeOrderCompleted, EventTypeOrderShipped, EventTypeOrderDelivered:
		return "order-events"
	case EventTypeProductCreated, EventTypeProductUpdated, EventTypeProductDeleted, EventTypeProductPriceChanged, EventTypeProductStockChanged:
		return "product-events"
	case EventTypePaymentInitiated, EventTypePaymentSucceeded, EventTypePaymentFailed, EventTypePaymentRefunded:
		return "payment-events"
	case EventTypeInventoryReserved, EventTypeInventoryReleased, EventTypeInventoryUpdated:
		return "inventory-events"
	case EventTypeSearchPerformed, EventTypeSearchIndexed:
		return "search-events"
	case EventTypeAnalyticsTracked, EventTypeMetricsRecorded:
		return "analytics-events"
	case EventTypeSystemHealthCheck, EventTypeSystemAlert, EventTypeSystemMaintenance:
		return "system-events"
	default:
		return "general-events"
	}
}

// IsValidEventType checks if the provided string is a valid event type
func IsValidEventType(eventType string) bool {
	validTypes := []EventType{
		EventTypeUserCreated, EventTypeUserUpdated, EventTypeUserDeleted, EventTypeUserActivated, EventTypeUserDeactivated,
		EventTypeOrderCreated, EventTypeOrderUpdated, EventTypeOrderCancelled, EventTypeOrderCompleted, EventTypeOrderShipped, EventTypeOrderDelivered,
		EventTypeProductCreated, EventTypeProductUpdated, EventTypeProductDeleted, EventTypeProductPriceChanged, EventTypeProductStockChanged,
		EventTypePaymentInitiated, EventTypePaymentSucceeded, EventTypePaymentFailed, EventTypePaymentRefunded,
		EventTypeInventoryReserved, EventTypeInventoryReleased, EventTypeInventoryUpdated,
		EventTypeSearchPerformed, EventTypeSearchIndexed,
		EventTypeAnalyticsTracked, EventTypeMetricsRecorded,
		EventTypeSystemHealthCheck, EventTypeSystemAlert, EventTypeSystemMaintenance,
	}

	for _, validType := range validTypes {
		if string(validType) == eventType {
			return true
		}
	}

	return false
}
