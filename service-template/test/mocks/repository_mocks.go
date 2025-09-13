// Package mocks provides mock implementations for testing purposes
package mocks

import (
	"context"
	"database/sql"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/repositories"
)

// MockUserRepository provides a mock implementation of UserRepository
type MockUserRepository struct {
	mock.Mock
}

// Create mocks the Create method
func (m *MockUserRepository) Create(ctx context.Context, user *domain.User) error {
	args := m.Called(ctx, user)
	return args.Error(0)
}

// GetByID mocks the GetByID method
func (m *MockUserRepository) GetByID(ctx context.Context, id string) (*domain.User, error) {
	args := m.Called(ctx, id)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*domain.User), args.Error(1)
}

// GetByEmail mocks the GetByEmail method
func (m *MockUserRepository) GetByEmail(ctx context.Context, email string) (*domain.User, error) {
	args := m.Called(ctx, email)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*domain.User), args.Error(1)
}

// Update mocks the Update method
func (m *MockUserRepository) Update(ctx context.Context, user *domain.User) error {
	args := m.Called(ctx, user)
	return args.Error(0)
}

// Delete mocks the Delete method
func (m *MockUserRepository) Delete(ctx context.Context, id string) error {
	args := m.Called(ctx, id)
	return args.Error(0)
}

// List mocks the List method
func (m *MockUserRepository) List(ctx context.Context, filter repositories.UserFilter, pagination repositories.Pagination) ([]*domain.User, error) {
	args := m.Called(ctx, filter, pagination)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*domain.User), args.Error(1)
}

// Count mocks the Count method
func (m *MockUserRepository) Count(ctx context.Context, filter repositories.UserFilter) (int, error) {
	args := m.Called(ctx, filter)
	return args.Int(0), args.Error(1)
}

// CreateBatch mocks the CreateBatch method
func (m *MockUserRepository) CreateBatch(ctx context.Context, users []*domain.User) error {
	args := m.Called(ctx, users)
	return args.Error(0)
}

// Exists mocks the Exists method
func (m *MockUserRepository) Exists(ctx context.Context, id string) (bool, error) {
	args := m.Called(ctx, id)
	return args.Bool(0), args.Error(1)
}

// MockBaseRepository provides a mock implementation of BaseRepository
type MockBaseRepository struct {
	mock.Mock
}

// GetConnection mocks the GetConnection method
func (m *MockBaseRepository) GetConnection(ctx context.Context) interface{} {
	args := m.Called(ctx)
	return args.Get(0)
}

// WithTx mocks the WithTx method
func (m *MockBaseRepository) WithTx(ctx context.Context, tx *sql.Tx) repositories.BaseRepository {
	args := m.Called(ctx, tx)
	return args.Get(0).(repositories.BaseRepository)
}

// MockAnalyticsRepository provides a mock implementation of AnalyticsRepository
type MockAnalyticsRepository struct {
	mock.Mock
}

// RecordEvent mocks the RecordEvent method
func (m *MockAnalyticsRepository) RecordEvent(ctx context.Context, event *domain.AnalyticsEvent) error {
	args := m.Called(ctx, event)
	return args.Error(0)
}

// RecordBatchEvents mocks the RecordBatchEvents method
func (m *MockAnalyticsRepository) RecordBatchEvents(ctx context.Context, events []*domain.AnalyticsEvent) error {
	args := m.Called(ctx, events)
	return args.Error(0)
}

// GetUserStats mocks the GetUserStats method
func (m *MockAnalyticsRepository) GetUserStats(ctx context.Context, userID string, timeRange repositories.TimeRange) (*domain.UserStatistics, error) {
	args := m.Called(ctx, userID, timeRange)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*domain.UserStatistics), args.Error(1)
}

// GetSystemMetrics mocks the GetSystemMetrics method
func (m *MockAnalyticsRepository) GetSystemMetrics(ctx context.Context, timeRange repositories.TimeRange) (*domain.SystemMetrics, error) {
	args := m.Called(ctx, timeRange)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*domain.SystemMetrics), args.Error(1)
}

// GetEventCounts mocks the GetEventCounts method
func (m *MockAnalyticsRepository) GetEventCounts(ctx context.Context, eventTypes []string, timeRange repositories.TimeRange) (map[string]int64, error) {
	args := m.Called(ctx, eventTypes, timeRange)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]int64), args.Error(1)
}

// IsHealthy mocks the IsHealthy method
func (m *MockAnalyticsRepository) IsHealthy(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

// MockSearchRepository provides a mock implementation of SearchRepository
type MockSearchRepository struct {
	mock.Mock
}

// IndexDocument mocks the IndexDocument method
func (m *MockSearchRepository) IndexDocument(ctx context.Context, index, docID string, document interface{}) error {
	args := m.Called(ctx, index, docID, document)
	return args.Error(0)
}

// SearchDocuments mocks the SearchDocuments method
func (m *MockSearchRepository) SearchDocuments(ctx context.Context, index string, query *domain.SearchQuery) (*domain.SearchResult, error) {
	args := m.Called(ctx, index, query)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*domain.SearchResult), args.Error(1)
}

// UpdateDocument mocks the UpdateDocument method
func (m *MockSearchRepository) UpdateDocument(ctx context.Context, index, docID string, document interface{}) error {
	args := m.Called(ctx, index, docID, document)
	return args.Error(0)
}

// DeleteDocument mocks the DeleteDocument method
func (m *MockSearchRepository) DeleteDocument(ctx context.Context, index, docID string) error {
	args := m.Called(ctx, index, docID)
	return args.Error(0)
}

// BulkIndex mocks the BulkIndex method
func (m *MockSearchRepository) BulkIndex(ctx context.Context, operations []domain.BulkOperation) error {
	args := m.Called(ctx, operations)
	return args.Error(0)
}

// CreateIndex mocks the CreateIndex method
func (m *MockSearchRepository) CreateIndex(ctx context.Context, index string, mapping map[string]interface{}) error {
	args := m.Called(ctx, index, mapping)
	return args.Error(0)
}

// DeleteIndex mocks the DeleteIndex method
func (m *MockSearchRepository) DeleteIndex(ctx context.Context, index string) error {
	args := m.Called(ctx, index)
	return args.Error(0)
}

// IsHealthy mocks the IsHealthy method
func (m *MockSearchRepository) IsHealthy(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

// MockEventStore provides a mock implementation of EventStore
type MockEventStore struct {
	mock.Mock
}

// SaveEvents mocks the SaveEvents method
func (m *MockEventStore) SaveEvents(ctx context.Context, aggregateID string, events []domain.Event, expectedVersion int) error {
	args := m.Called(ctx, aggregateID, events, expectedVersion)
	return args.Error(0)
}

// GetEvents mocks the GetEvents method
func (m *MockEventStore) GetEvents(ctx context.Context, aggregateID string, fromVersion int) ([]domain.Event, error) {
	args := m.Called(ctx, aggregateID, fromVersion)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]domain.Event), args.Error(1)
}

// GetSnapshot mocks the GetSnapshot method
func (m *MockEventStore) GetSnapshot(ctx context.Context, aggregateID string) (*repositories.EventSnapshot, error) {
	args := m.Called(ctx, aggregateID)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*repositories.EventSnapshot), args.Error(1)
}

// SaveSnapshot mocks the SaveSnapshot method
func (m *MockEventStore) SaveSnapshot(ctx context.Context, aggregateID string, version int, data []byte) error {
	args := m.Called(ctx, aggregateID, version, data)
	return args.Error(0)
}

// GetEventsByType mocks the GetEventsByType method
func (m *MockEventStore) GetEventsByType(ctx context.Context, eventType string, since *time.Time, limit int) ([]domain.Event, error) {
	args := m.Called(ctx, eventType, since, limit)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]domain.Event), args.Error(1)
}

// GetAggregateVersion mocks the GetAggregateVersion method
func (m *MockEventStore) GetAggregateVersion(ctx context.Context, aggregateID string) (int, error) {
	args := m.Called(ctx, aggregateID)
	return args.Int(0), args.Error(1)
}
