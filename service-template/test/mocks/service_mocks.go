// Package mocks provides mock implementations for service testing
package mocks

import (
	"context"

	"github.com/stretchr/testify/mock"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/services"
)

// MockUserService provides a mock implementation of UserService
type MockUserService struct {
	mock.Mock
}

// CreateUser mocks the CreateUser method
func (m *MockUserService) CreateUser(ctx context.Context, req *services.CreateUserRequest) (*domain.User, error) {
	args := m.Called(ctx, req)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*domain.User), args.Error(1)
}

// GetUser mocks the GetUser method
func (m *MockUserService) GetUser(ctx context.Context, id string) (*domain.User, error) {
	args := m.Called(ctx, id)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*domain.User), args.Error(1)
}

// UpdateUser mocks the UpdateUser method
func (m *MockUserService) UpdateUser(ctx context.Context, id string, req *services.UpdateUserRequest) (*domain.User, error) {
	args := m.Called(ctx, id, req)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*domain.User), args.Error(1)
}

// DeleteUser mocks the DeleteUser method
func (m *MockUserService) DeleteUser(ctx context.Context, id string) error {
	args := m.Called(ctx, id)
	return args.Error(0)
}

// ListUsers mocks the ListUsers method
func (m *MockUserService) ListUsers(ctx context.Context, req *services.ListUsersRequest) (*services.ListUsersResponse, error) {
	args := m.Called(ctx, req)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*services.ListUsersResponse), args.Error(1)
}

// MockCacheService provides a mock implementation of cache.Cache
type MockCacheService struct {
	mock.Mock
}

// Get mocks the Get method
func (m *MockCacheService) Get(ctx context.Context, key string) ([]byte, error) {
	args := m.Called(ctx, key)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]byte), args.Error(1)
}

// Set mocks the Set method
func (m *MockCacheService) Set(ctx context.Context, key string, value []byte, expiration cache.Duration) error {
	args := m.Called(ctx, key, value, expiration)
	return args.Error(0)
}

// Delete mocks the Delete method
func (m *MockCacheService) Delete(ctx context.Context, key string) error {
	args := m.Called(ctx, key)
	return args.Error(0)
}

// Exists mocks the Exists method
func (m *MockCacheService) Exists(ctx context.Context, key string) (bool, error) {
	args := m.Called(ctx, key)
	return args.Bool(0), args.Error(1)
}

// Keys mocks the Keys method
func (m *MockCacheService) Keys(ctx context.Context, pattern string) ([]string, error) {
	args := m.Called(ctx, pattern)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]string), args.Error(1)
}

// Increment mocks the Increment method
func (m *MockCacheService) Increment(ctx context.Context, key string, value int64) (int64, error) {
	args := m.Called(ctx, key, value)
	return args.Get(0).(int64), args.Error(1)
}

// Expire mocks the Expire method
func (m *MockCacheService) Expire(ctx context.Context, key string, expiration cache.Duration) error {
	args := m.Called(ctx, key, expiration)
	return args.Error(0)
}

// FlushNamespace mocks the FlushNamespace method
func (m *MockCacheService) FlushNamespace(ctx context.Context, namespace string) error {
	args := m.Called(ctx, namespace)
	return args.Error(0)
}

// GetMultiple mocks the GetMultiple method
func (m *MockCacheService) GetMultiple(ctx context.Context, keys []string) (map[string][]byte, error) {
	args := m.Called(ctx, keys)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string][]byte), args.Error(1)
}

// SetMultiple mocks the SetMultiple method
func (m *MockCacheService) SetMultiple(ctx context.Context, keyValues map[string][]byte, expiration cache.Duration) error {
	args := m.Called(ctx, keyValues, expiration)
	return args.Error(0)
}

// IsHealthy mocks the IsHealthy method
func (m *MockCacheService) IsHealthy(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

// GetStats mocks the GetStats method
func (m *MockCacheService) GetStats(ctx context.Context) (cache.Stats, error) {
	args := m.Called(ctx)
	return args.Get(0).(cache.Stats), args.Error(1)
}

// MockKafkaProducer provides a mock implementation of Kafka Producer
type MockKafkaProducer struct {
	mock.Mock
}

// SendEvent mocks the SendEvent method
func (m *MockKafkaProducer) SendEvent(ctx context.Context, topic string, event interface{}) error {
	args := m.Called(ctx, topic, event)
	return args.Error(0)
}

// SendEventWithKey mocks the SendEventWithKey method
func (m *MockKafkaProducer) SendEventWithKey(ctx context.Context, topic, key string, event interface{}) error {
	args := m.Called(ctx, topic, key, event)
	return args.Error(0)
}

// SendBatchEvents mocks the SendBatchEvents method
func (m *MockKafkaProducer) SendBatchEvents(ctx context.Context, topic string, events []interface{}) error {
	args := m.Called(ctx, topic, events)
	return args.Error(0)
}

// SendJSONEvent mocks the SendJSONEvent method
func (m *MockKafkaProducer) SendJSONEvent(ctx context.Context, topic string, event interface{}) error {
	args := m.Called(ctx, topic, event)
	return args.Error(0)
}

// SendToDLQ mocks the SendToDLQ method
func (m *MockKafkaProducer) SendToDLQ(ctx context.Context, originalTopic, key string, event interface{}, reason string) error {
	args := m.Called(ctx, originalTopic, key, event, reason)
	return args.Error(0)
}

// Close mocks the Close method
func (m *MockKafkaProducer) Close() error {
	args := m.Called()
	return args.Error(0)
}

// MockKafkaConsumer provides a mock implementation of Kafka Consumer
type MockKafkaConsumer struct {
	mock.Mock
}

// Start mocks the Start method
func (m *MockKafkaConsumer) Start(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

// Stop mocks the Stop method
func (m *MockKafkaConsumer) Stop() error {
	args := m.Called()
	return args.Error(0)
}

// IsHealthy mocks the IsHealthy method
func (m *MockKafkaConsumer) IsHealthy() bool {
	args := m.Called()
	return args.Bool(0)
}

// MockConfigManager provides a mock implementation of config.Manager
type MockConfigManager struct {
	mock.Mock
}

// Get mocks the Get method
func (m *MockConfigManager) Get(key string) interface{} {
	args := m.Called(key)
	return args.Get(0)
}

// GetString mocks the GetString method
func (m *MockConfigManager) GetString(key string) string {
	args := m.Called(key)
	return args.String(0)
}

// GetInt mocks the GetInt method
func (m *MockConfigManager) GetInt(key string) int {
	args := m.Called(key)
	return args.Int(0)
}

// GetBool mocks the GetBool method
func (m *MockConfigManager) GetBool(key string) bool {
	args := m.Called(key)
	return args.Bool(0)
}

// Subscribe mocks the Subscribe method
func (m *MockConfigManager) Subscribe(callback func(key string, value interface{})) {
	m.Called(callback)
}

// IsSet mocks the IsSet method
func (m *MockConfigManager) IsSet(key string) bool {
	args := m.Called(key)
	return args.Bool(0)
}

// MockHealthChecker provides a mock implementation of health checker
type MockHealthChecker struct {
	mock.Mock
}

// Check mocks the Check method
func (m *MockHealthChecker) Check(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

// Name mocks the Name method
func (m *MockHealthChecker) Name() string {
	args := m.Called()
	return args.String(0)
}

// MockMetricsCollector provides a mock implementation of metrics collector
type MockMetricsCollector struct {
	mock.Mock
}

// IncrementCounter mocks the IncrementCounter method
func (m *MockMetricsCollector) IncrementCounter(name string, labels map[string]string) {
	m.Called(name, labels)
}

// RecordGauge mocks the RecordGauge method
func (m *MockMetricsCollector) RecordGauge(name string, value float64, labels map[string]string) {
	m.Called(name, value, labels)
}

// RecordHistogram mocks the RecordHistogram method
func (m *MockMetricsCollector) RecordHistogram(name string, value float64, labels map[string]string) {
	m.Called(name, value, labels)
}

// RecordTimer mocks the RecordTimer method
func (m *MockMetricsCollector) RecordTimer(name string, duration float64, labels map[string]string) {
	m.Called(name, duration, labels)
}

// MockLogger provides a mock implementation of logger
type MockLogger struct {
	mock.Mock
}

// Debug mocks the Debug method
func (m *MockLogger) Debug(msg string, fields map[string]interface{}) {
	m.Called(msg, fields)
}

// Info mocks the Info method
func (m *MockLogger) Info(msg string, fields map[string]interface{}) {
	m.Called(msg, fields)
}

// Warn mocks the Warn method
func (m *MockLogger) Warn(msg string, fields map[string]interface{}) {
	m.Called(msg, fields)
}

// Error mocks the Error method
func (m *MockLogger) Error(msg string, fields map[string]interface{}) {
	m.Called(msg, fields)
}

// WithFields mocks the WithFields method
func (m *MockLogger) WithFields(fields map[string]interface{}) {
	m.Called(fields)
}
