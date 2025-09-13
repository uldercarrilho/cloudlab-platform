// Package integration provides integration testing utilities using TestContainers
// for real database and infrastructure testing
package integration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	redismodule "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
)

// TestEnvironment provides a complete testing environment with all infrastructure
type TestEnvironment struct {
	ctx context.Context
	t   *testing.T

	// Containers
	PostgresContainer *postgres.PostgresContainer
	RedisContainer    *redismodule.RedisContainer
	KafkaContainer    *kafka.KafkaContainer

	// Connections
	DB          *sql.DB
	RedisClient *redis.Client

	// Managers
	DatabaseManager *database.Manager
	CacheManager    cache.Cache

	// Configuration
	Config *config.Config
}

// NewTestEnvironment creates a new test environment with all required containers
func NewTestEnvironment(t *testing.T) *TestEnvironment {
	ctx := context.Background()

	env := &TestEnvironment{
		ctx: ctx,
		t:   t,
	}

	// Start containers in parallel for faster startup
	t.Log("Starting test containers...")

	env.setupPostgres()
	env.setupRedis()
	env.setupKafka()
	env.setupConfig()
	env.setupManagers()

	t.Log("Test environment ready")

	// Cleanup on test completion
	t.Cleanup(func() {
		env.Cleanup()
	})

	return env
}

// setupPostgres initializes PostgreSQL container
func (env *TestEnvironment) setupPostgres() {
	env.t.Helper()

	pgContainer, err := postgres.RunContainer(env.ctx,
		testcontainers.WithImage("postgres:17-alpine"),
		postgres.WithDatabase("cloudlab_test"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	require.NoError(env.t, err)

	env.PostgresContainer = pgContainer

	// Create database connection
	connStr, err := pgContainer.ConnectionString(env.ctx, "sslmode=disable")
	require.NoError(env.t, err)

	db, err := sql.Open("postgres", connStr)
	require.NoError(env.t, err)

	// Test connection
	err = db.Ping()
	require.NoError(env.t, err)

	env.DB = db
}

// setupRedis initializes Redis container
func (env *TestEnvironment) setupRedis() {
	env.t.Helper()

	redisContainer, err := redismodule.RunContainer(env.ctx,
		testcontainers.WithImage("redis:7.4-alpine"),
		redismodule.WithSnapshotting(10, 1),
		redismodule.WithLogLevel(redismodule.LogLevelVerbose),
	)
	require.NoError(env.t, err)

	env.RedisContainer = redisContainer

	// Create Redis client
	connStr, err := redisContainer.ConnectionString(env.ctx)
	require.NoError(env.t, err)

	options, err := redis.ParseURL(connStr)
	require.NoError(env.t, err)

	env.RedisClient = redis.NewClient(options)

	// Test connection
	_, err = env.RedisClient.Ping(env.ctx).Result()
	require.NoError(env.t, err)
}

// setupKafka initializes Kafka container
func (env *TestEnvironment) setupKafka() {
	env.t.Helper()

	kafkaContainer, err := kafka.RunContainer(env.ctx,
		testcontainers.WithImage("confluentinc/cp-kafka:7.8.0"),
		kafka.WithClusterID("test-cluster"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("started (kafka.server.KafkaServer)").
				WithStartupTimeout(45*time.Second),
		),
	)
	require.NoError(env.t, err)

	env.KafkaContainer = kafkaContainer
}

// setupConfig creates test configuration
func (env *TestEnvironment) setupConfig() {
	env.t.Helper()

	// Get container endpoints
	pgEndpoint, err := env.PostgresContainer.Endpoint(env.ctx, "")
	require.NoError(env.t, err)

	redisEndpoint, err := env.RedisContainer.Endpoint(env.ctx, "")
	require.NoError(env.t, err)

	kafkaBrokers, err := env.KafkaContainer.Brokers(env.ctx)
	require.NoError(env.t, err)

	// Create test configuration
	env.Config = &config.Config{
		Database: config.DatabaseConfig{
			PostgreSQL: config.PostgreSQLConfig{
				Host:         pgEndpoint,
				Port:         5432,
				Database:     "cloudlab_test",
				Username:     "test",
				Password:     "test",
				SSLMode:      "disable",
				MaxOpenConns: 10,
				MaxIdleConns: 5,
				MaxLifetime:  time.Hour,
			},
		},
		Redis: config.RedisConfig{
			Enabled:      true,
			Host:         redisEndpoint,
			Port:         6379,
			DB:           0,
			PoolSize:     10,
			MinIdleConns: 5,
		},
		Kafka: config.KafkaConfig{
			Enabled: true,
			Brokers: kafkaBrokers,
			Producer: config.KafkaProducerConfig{
				MaxMessageBytes: 1000000,
				RetryMax:        3,
				Compression:     "lz4",
			},
			Consumer: config.KafkaConsumerConfig{
				GroupID:    "test-group",
				MaxWorkers: 2,
			},
			Topics: map[string]config.KafkaTopicConfig{
				"test-topic": {
					Name:       "test-topic",
					Partitions: 3,
					Replicas:   1,
				},
			},
		},
	}
}

// setupManagers initializes service managers
func (env *TestEnvironment) setupManagers() {
	env.t.Helper()

	// Database manager
	dbManager, err := database.NewManager(env.Config.Database, env.t.TempDir())
	require.NoError(env.t, err)

	err = dbManager.Initialize(env.ctx)
	require.NoError(env.t, err)

	env.DatabaseManager = dbManager

	// Cache manager
	cacheManager, err := cache.NewRedisCache(env.Config.Redis)
	require.NoError(env.t, err)

	env.CacheManager = cacheManager
}

// Cleanup closes all containers and connections
func (env *TestEnvironment) Cleanup() {
	if env.DB != nil {
		env.DB.Close()
	}

	if env.RedisClient != nil {
		env.RedisClient.Close()
	}

	if env.PostgresContainer != nil {
		env.PostgresContainer.Terminate(env.ctx)
	}

	if env.RedisContainer != nil {
		env.RedisContainer.Terminate(env.ctx)
	}

	if env.KafkaContainer != nil {
		env.KafkaContainer.Terminate(env.ctx)
	}
}

// ResetDatabase cleans all data from the database
func (env *TestEnvironment) ResetDatabase() {
	env.t.Helper()

	// Get all table names
	rows, err := env.DB.Query(`
		SELECT tablename 
		FROM pg_tables 
		WHERE schemaname = 'public' 
		AND tablename NOT LIKE 'schema_migrations%'
	`)
	require.NoError(env.t, err)
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var table string
		err := rows.Scan(&table)
		require.NoError(env.t, err)
		tables = append(tables, table)
	}

	// Truncate all tables
	if len(tables) > 0 {
		for _, table := range tables {
			_, err := env.DB.Exec(fmt.Sprintf("TRUNCATE TABLE %s RESTART IDENTITY CASCADE", table))
			require.NoError(env.t, err)
		}
	}
}

// ResetRedis flushes all Redis data
func (env *TestEnvironment) ResetRedis() {
	env.t.Helper()

	err := env.RedisClient.FlushAll(env.ctx).Err()
	require.NoError(env.t, err)
}

// ResetAll cleans all data from all services
func (env *TestEnvironment) ResetAll() {
	env.ResetDatabase()
	env.ResetRedis()
}

// WaitForHealthy waits for all services to be healthy
func (env *TestEnvironment) WaitForHealthy(timeout time.Duration) {
	env.t.Helper()

	ctx, cancel := context.WithTimeout(env.ctx, timeout)
	defer cancel()

	// Wait for PostgreSQL
	for {
		select {
		case <-ctx.Done():
			env.t.Fatal("Timeout waiting for PostgreSQL to be healthy")
		default:
			if err := env.DB.PingContext(ctx); err == nil {
				goto checkRedis
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

checkRedis:
	// Wait for Redis
	for {
		select {
		case <-ctx.Done():
			env.t.Fatal("Timeout waiting for Redis to be healthy")
		default:
			if err := env.RedisClient.Ping(ctx).Err(); err == nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// GetPostgresConnectionString returns the PostgreSQL connection string
func (env *TestEnvironment) GetPostgresConnectionString() (string, error) {
	return env.PostgresContainer.ConnectionString(env.ctx, "sslmode=disable")
}

// GetRedisConnectionString returns the Redis connection string
func (env *TestEnvironment) GetRedisConnectionString() (string, error) {
	return env.RedisContainer.ConnectionString(env.ctx)
}

// GetKafkaBrokers returns the Kafka broker addresses
func (env *TestEnvironment) GetKafkaBrokers() ([]string, error) {
	return env.KafkaContainer.Brokers(env.ctx)
}

// CreateTestData creates sample test data for testing
func (env *TestEnvironment) CreateTestData() {
	env.t.Helper()

	// Create test tables if they don't exist
	env.createTestTables()

	// Insert sample data
	env.insertSampleUsers()
	env.insertSampleCache()
}

// createTestTables creates necessary tables for testing
func (env *TestEnvironment) createTestTables() {
	env.t.Helper()

	// Create users table
	_, err := env.DB.Exec(`
		CREATE TABLE IF NOT EXISTS users (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			email VARCHAR(255) UNIQUE NOT NULL,
			username VARCHAR(100) UNIQUE NOT NULL,
			password_hash VARCHAR(255) NOT NULL,
			first_name VARCHAR(100),
			last_name VARCHAR(100),
			profile JSONB,
			status VARCHAR(20) DEFAULT 'active',
			created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
			updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
		)
	`)
	require.NoError(env.t, err)
}

// insertSampleUsers creates sample user data
func (env *TestEnvironment) insertSampleUsers() {
	env.t.Helper()

	users := []struct {
		email     string
		username  string
		firstName string
		lastName  string
	}{
		{"test@example.com", "testuser", "Test", "User"},
		{"admin@example.com", "admin", "Admin", "User"},
		{"demo@example.com", "demouser", "Demo", "User"},
	}

	for _, user := range users {
		_, err := env.DB.Exec(`
			INSERT INTO users (email, username, password_hash, first_name, last_name)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (email) DO NOTHING
		`, user.email, user.username, "hashed_password", user.firstName, user.lastName)
		require.NoError(env.t, err)
	}
}

// insertSampleCache creates sample cache data
func (env *TestEnvironment) insertSampleCache() {
	env.t.Helper()

	cacheData := map[string]string{
		"test:key1":       "value1",
		"test:key2":       "value2",
		"config:setting1": "enabled",
	}

	for key, value := range cacheData {
		err := env.CacheManager.Set(env.ctx, key, []byte(value), cache.Duration{TTL: 5 * time.Minute})
		require.NoError(env.t, err)
	}
}

// AssertDatabaseState provides assertions for database state
func (env *TestEnvironment) AssertDatabaseState(tableName string, expectedCount int) {
	env.t.Helper()

	var count int
	err := env.DB.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s", tableName)).Scan(&count)
	require.NoError(env.t, err)
	require.Equal(env.t, expectedCount, count, "Expected %d rows in %s, got %d", expectedCount, tableName, count)
}

// AssertCacheKey provides assertions for cache state
func (env *TestEnvironment) AssertCacheKey(key string, expectedExists bool) {
	env.t.Helper()

	exists, err := env.CacheManager.Exists(env.ctx, key)
	require.NoError(env.t, err)
	require.Equal(env.t, expectedExists, exists, "Expected key %s exists=%v, got %v", key, expectedExists, exists)
}
