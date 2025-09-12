package database

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// RedisManager manages Redis connection and provides health checks
type RedisManager struct {
	client *redis.Client
	config *config.RedisConfig
	logger *logrus.Logger
}

// NewRedisManager creates a new Redis manager with connection pool
func NewRedisManager(cfg *config.RedisConfig, logger *logrus.Logger) (*RedisManager, error) {
	if !cfg.Enabled {
		logger.Debug("Redis is disabled, skipping initialization")
		return &RedisManager{config: cfg, logger: logger}, nil
	}

	// Parse timeout values
	dialTimeout, err := time.ParseDuration(cfg.DialTimeout)
	if err != nil {
		return nil, fmt.Errorf("parse dial timeout: %w", err)
	}

	readTimeout, err := time.ParseDuration(cfg.ReadTimeout)
	if err != nil {
		return nil, fmt.Errorf("parse read timeout: %w", err)
	}

	writeTimeout, err := time.ParseDuration(cfg.WriteTimeout)
	if err != nil {
		return nil, fmt.Errorf("parse write timeout: %w", err)
	}

	minRetryBackoff, err := time.ParseDuration(cfg.MinRetryBackoff)
	if err != nil {
		return nil, fmt.Errorf("parse min retry backoff: %w", err)
	}

	maxRetryBackoff, err := time.ParseDuration(cfg.MaxRetryBackoff)
	if err != nil {
		return nil, fmt.Errorf("parse max retry backoff: %w", err)
	}

	connMaxIdleTime, err := time.ParseDuration(cfg.ConnMaxIdleTime)
	if err != nil {
		return nil, fmt.Errorf("parse conn max idle time: %w", err)
	}

	connMaxLifetime, err := time.ParseDuration(cfg.ConnMaxLifetime)
	if err != nil {
		return nil, fmt.Errorf("parse conn max lifetime: %w", err)
	}

	// Configure Redis client options
	opts := &redis.Options{
		Addr:         net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Password:     cfg.Password,
		DB:           cfg.Database,
		MaxRetries:   cfg.MaxRetries,
		DialTimeout:  dialTimeout,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,

		// Connection pool settings
		PoolSize:        cfg.PoolSize,
		MinIdleConns:    cfg.MinIdleConns,
		MaxIdleConns:    cfg.MaxIdleConns,
		ConnMaxIdleTime: connMaxIdleTime,
		ConnMaxLifetime: connMaxLifetime,

		// Retry configuration
		MinRetryBackoff: minRetryBackoff,
		MaxRetryBackoff: maxRetryBackoff,

		// TLS configuration
		TLSConfig: nil, // Will be set if cfg.TLS is true
	}

	// Enable TLS if configured
	if cfg.TLS {
		opts.TLSConfig = &tls.Config{
			ServerName: cfg.Host,
		}
	}

	// Create Redis client
	client := redis.NewClient(opts)

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, fmt.Errorf("redis connection failed: %w", err)
	}

	manager := &RedisManager{
		client: client,
		config: cfg,
		logger: logger,
	}

	logger.WithFields(logrus.Fields{
		"host":         cfg.Host,
		"port":         cfg.Port,
		"database":     cfg.Database,
		"pool_size":    cfg.PoolSize,
		"min_conns":    cfg.MinIdleConns,
		"max_conns":    cfg.MaxIdleConns,
		"tls_enabled":  cfg.TLS,
		"health_check": cfg.HealthCheck,
	}).Info("Redis connection established")

	return manager, nil
}

// Client returns the Redis client instance
func (rm *RedisManager) Client() *redis.Client {
	return rm.client
}

// HealthCheck performs a health check on the Redis connection
func (rm *RedisManager) HealthCheck(ctx context.Context) error {
	if !rm.config.Enabled {
		return nil // No health check needed if Redis is disabled
	}

	if rm.client == nil {
		return fmt.Errorf("redis client not initialized")
	}

	// Test basic ping
	if err := rm.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis ping failed: %w", err)
	}

	return nil
}

// Stats returns Redis connection pool statistics
func (rm *RedisManager) Stats() map[string]interface{} {
	if !rm.config.Enabled || rm.client == nil {
		return map[string]interface{}{
			"enabled": false,
		}
	}

	poolStats := rm.client.PoolStats()

	return map[string]interface{}{
		"enabled":     true,
		"host":        rm.config.Host,
		"port":        rm.config.Port,
		"database":    rm.config.Database,
		"pool_size":   rm.config.PoolSize,
		"hits":        poolStats.Hits,
		"misses":      poolStats.Misses,
		"timeouts":    poolStats.Timeouts,
		"total_conns": poolStats.TotalConns,
		"idle_conns":  poolStats.IdleConns,
		"stale_conns": poolStats.StaleConns,
	}
}

// Close closes the Redis connection pool
func (rm *RedisManager) Close() error {
	if rm.client == nil {
		return nil
	}

	if err := rm.client.Close(); err != nil {
		rm.logger.WithError(err).Error("Error closing Redis connection")
		return fmt.Errorf("close redis connection: %w", err)
	}

	rm.logger.Info("Redis connection closed")
	return nil
}

// IsEnabled returns whether Redis is enabled
func (rm *RedisManager) IsEnabled() bool {
	return rm.config.Enabled
}

// --- Convenience methods for common Redis operations ---

// Set stores a key-value pair with optional expiration
func (rm *RedisManager) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error {
	if !rm.config.Enabled {
		return fmt.Errorf("redis is disabled")
	}
	return rm.client.Set(ctx, key, value, expiration).Err()
}

// Get retrieves a value by key
func (rm *RedisManager) Get(ctx context.Context, key string) (string, error) {
	if !rm.config.Enabled {
		return "", fmt.Errorf("redis is disabled")
	}
	return rm.client.Get(ctx, key).Result()
}

// Del deletes keys
func (rm *RedisManager) Del(ctx context.Context, keys ...string) error {
	if !rm.config.Enabled {
		return fmt.Errorf("redis is disabled")
	}
	return rm.client.Del(ctx, keys...).Err()
}

// Exists checks if keys exist
func (rm *RedisManager) Exists(ctx context.Context, keys ...string) (int64, error) {
	if !rm.config.Enabled {
		return 0, fmt.Errorf("redis is disabled")
	}
	return rm.client.Exists(ctx, keys...).Result()
}

// Expire sets expiration on a key
func (rm *RedisManager) Expire(ctx context.Context, key string, expiration time.Duration) error {
	if !rm.config.Enabled {
		return fmt.Errorf("redis is disabled")
	}
	return rm.client.Expire(ctx, key, expiration).Err()
}

// TTL returns the time to live for a key
func (rm *RedisManager) TTL(ctx context.Context, key string) (time.Duration, error) {
	if !rm.config.Enabled {
		return 0, fmt.Errorf("redis is disabled")
	}
	return rm.client.TTL(ctx, key).Result()
}

// HSet sets hash field
func (rm *RedisManager) HSet(ctx context.Context, key string, values ...interface{}) error {
	if !rm.config.Enabled {
		return fmt.Errorf("redis is disabled")
	}
	return rm.client.HSet(ctx, key, values...).Err()
}

// HGet gets hash field value
func (rm *RedisManager) HGet(ctx context.Context, key, field string) (string, error) {
	if !rm.config.Enabled {
		return "", fmt.Errorf("redis is disabled")
	}
	return rm.client.HGet(ctx, key, field).Result()
}

// HGetAll gets all hash fields and values
func (rm *RedisManager) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	if !rm.config.Enabled {
		return nil, fmt.Errorf("redis is disabled")
	}
	return rm.client.HGetAll(ctx, key).Result()
}

// HDel deletes hash fields
func (rm *RedisManager) HDel(ctx context.Context, key string, fields ...string) error {
	if !rm.config.Enabled {
		return fmt.Errorf("redis is disabled")
	}
	return rm.client.HDel(ctx, key, fields...).Err()
}
