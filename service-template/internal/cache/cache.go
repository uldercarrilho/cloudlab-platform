// Package cache provides caching interfaces and implementations for distributed systems
package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
)

// Cache defines the interface for caching operations
type Cache interface {
	// Basic key-value operations
	Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error
	Get(ctx context.Context, key string, dest interface{}) error
	Delete(ctx context.Context, keys ...string) error
	Exists(ctx context.Context, keys ...string) (int64, error)

	// Expiration management
	Expire(ctx context.Context, key string, expiration time.Duration) error
	TTL(ctx context.Context, key string) (time.Duration, error)

	// Batch operations
	SetMultiple(ctx context.Context, items map[string]interface{}, expiration time.Duration) error
	GetMultiple(ctx context.Context, keys []string) (map[string]interface{}, error)

	// Pattern operations
	Keys(ctx context.Context, pattern string) ([]string, error)
	DeletePattern(ctx context.Context, pattern string) error

	// Increment/Decrement operations
	Increment(ctx context.Context, key string, delta int64) (int64, error)
	Decrement(ctx context.Context, key string, delta int64) (int64, error)

	// Health and stats
	Ping(ctx context.Context) error
	Stats() map[string]interface{}

	// Namespace operations
	WithNamespace(namespace string) Cache
}

// RedisCache implements Cache interface using Redis
type RedisCache struct {
	redis     *database.RedisManager
	logger    *logrus.Logger
	namespace string
}

// NewRedisCache creates a new Redis-backed cache
func NewRedisCache(redis *database.RedisManager, logger *logrus.Logger) *RedisCache {
	return &RedisCache{
		redis:  redis,
		logger: logger,
	}
}

// WithNamespace returns a new cache instance with the specified namespace prefix
func (c *RedisCache) WithNamespace(namespace string) Cache {
	return &RedisCache{
		redis:     c.redis,
		logger:    c.logger,
		namespace: namespace,
	}
}

// key adds namespace prefix to the key if namespace is set
func (c *RedisCache) key(k string) string {
	if c.namespace == "" {
		return k
	}
	return fmt.Sprintf("%s:%s", c.namespace, k)
}

// Set stores a value with optional expiration
func (c *RedisCache) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error {
	data, err := c.serialize(value)
	if err != nil {
		return fmt.Errorf("serialize value: %w", err)
	}

	return c.redis.Set(ctx, c.key(key), data, expiration)
}

// Get retrieves a value and deserializes it into dest
func (c *RedisCache) Get(ctx context.Context, key string, dest interface{}) error {
	data, err := c.redis.Get(ctx, c.key(key))
	if err != nil {
		return fmt.Errorf("get key %s: %w", key, err)
	}

	return c.deserialize(data, dest)
}

// Delete removes keys from cache
func (c *RedisCache) Delete(ctx context.Context, keys ...string) error {
	namespacedKeys := make([]string, len(keys))
	for i, key := range keys {
		namespacedKeys[i] = c.key(key)
	}

	return c.redis.Del(ctx, namespacedKeys...)
}

// Exists checks if keys exist
func (c *RedisCache) Exists(ctx context.Context, keys ...string) (int64, error) {
	namespacedKeys := make([]string, len(keys))
	for i, key := range keys {
		namespacedKeys[i] = c.key(key)
	}

	return c.redis.Exists(ctx, namespacedKeys...)
}

// Expire sets expiration on a key
func (c *RedisCache) Expire(ctx context.Context, key string, expiration time.Duration) error {
	return c.redis.Expire(ctx, c.key(key), expiration)
}

// TTL returns time to live for a key
func (c *RedisCache) TTL(ctx context.Context, key string) (time.Duration, error) {
	return c.redis.TTL(ctx, c.key(key))
}

// SetMultiple stores multiple key-value pairs
func (c *RedisCache) SetMultiple(ctx context.Context, items map[string]interface{}, expiration time.Duration) error {
	client := c.redis.Client()
	pipe := client.Pipeline()

	for key, value := range items {
		data, err := c.serialize(value)
		if err != nil {
			return fmt.Errorf("serialize value for key %s: %w", key, err)
		}
		pipe.Set(ctx, c.key(key), data, expiration)
	}

	_, err := pipe.Exec(ctx)
	return err
}

// GetMultiple retrieves multiple values
func (c *RedisCache) GetMultiple(ctx context.Context, keys []string) (map[string]interface{}, error) {
	client := c.redis.Client()
	pipe := client.Pipeline()

	// Create pipeline commands
	namespacedKeys := make([]string, len(keys))
	cmds := make([]*redis.StringCmd, len(keys))

	for i, key := range keys {
		namespacedKeys[i] = c.key(key)
		cmds[i] = pipe.Get(ctx, namespacedKeys[i])
	}

	// Execute pipeline
	_, err := pipe.Exec(ctx)
	if err != nil {
		return nil, err
	}

	// Process results
	result := make(map[string]interface{})
	for i, cmd := range cmds {
		val, err := cmd.Result()
		if err == redis.Nil {
			continue // Key doesn't exist, skip
		}
		if err != nil {
			return nil, fmt.Errorf("get key %s: %w", keys[i], err)
		}

		var data interface{}
		if err := c.deserialize(val, &data); err != nil {
			c.logger.WithError(err).Warnf("Failed to deserialize key %s", keys[i])
			continue
		}

		result[keys[i]] = data
	}

	return result, nil
}

// Keys returns all keys matching pattern
func (c *RedisCache) Keys(ctx context.Context, pattern string) ([]string, error) {
	client := c.redis.Client()
	namespacedPattern := c.key(pattern)

	keys, err := client.Keys(ctx, namespacedPattern).Result()
	if err != nil {
		return nil, err
	}

	// Remove namespace prefix from results
	if c.namespace == "" {
		return keys, nil
	}

	prefix := c.namespace + ":"
	result := make([]string, len(keys))
	for i, key := range keys {
		if len(key) > len(prefix) {
			result[i] = key[len(prefix):]
		} else {
			result[i] = key
		}
	}

	return result, nil
}

// DeletePattern deletes all keys matching pattern
func (c *RedisCache) DeletePattern(ctx context.Context, pattern string) error {
	keys, err := c.Keys(ctx, pattern)
	if err != nil {
		return fmt.Errorf("get keys for pattern %s: %w", pattern, err)
	}

	if len(keys) == 0 {
		return nil
	}

	return c.Delete(ctx, keys...)
}

// Increment increments a key's numeric value
func (c *RedisCache) Increment(ctx context.Context, key string, delta int64) (int64, error) {
	client := c.redis.Client()
	return client.IncrBy(ctx, c.key(key), delta).Result()
}

// Decrement decrements a key's numeric value
func (c *RedisCache) Decrement(ctx context.Context, key string, delta int64) (int64, error) {
	client := c.redis.Client()
	return client.DecrBy(ctx, c.key(key), delta).Result()
}

// Ping checks cache connectivity
func (c *RedisCache) Ping(ctx context.Context) error {
	return c.redis.HealthCheck(ctx)
}

// Stats returns cache statistics
func (c *RedisCache) Stats() map[string]interface{} {
	stats := c.redis.Stats()
	stats["namespace"] = c.namespace
	return stats
}

// serialize converts value to JSON string for storage
func (c *RedisCache) serialize(value interface{}) (string, error) {
	if value == nil {
		return "", nil
	}

	// Handle string values directly
	if str, ok := value.(string); ok {
		return str, nil
	}

	// Handle other types with JSON
	data, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("marshal JSON: %w", err)
	}

	return string(data), nil
}

// deserialize converts JSON string back to Go value
func (c *RedisCache) deserialize(data string, dest interface{}) error {
	if data == "" {
		return nil
	}

	// Handle string destinations directly
	if strPtr, ok := dest.(*string); ok {
		*strPtr = data
		return nil
	}

	// Handle other types with JSON
	return json.Unmarshal([]byte(data), dest)
}

// NoOpCache is a cache implementation that does nothing (for when caching is disabled)
type NoOpCache struct{}

// NewNoOpCache creates a new no-op cache
func NewNoOpCache() *NoOpCache {
	return &NoOpCache{}
}

func (n *NoOpCache) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error {
	return nil
}

func (n *NoOpCache) Get(ctx context.Context, key string, dest interface{}) error {
	return fmt.Errorf("key not found: %s", key)
}

func (n *NoOpCache) Delete(ctx context.Context, keys ...string) error {
	return nil
}

func (n *NoOpCache) Exists(ctx context.Context, keys ...string) (int64, error) {
	return 0, nil
}

func (n *NoOpCache) Expire(ctx context.Context, key string, expiration time.Duration) error {
	return nil
}

func (n *NoOpCache) TTL(ctx context.Context, key string) (time.Duration, error) {
	return -1, nil
}

func (n *NoOpCache) SetMultiple(ctx context.Context, items map[string]interface{}, expiration time.Duration) error {
	return nil
}

func (n *NoOpCache) GetMultiple(ctx context.Context, keys []string) (map[string]interface{}, error) {
	return make(map[string]interface{}), nil
}

func (n *NoOpCache) Keys(ctx context.Context, pattern string) ([]string, error) {
	return []string{}, nil
}

func (n *NoOpCache) DeletePattern(ctx context.Context, pattern string) error {
	return nil
}

func (n *NoOpCache) Increment(ctx context.Context, key string, delta int64) (int64, error) {
	return 0, nil
}

func (n *NoOpCache) Decrement(ctx context.Context, key string, delta int64) (int64, error) {
	return 0, nil
}

func (n *NoOpCache) Ping(ctx context.Context) error {
	return nil
}

func (n *NoOpCache) Stats() map[string]interface{} {
	return map[string]interface{}{"enabled": false, "type": "noop"}
}

func (n *NoOpCache) WithNamespace(namespace string) Cache {
	return n
}
