# Redis Integration Guide

This document explains how to use the Redis integration for caching and sessions in the service template.

## Overview

The service template includes comprehensive Redis integration that provides:

- **Connection Management**: Robust Redis connection pooling with health checks
- **Caching Interface**: Clean abstraction for caching operations with namespace support
- **Session Management**: Complete session management with security features
- **Health Monitoring**: Integration with service health checks and statistics

## Configuration

### YAML Configuration

```yaml
database:
  redis:
    enabled: true
    host: localhost
    port: 6379
    password: "your-password"
    database: 0
    max_retries: 3
    min_retry_backoff: "8ms"
    max_retry_backoff: "512ms"
    dial_timeout: "5s"
    read_timeout: "3s"
    write_timeout: "3s"
    pool_size: 10
    min_idle_conns: 5
    max_idle_conns: 10
    conn_max_idle_time: "30m"
    conn_max_lifetime: "1h"
    health_check: true
    tls: false
```

### Environment Variables

All configuration options can be overridden with environment variables using the `SERVICE_DATABASE_REDIS_` prefix:

```bash
SERVICE_DATABASE_REDIS_ENABLED=true
SERVICE_DATABASE_REDIS_HOST=redis-server.example.com
SERVICE_DATABASE_REDIS_PASSWORD=production-secret
SERVICE_DATABASE_REDIS_POOL_SIZE=20
```

## Usage Examples

### Basic Cache Operations

```go
package main

import (
    "context"
    "time"
    
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
)

func example(dbManager *database.Manager) {
    // Create cache instance
    redisCache := cache.NewRedisCache(dbManager.Redis, logger)
    
    ctx := context.Background()
    
    // Set a value with expiration
    err := redisCache.Set(ctx, "user:123", map[string]string{
        "name": "John Doe",
        "email": "john@example.com",
    }, time.Hour)
    
    // Get the value
    var user map[string]string
    err = redisCache.Get(ctx, "user:123", &user)
    
    // Delete the value
    err = redisCache.Delete(ctx, "user:123")
}
```

### Namespaced Cache

```go
// Create cache with namespace for better organization
userCache := redisCache.WithNamespace("users")
productCache := redisCache.WithNamespace("products")

// Keys are automatically prefixed: users:profile:123
err := userCache.Set(ctx, "profile:123", userProfile, time.Hour)

// Keys are automatically prefixed: products:info:456  
err := productCache.Set(ctx, "info:456", productInfo, time.Hour)
```

### Session Management

```go
package main

import (
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/session"
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
)

func sessionExample(redisCache *cache.RedisCache) {
    // Create session manager
    sessionManager := session.NewManager(redisCache, logger).
        WithExpiration(24 * time.Hour)
    
    ctx := context.Background()
    
    // Create new session
    sess, err := sessionManager.Create(ctx, "user-123", "192.168.1.1", "Mozilla/5.0...")
    if err != nil {
        // Handle error
    }
    
    // Update session data
    err = sessionManager.Update(ctx, sess.ID, map[string]interface{}{
        "last_activity": time.Now(),
        "permissions": []string{"read", "write"},
    })
    
    // Get session
    sess, err = sessionManager.Get(ctx, sess.ID)
    
    // Refresh session (extend expiration)
    err = sessionManager.Refresh(ctx, sess.ID)
    
    // Delete session
    err = sessionManager.Delete(ctx, sess.ID)
}
```

### HTTP Session Middleware

```go
func setupSessionMiddleware(sessionManager *session.Manager) {
    middleware := session.NewSessionMiddleware(sessionManager, logger).
        WithCookieSettings(
            "session_id",    // cookie name
            ".example.com",  // domain
            "/",            // path
            "Strict",       // same site
            true,           // secure (HTTPS only)
            true,           // http only
        )
    
    // Use middleware in your HTTP handlers
    cookieSettings := middleware.CreateSessionCookie(sessionID)
    // Set cookie in HTTP response using your web framework
}
```

## Health Checks

Redis health is automatically integrated into the service health checks:

### Endpoints

- **Startup**: `/startupz` - Basic service readiness
- **Liveness**: `/healthz` - Service is running  
- **Readiness**: `/readyz` - Service can handle traffic (includes Redis checks)

### Health Response Example

```json
{
  "status": "ready",
  "checks": {
    "database": "disabled",
    "redis": "ok",
    "redis_connections": "total: 5",
    "redis_cache": "hit_ratio: 85.2%"
  },
  "timestamp": "2025-09-11T10:30:00Z",
  "uptime": "2h15m30s"
}
```

## Performance Considerations

### Connection Pooling

The Redis client uses connection pooling to optimize performance:

- **Pool Size**: Maximum number of socket connections (`pool_size`)
- **Idle Connections**: Minimum/maximum idle connections for quick reuse
- **Connection Lifetime**: Automatic connection recycling to prevent stale connections
- **Timeouts**: Configurable timeouts for connect, read, and write operations

### Caching Strategies

Choose appropriate caching strategies based on your use case:

1. **Cache-Aside**: Application manages cache manually
2. **Write-Through**: Write to cache and database simultaneously  
3. **Write-Behind**: Write to cache immediately, database asynchronously
4. **Refresh-Ahead**: Refresh cache before expiration

### Key Design Patterns

- Use consistent key naming conventions
- Implement appropriate expiration times
- Consider memory usage vs hit rates
- Use namespaces to organize keys logically
- Implement graceful degradation when Redis is unavailable

## Security

### Authentication

- Configure Redis password in production
- Use TLS encryption for network communication
- Restrict Redis network access to application servers only

### Session Security

- Use cryptographically secure session IDs (32+ bytes)
- Set appropriate cookie attributes (Secure, HttpOnly, SameSite)
- Implement session timeout and refresh mechanisms
- Consider IP address validation for sensitive applications

## Monitoring

### Metrics Available

- Connection pool statistics (hits, misses, timeouts)
- Cache hit/miss ratios
- Session counts and cleanup statistics
- Redis server memory usage and performance

### Logging

The Redis integration provides structured logging for:

- Connection establishment and failures
- Session creation, updates, and deletions  
- Cache operations and errors
- Health check results

## Troubleshooting

### Common Issues

1. **Connection Failures**
   - Check Redis server status and network connectivity
   - Verify authentication credentials
   - Check timeout configurations

2. **Performance Issues**  
   - Monitor connection pool utilization
   - Adjust pool size based on load
   - Check for network latency

3. **Memory Issues**
   - Monitor Redis memory usage
   - Implement appropriate key expiration
   - Consider data serialization efficiency

### Debug Mode

Enable debug logging to get detailed Redis operation logs:

```yaml
log:
  level: debug
```

This will show detailed Redis commands, connection events, and performance metrics.

## Migration from Other Cache Systems

If migrating from other caching solutions:

1. **Memcached**: Redis provides similar performance with additional features
2. **In-Memory Cache**: Provides persistence and clustering capabilities
3. **Database Cache**: Significantly better performance for read-heavy workloads

The cache interface abstraction makes it easy to switch between implementations or use a no-op cache for testing.
