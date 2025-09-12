# ClickHouse Integration Guide

## Overview

This service template includes comprehensive ClickHouse integration for high-performance analytics workloads. ClickHouse is used as an analytical database for processing large volumes of time-series data, event tracking, and real-time analytics.

## Architecture

### Connection Management
- **HTTP-based Client**: Uses ClickHouse HTTP interface for reliability and simplicity
- **Connection Pooling**: Efficient connection management with configurable limits
- **Health Checks**: Built-in connectivity monitoring and statistics
- **Graceful Degradation**: Service continues to function when ClickHouse is disabled

### Integration Points
- **Database Manager**: Coordinates ClickHouse alongside PostgreSQL and Redis
- **Health Endpoints**: Monitors ClickHouse connectivity and performance
- **Analytics Repository**: Provides high-level analytics operations
- **Configuration**: Environment-driven configuration with validation

## Configuration

### YAML Configuration (config.yaml)
```yaml
database:
  clickhouse:
    enabled: false                                          # Enable/disable ClickHouse
    host: ${SERVICE_DATABASE_CLICKHOUSE_HOST:-localhost}    # ClickHouse server host
    port: ${SERVICE_DATABASE_CLICKHOUSE_PORT:-8123}         # HTTP port (8123)
    database: ${SERVICE_DATABASE_CLICKHOUSE_DATABASE:-default}  # Database name
    username: ${SERVICE_DATABASE_CLICKHOUSE_USERNAME:-default}  # Username
    password: ${SERVICE_DATABASE_CLICKHOUSE_PASSWORD:-}         # Password (empty for default)
    secure: ${SERVICE_DATABASE_CLICKHOUSE_SECURE:-false}        # Use HTTPS
    skip_verify: ${SERVICE_DATABASE_CLICKHOUSE_SKIP_VERIFY:-true}  # Skip SSL verification
    compression: ${SERVICE_DATABASE_CLICKHOUSE_COMPRESSION:-lz4}   # Compression (lz4, zstd, gzip, none)
    max_open_conns: 25                                      # Max concurrent connections
    max_idle_conns: 5                                       # Max idle connections
    conn_max_lifetime: "1h"                                 # Connection lifetime
    dial_timeout: "10s"                                     # Connection timeout
    read_timeout: "30s"                                     # Query read timeout
    write_timeout: "30s"                                    # Query write timeout
    query_timeout: "60s"                                    # Query execution timeout
    health_check: true                                      # Enable health checks
```

### Environment Variables
```bash
# ClickHouse Configuration (for analytics)
SERVICE_DATABASE_CLICKHOUSE_ENABLED=false
SERVICE_DATABASE_CLICKHOUSE_HOST=localhost
SERVICE_DATABASE_CLICKHOUSE_PORT=8123
SERVICE_DATABASE_CLICKHOUSE_DATABASE=default
SERVICE_DATABASE_CLICKHOUSE_USERNAME=default
SERVICE_DATABASE_CLICKHOUSE_PASSWORD=
SERVICE_DATABASE_CLICKHOUSE_SECURE=false
SERVICE_DATABASE_CLICKHOUSE_SKIP_VERIFY=true
SERVICE_DATABASE_CLICKHOUSE_COMPRESSION=lz4
SERVICE_DATABASE_CLICKHOUSE_MAX_OPEN_CONNS=25
SERVICE_DATABASE_CLICKHOUSE_MAX_IDLE_CONNS=5
SERVICE_DATABASE_CLICKHOUSE_CONN_MAX_LIFETIME=1h
SERVICE_DATABASE_CLICKHOUSE_DIAL_TIMEOUT=10s
SERVICE_DATABASE_CLICKHOUSE_READ_TIMEOUT=30s
SERVICE_DATABASE_CLICKHOUSE_WRITE_TIMEOUT=30s
SERVICE_DATABASE_CLICKHOUSE_QUERY_TIMEOUT=60s
SERVICE_DATABASE_CLICKHOUSE_HEALTH_CHECK=true
```

## Usage Examples

### Basic Analytics Operations

#### Initialize Analytics Repository
```go
// In your service setup
dbManager := database.NewManager(cfg.Database, logger)
analyticsRepo := repositories.NewAnalyticsRepository(dbManager.ClickHouse, logger)

// Create analytics table
ctx := context.Background()
err := analyticsRepo.CreateAnalyticsTable(ctx)
if err != nil {
    logger.WithError(err).Error("Failed to create analytics table")
}
```

#### Record Single Event
```go
// Create an analytics event
event, err := domain.CreateAnalyticsEvent(
    domain.EventPageView,
    "user-123",
    "session-456",
    "/home",
    "Mozilla/5.0...",
    "192.168.1.1",
    map[string]interface{}{
        "source": "organic",
        "campaign": "spring-2024",
    },
)

// Record the event
err = analyticsRepo.RecordEvent(ctx, event)
if err != nil {
    logger.WithError(err).Error("Failed to record event")
}
```

#### Record Multiple Events (Batch)
```go
var events []*domain.AnalyticsEvent

// Add events to batch
for i := 0; i < 1000; i++ {
    event, _ := domain.CreateAnalyticsEvent(
        domain.EventClick,
        fmt.Sprintf("user-%d", i),
        fmt.Sprintf("session-%d", i),
        "/product/123",
        "Mozilla/5.0...",
        "192.168.1.1",
        map[string]interface{}{
            "button": "add-to-cart",
            "product_id": 123,
        },
    )
    events = append(events, event)
}

// Batch insert for performance
err = analyticsRepo.RecordEvents(ctx, events)
if err != nil {
    logger.WithError(err).Error("Failed to record batch events")
}
```

### Analytics Queries

#### Get Event Counts by Type
```go
startTime := time.Now().Add(-24 * time.Hour)
endTime := time.Now()

counts, err := analyticsRepo.GetEventCountsByType(ctx, startTime, endTime)
if err != nil {
    logger.WithError(err).Error("Failed to get event counts")
} else {
    for eventType, count := range counts {
        logger.Infof("%s: %d events", eventType, count)
    }
}
```

#### Get Top Pages
```go
topPages, err := analyticsRepo.GetTopPages(ctx, startTime, endTime, 10)
if err != nil {
    logger.WithError(err).Error("Failed to get top pages")
} else {
    for _, page := range topPages {
        logger.Infof("Page: %s, Views: %d, Users: %d", 
            page.PageURL, page.PageViews, page.UniqueUsers)
    }
}
```

#### Get Hourly Statistics
```go
hourlyStats, err := analyticsRepo.GetHourlyEventCounts(ctx, startTime, endTime)
if err != nil {
    logger.WithError(err).Error("Failed to get hourly stats")
} else {
    for _, stat := range hourlyStats {
        logger.Infof("Hour: %s, Events: %d, Users: %d", 
            stat.Hour.Format("2006-01-02 15:04"), stat.EventCount, stat.UniqueUsers)
    }
}
```

### Direct ClickHouse Operations

#### Execute DDL/DML Queries
```go
// Create a custom table
createTableQuery := `
    CREATE TABLE IF NOT EXISTS user_sessions (
        session_id String,
        user_id String,
        start_time DateTime64(3),
        end_time DateTime64(3),
        page_count UInt32
    ) ENGINE = MergeTree()
    ORDER BY (user_id, start_time)
    PARTITION BY toYYYYMM(start_time)
`

err = dbManager.ClickHouse.Execute(ctx, createTableQuery)
if err != nil {
    logger.WithError(err).Error("Failed to create table")
}
```

#### Execute SELECT Queries
```go
query := `
    SELECT 
        user_id,
        count(*) as session_count,
        avg(toUnixTimestamp(end_time) - toUnixTimestamp(start_time)) as avg_duration
    FROM user_sessions 
    WHERE start_time >= ? AND start_time < ?
    GROUP BY user_id
    ORDER BY session_count DESC
    LIMIT 10
`

result, err := dbManager.ClickHouse.Query(ctx, query)
if err != nil {
    logger.WithError(err).Error("Failed to execute query")
} else {
    for _, row := range result.Data {
        userID := row["user_id"].(string)
        sessionCount := row["session_count"].(float64)
        avgDuration := row["avg_duration"].(float64)
        
        logger.Infof("User %s: %d sessions, avg %.2f seconds", 
            userID, int64(sessionCount), avgDuration)
    }
}
```

#### Batch Insert with Custom Data
```go
columns := []string{"session_id", "user_id", "start_time", "end_time", "page_count"}
data := [][]interface{}{
    {"ses_001", "user_001", time.Now(), time.Now().Add(time.Hour), 15},
    {"ses_002", "user_002", time.Now(), time.Now().Add(time.Hour*2), 23},
    {"ses_003", "user_003", time.Now(), time.Now().Add(time.Hour/2), 8},
}

err = dbManager.ClickHouse.BatchInsert(ctx, "user_sessions", columns, data)
if err != nil {
    logger.WithError(err).Error("Failed to batch insert")
}
```

## Health Monitoring

### Health Check Integration
The ClickHouse integration automatically includes health checks in the service's health endpoints:

```bash
# Check overall service health (includes ClickHouse)
curl http://localhost:8080/health/readiness
```

Example response:
```json
{
  "status": "ready",
  "checks": {
    "database": "ok",
    "clickhouse_endpoint": "http://localhost:8123",
    "clickhouse_database": "default",
    "clickhouse_protocol": "http"
  },
  "timestamp": "2024-01-15T10:30:00Z",
  "uptime": "2h30m15s"
}
```

### Connection Statistics
```go
// Get ClickHouse connection statistics
stats := dbManager.ClickHouse.Stats()
logger.Infof("ClickHouse stats: %+v", stats)
```

## Best Practices

### Schema Design
1. **Use appropriate data types**: Use `DateTime64(3)` for timestamps with millisecond precision
2. **Partition by time**: Partition large tables by month/day for better performance
3. **Choose proper ORDER BY**: Order by the most commonly filtered columns
4. **Use TTL for data retention**: Automatically delete old data with TTL clauses

### Query Optimization
1. **Use LIMIT**: Always use LIMIT for large result sets
2. **Filter early**: Apply time-based filters to leverage partitioning
3. **Avoid SELECT ***: Select only needed columns
4. **Use batch operations**: Batch inserts for better performance

### Error Handling
1. **Graceful degradation**: Handle ClickHouse unavailability gracefully
2. **Timeout management**: Use appropriate timeouts for long-running queries
3. **Retry logic**: Implement exponential backoff for transient failures
4. **Monitoring**: Monitor query performance and error rates

### Performance Considerations
1. **Batch size**: Use batches of 1000-10000 rows for optimal insert performance
2. **Connection pooling**: Configure appropriate connection limits
3. **Compression**: Use LZ4 compression for network efficiency
4. **Query caching**: Cache frequently used query results

## Data Types and Schema Examples

### Analytics Events Table
```sql
CREATE TABLE analytics_events (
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
SETTINGS index_granularity = 8192;
```

### User Sessions Table
```sql
CREATE TABLE user_sessions (
    session_id String,
    user_id String,
    start_time DateTime64(3),
    end_time DateTime64(3),
    page_count UInt32,
    event_count UInt32,
    last_page_url String,
    user_agent String,
    ip_address String
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(start_time)
ORDER BY (user_id, start_time)
TTL start_time + INTERVAL 2 YEAR DELETE;
```

### Page Views Materialized View
```sql
CREATE MATERIALIZED VIEW page_views_hourly
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(hour)
ORDER BY (hour, page_url)
AS SELECT
    toStartOfHour(timestamp) as hour,
    page_url,
    count(*) as page_views,
    uniq(user_id) as unique_users
FROM analytics_events
WHERE event_type = 'page_view'
GROUP BY hour, page_url;
```

## Troubleshooting

### Common Issues

#### Connection Failures
```
Error: ClickHouse health check failed: connection refused
```
**Solution**: Verify ClickHouse server is running and accessible on the configured host/port.

#### Query Timeout
```
Error: query timeout after 60s
```
**Solution**: Increase `query_timeout` or optimize the query for better performance.

#### Authentication Errors
```
Error: query failed with status 401: authentication failed
```
**Solution**: Check username/password configuration and ClickHouse user permissions.

### Debugging
1. **Enable debug logging**: Set log level to `debug` to see detailed ClickHouse operations
2. **Monitor health endpoint**: Check `/health/readiness` for ClickHouse status
3. **Check ClickHouse logs**: Review ClickHouse server logs for detailed error information
4. **Verify network connectivity**: Test connection from application server to ClickHouse

## Migration Considerations

### From Other Analytics Systems
1. **Data migration**: Use ClickHouse's INSERT FROM SELECT for bulk migration
2. **Schema mapping**: Map existing schemas to ClickHouse-optimized designs
3. **Query translation**: Translate existing queries to ClickHouse SQL dialect
4. **Performance testing**: Validate performance improvements after migration

### Schema Evolution
1. **Adding columns**: Use ALTER TABLE ADD COLUMN (fast operation)
2. **Changing types**: May require data migration for complex changes
3. **Partitioning changes**: Consider recreating tables with new partitioning
4. **Index optimization**: Monitor query performance and adjust ORDER BY as needed

## Security Considerations

### Network Security
- Use HTTPS (secure: true) for production deployments
- Configure proper SSL certificates (skip_verify: false)
- Restrict network access to ClickHouse servers
- Use VPN or private networks for database communication

### Authentication & Authorization
- Use strong passwords for ClickHouse users
- Create dedicated service accounts with minimal privileges
- Regularly rotate database credentials
- Monitor access logs for suspicious activity

### Data Protection
- Encrypt sensitive data before storing in ClickHouse
- Use column-level encryption for PII data
- Implement proper data retention policies with TTL
- Regular backups and disaster recovery planning

---

## References

- [ClickHouse Documentation](https://clickhouse.com/docs/)
- [ClickHouse HTTP Interface](https://clickhouse.com/docs/en/interfaces/http/)
- [ClickHouse Data Types](https://clickhouse.com/docs/en/sql-reference/data-types/)
- [ClickHouse Query Language](https://clickhouse.com/docs/en/sql-reference/)
- [ClickHouse Performance](https://clickhouse.com/docs/en/operations/performance/)

This integration provides a solid foundation for analytics workloads while maintaining service reliability and performance.
