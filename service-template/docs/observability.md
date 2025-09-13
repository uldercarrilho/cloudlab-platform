# Observability Guide

## 🎯 Overview

This document provides comprehensive guidance on using the observability features of the CloudLab service template, which includes:

- **Prometheus Metrics**: Application and infrastructure metrics collection
- **Distributed Tracing**: Request tracing with Jaeger and OpenTelemetry
- **Structured Logging**: Enhanced logging with correlation IDs and performance tracking
- **Performance Profiling**: Runtime profiling with Go's pprof package

## 📊 Prometheus Metrics

### Configuration

Enable metrics collection in your configuration:

```yaml
observability:
  metrics:
    enabled: true
    path: "/metrics"
    port: 0  # 0 = use same port as main server, or specify different port
    namespace: "cloudlab"
    subsystem: "service"
    labels:
      environment: "production"
      version: "1.0.0"
    http_metrics: true
    db_metrics: true
    kafka_metrics: true
    custom_metrics: true
```

Or using environment variables:

```bash
export SERVICE_OBSERVABILITY_METRICS_ENABLED=true
export SERVICE_OBSERVABILITY_METRICS_PATH=/metrics
export SERVICE_OBSERVABILITY_METRICS_NAMESPACE=cloudlab
```

### Available Metrics

#### HTTP Metrics
- `http_requests_total`: Total number of HTTP requests
- `http_request_duration_seconds`: Duration of HTTP requests
- `http_requests_in_flight`: Current number of requests in flight
- `http_response_size_bytes`: Size of HTTP responses

#### Database Metrics
- `db_connections_open`: Open database connections
- `db_connections_in_use`: Database connections in use
- `db_connections_idle`: Idle database connections
- `db_query_duration_seconds`: Database query duration
- `db_queries_total`: Total database queries
- `db_transactions_total`: Total database transactions

#### Kafka Metrics
- `kafka_messages_produced_total`: Total messages produced to Kafka
- `kafka_messages_consumed_total`: Total messages consumed from Kafka
- `kafka_message_size_bytes`: Size of Kafka messages
- `kafka_produce_errors_total`: Total Kafka produce errors
- `kafka_consume_errors_total`: Total Kafka consume errors
- `kafka_consumer_lag`: Current consumer lag

#### System Metrics
- `system_cpu_usage_percent`: CPU usage percentage
- `system_memory_usage_bytes`: Memory usage by type
- `system_goroutines_count`: Number of goroutines
- `system_gc_duration_seconds`: Garbage collection duration

### Custom Metrics

Register custom business metrics:

```go
import "github.com/prometheus/client_golang/prometheus"

// Create a custom counter
orderCounter := prometheus.NewCounterVec(
    prometheus.CounterOpts{
        Namespace: "cloudlab",
        Subsystem: "orders",
        Name:      "created_total",
        Help:      "Total number of orders created",
    },
    []string{"status", "payment_method"},
)

// Register with the observability manager
err := obsManager.Metrics.RegisterCustomMetric("order_counter", orderCounter)
if err != nil {
    log.Error("Failed to register custom metric:", err)
}

// Use the metric
orderCounter.WithLabelValues("completed", "credit_card").Inc()
```

### Accessing Metrics

- **Main Server**: `GET http://localhost:8080/metrics` (if `port: 0`)
- **Separate Port**: `GET http://localhost:9090/metrics` (if `port: 9090`)
- **Observability Endpoint**: `GET http://localhost:8080/observability/metrics`

## 🔍 Distributed Tracing

### Configuration

Enable tracing with Jaeger:

```yaml
observability:
  tracing:
    enabled: true
    service_name: "user-service"
    service_version: "1.2.3"
    environment: "production"
    jaeger_endpoint: "http://jaeger:14268/api/traces"
    sampling_rate: 0.1  # 10% sampling
    max_tag_length: 256
    http_tracing: true
    db_tracing: true
    kafka_tracing: true
```

### Usage Examples

#### Automatic HTTP Tracing

HTTP requests are automatically traced when `http_tracing` is enabled:

```go
// Incoming requests are automatically traced
func GetUserHandler(c *gin.Context) {
    // Trace context is automatically available
    ctx := c.Request.Context()
    
    // Add custom attributes
    obsManager.Tracing.AddSpanAttributes(ctx, 
        attribute.String("user_id", userID),
        attribute.Int("page_size", 20),
    )
}
```

#### Manual Span Creation

Create custom spans for business operations:

```go
func ProcessOrder(ctx context.Context, order *Order) error {
    // Create a new span
    ctx, span := obsManager.Tracing.StartSpan(ctx, "process_order")
    defer span.End()
    
    // Add attributes
    obsManager.Tracing.AddSpanAttributes(ctx,
        attribute.String("order_id", order.ID),
        attribute.String("customer_id", order.CustomerID),
        attribute.Float64("total_amount", order.Total),
    )
    
    // Add events
    obsManager.Tracing.AddSpanEvent(ctx, "validation_started")
    
    if err := validateOrder(ctx, order); err != nil {
        // Record errors
        obsManager.Tracing.RecordError(ctx, err,
            attribute.String("validation_step", "payment_method"),
        )
        return err
    }
    
    obsManager.Tracing.AddSpanEvent(ctx, "processing_completed")
    return nil
}
```

#### Database Operation Tracing

Database operations are automatically traced:

```go
func GetUser(ctx context.Context, userID string) (*User, error) {
    // Database operations are automatically traced
    ctx, span := obsManager.Tracing.TraceDBOperation(ctx, "postgresql", "SELECT", "users")
    defer span.End()
    
    user, err := repository.GetUserByID(ctx, userID)
    if err != nil {
        obsManager.Tracing.RecordError(ctx, err)
        return nil, err
    }
    
    return user, nil
}
```

#### Kafka Operation Tracing

Kafka operations are automatically traced:

```go
func PublishEvent(ctx context.Context, event *Event) error {
    ctx, span := obsManager.Tracing.TraceKafkaOperation(ctx, "produce", event.Topic, 0)
    defer span.End()
    
    err := kafkaProducer.Produce(ctx, event)
    if err != nil {
        obsManager.Tracing.RecordError(ctx, err)
        return err
    }
    
    return nil
}
```

### Trace Correlation

Get trace and span IDs for logging correlation:

```go
func HandleRequest(c *gin.Context) {
    ctx := c.Request.Context()
    
    traceID := obsManager.Tracing.GetTraceID(ctx)
    spanID := obsManager.Tracing.GetSpanID(ctx)
    
    logger := obsManager.Logging.FromContext(ctx)
    logger.WithFields(logrus.Fields{
        "trace_id": traceID,
        "span_id":  spanID,
    }).Info("Processing request")
}
```

## 📝 Structured Logging

### Configuration

Configure enhanced logging:

```yaml
observability:
  logging:
    correlation_id: true
    request_logging: true
    response_logging: false
    error_logging: true
    performance_log: true
    slow_query_log: true
    slow_query_ms: 500
    log_format: "json"  # json or text
    log_output: "stdout"  # stdout, file, or both
    log_file: "service.log"
```

### Usage Examples

#### Request Correlation

Requests automatically get correlation IDs:

```go
func GetUserHandler(c *gin.Context) {
    // Logger with correlation ID is automatically available
    logger := logging.GetLoggerFromGin(c)
    
    logger.Info("Processing get user request")
    
    // Or create from context
    ctx := c.Request.Context()
    contextLogger := obsManager.Logging.FromContext(ctx)
    contextLogger.WithField("user_id", userID).Info("User found")
}
```

#### Performance Logging

Log performance metrics for operations:

```go
func ProcessPayment(ctx context.Context, payment *Payment) error {
    start := time.Now()
    
    err := processPaymentInternal(payment)
    duration := time.Since(start)
    
    // Log the operation performance
    obsManager.Logging.LogBusinessOperation(ctx, 
        "process_payment", 
        duration, 
        err == nil,
        map[string]interface{}{
            "payment_id": payment.ID,
            "amount":     payment.Amount,
            "method":     payment.Method,
        },
    )
    
    return err
}
```

#### Database Logging

Database operations are automatically logged:

```go
func SaveUser(ctx context.Context, user *User) error {
    start := time.Now()
    
    err := repository.Save(ctx, user)
    duration := time.Since(start)
    
    // This is done automatically by the database integration
    obsManager.Logging.LogDBOperation(ctx, "postgresql", "INSERT", "users", duration, err)
    
    return err
}
```

#### Error Logging

Log errors with context:

```go
func HandleError(ctx context.Context, err error, component string) {
    obsManager.Logging.LogError(ctx, err, component, map[string]interface{}{
        "user_id":     getUserID(ctx),
        "request_id":  getRequestID(ctx),
        "stack_trace": getStackTrace(),
    })
}
```

## 🔬 Performance Profiling

### Configuration

Enable profiling endpoints:

```yaml
observability:
  profiling:
    enabled: true
    path: "/debug/pprof"
    port: 0  # 0 = use same port as main server
    cpu_profile: true
    mem_profile: true
    goroutine_profile: true
    mutex_profile: false
    block_profile: false
    tracing_profile: false
```

### Available Profiles

#### CPU Profiling
```bash
# 30-second CPU profile
curl "http://localhost:8080/debug/pprof/profile?seconds=30" > cpu.prof

# Analyze with go tool
go tool pprof cpu.prof
```

#### Memory Profiling
```bash
# Heap profile
curl "http://localhost:8080/debug/pprof/heap" > heap.prof

# Allocations profile
curl "http://localhost:8080/debug/pprof/allocs" > allocs.prof

# Analyze
go tool pprof heap.prof
```

#### Goroutine Profiling
```bash
# Goroutine profile
curl "http://localhost:8080/debug/pprof/goroutine" > goroutine.prof

# Analyze
go tool pprof goroutine.prof
```

#### Runtime Statistics
```bash
# Get runtime stats
curl "http://localhost:8080/debug/pprof/stats" | jq

# Force garbage collection
curl "http://localhost:8080/debug/pprof/gc"

# Runtime information  
curl "http://localhost:8080/debug/pprof/runtime" | jq
```

### Profiling Analysis

#### Web Interface
```bash
# Start web interface for CPU profile
go tool pprof -http=:8081 cpu.prof

# Start web interface for heap profile
go tool pprof -http=:8082 heap.prof
```

#### Command Line Analysis
```bash
# Top functions by CPU usage
go tool pprof -top cpu.prof

# Top functions by memory usage
go tool pprof -top heap.prof

# Interactive mode
go tool pprof cpu.prof
(pprof) top10
(pprof) list functionName
(pprof) web
```

## 🏥 Health Checks

### Configuration

Configure comprehensive health checks:

```yaml
observability:
  health_check:
    enabled: true
    path: "/health"
    detailed_response: false
    database_check: true
    redis_check: true
    clickhouse_check: true
    kafka_check: true
    disk_space_check: false
    memory_check: false
```

### Endpoints

#### Basic Health Check
```bash
curl "http://localhost:8080/observability/health"
```

Response:
```json
{
  "status": "ok",
  "timestamp": "2024-01-01T12:00:00Z"
}
```

#### Detailed Health Check
```bash
curl "http://localhost:8080/observability/health/detailed"
```

Response:
```json
{
  "status": "ok",
  "timestamp": "2024-01-01T12:00:00Z",
  "components": {
    "metrics": true,
    "tracing": true,
    "logging": true,
    "profiling": false
  },
  "system": {
    "goroutines": 45,
    "memory": {
      "heap_alloc": 4194304,
      "sys": 12582912
    },
    "go_version": "go1.25"
  },
  "trace_id": "abc123..."
}
```

## 📈 Monitoring Integration

### Prometheus Integration

Add the service to your Prometheus configuration:

```yaml
# prometheus.yml
scrape_configs:
  - job_name: 'cloudlab-service'
    static_configs:
      - targets: ['localhost:8080']
    metrics_path: '/metrics'
    scrape_interval: 30s
```

### Grafana Dashboard

Example queries for Grafana:

```promql
# Request rate
rate(cloudlab_service_http_requests_total[5m])

# Request duration (95th percentile)
histogram_quantile(0.95, rate(cloudlab_service_http_request_duration_seconds_bucket[5m]))

# Error rate
rate(cloudlab_service_http_requests_total{status=~"5.."}[5m]) / rate(cloudlab_service_http_requests_total[5m])

# Database connection pool
cloudlab_service_db_connections_open

# Memory usage
cloudlab_service_system_memory_usage_bytes{type="heap_alloc"}
```

### Jaeger Integration

Access the Jaeger UI at `http://localhost:16686` to view traces.

## 🚨 Alerting

### Prometheus Alerts

Example alert rules:

```yaml
# alerts.yml
groups:
  - name: cloudlab-service
    rules:
      - alert: HighErrorRate
        expr: rate(cloudlab_service_http_requests_total{status=~"5.."}[5m]) / rate(cloudlab_service_http_requests_total[5m]) > 0.05
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: High error rate detected
          
      - alert: HighResponseTime
        expr: histogram_quantile(0.95, rate(cloudlab_service_http_request_duration_seconds_bucket[5m])) > 2
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: High response time detected
          
      - alert: ServiceDown
        expr: up{job="cloudlab-service"} == 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: Service is down
```

## 🔧 Troubleshooting

### Common Issues

#### Metrics Not Appearing
1. Check if metrics are enabled: `SERVICE_OBSERVABILITY_METRICS_ENABLED=true`
2. Verify the metrics endpoint: `curl http://localhost:8080/metrics`
3. Check logs for initialization errors

#### Traces Not Showing in Jaeger
1. Verify Jaeger endpoint: `SERVICE_OBSERVABILITY_TRACING_JAEGER_ENDPOINT`
2. Check sampling rate: `SERVICE_OBSERVABILITY_TRACING_SAMPLING_RATE`
3. Ensure tracing is enabled: `SERVICE_OBSERVABILITY_TRACING_ENABLED=true`

#### High Memory Usage
1. Use memory profiling: `curl http://localhost:8080/debug/pprof/heap > heap.prof`
2. Analyze with: `go tool pprof -http=:8081 heap.prof`
3. Check for memory leaks in goroutines

#### Slow Performance
1. Use CPU profiling: `curl http://localhost:8080/debug/pprof/profile?seconds=30 > cpu.prof`
2. Analyze with: `go tool pprof -http=:8081 cpu.prof`
3. Check database query performance in logs

### Debug Mode

Enable detailed logging for troubleshooting:

```yaml
server:
  debug: true
  
log:
  level: debug

observability:
  logging:
    performance_log: true
    slow_query_log: true
    slow_query_ms: 100  # Lower threshold for debugging
```

## 📊 Best Practices

### Metrics
- Use appropriate metric types (counter, gauge, histogram, summary)
- Keep label cardinality low (< 10 values per label)
- Use consistent naming conventions
- Add business-relevant metrics, not just technical ones

### Tracing
- Use reasonable sampling rates (10% in production)
- Add meaningful span names and attributes
- Don't trace every small operation
- Propagate context correctly across service boundaries

### Logging
- Use structured logging (JSON format)
- Include correlation IDs in all log entries
- Log at appropriate levels (ERROR for errors, INFO for important events)
- Avoid logging sensitive information

### Profiling
- Enable profiling only when needed (performance impact)
- Use separate profiling port in production
- Regularly analyze profiles to identify bottlenecks
- Monitor memory usage trends

## 📚 Additional Resources

- [Prometheus Metrics Types](https://prometheus.io/docs/concepts/metric_types/)
- [OpenTelemetry Go SDK](https://opentelemetry.io/docs/instrumentation/go/)
- [Jaeger Tracing](https://www.jaegertracing.io/docs/)
- [Go pprof Profiling](https://golang.org/pkg/net/http/pprof/)
- [Structured Logging with Logrus](https://github.com/sirupsen/logrus)
