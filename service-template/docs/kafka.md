# Kafka Integration Guide

## Overview

This service template includes comprehensive Kafka integration for event-driven architecture patterns. It provides producer and consumer templates with advanced features like error handling, dead letter queues, retry mechanisms, and comprehensive monitoring.

## Table of Contents

- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [Producer Usage](#producer-usage)
- [Consumer Usage](#consumer-usage)
- [Event Schemas](#event-schemas)
- [Topic Management](#topic-management)
- [Dead Letter Queues](#dead-letter-queues)
- [Error Handling](#error-handling)
- [Monitoring & Health Checks](#monitoring--health-checks)
- [Security](#security)
- [Best Practices](#best-practices)
- [Troubleshooting](#troubleshooting)

## Quick Start

### 1. Enable Kafka

Update your configuration or environment variables:

```yaml
# config.yaml
kafka:
  enabled: true
  bootstrap_servers:
    - localhost:9092
```

Or set environment variable:
```bash
export SERVICE_KAFKA_ENABLED=true
export SERVICE_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

### 2. Basic Producer Example

```go
package main

import (
    "context"
    "log"
    "time"

    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/kafka"
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
)

func main() {
    // Load configuration
    cfg, err := config.Load()
    if err != nil {
        log.Fatal("Failed to load config:", err)
    }

    // Create Kafka manager
    manager, err := kafka.NewManager(&cfg.Kafka)
    if err != nil {
        log.Fatal("Failed to create Kafka manager:", err)
    }
    defer manager.Close()

    // Create producer
    producerConfig := &kafka.ProducerConfig{
        Topic:                "user-events",
        EnableDeadLetterQueue: true,
        DeadLetterTopic:      "user-events.dlq",
        MaxRetries:           3,
        RetryBackoff:         100 * time.Millisecond,
        EnableMetrics:        true,
        EnableLogging:        true,
    }

    producer, err := kafka.NewProducer(manager, producerConfig)
    if err != nil {
        log.Fatal("Failed to create producer:", err)
    }

    // Create and send event
    userCreatedData := domain.UserCreatedEvent{
        UserID:   "user-123",
        Email:    "user@example.com",
        Username: "user123",
    }

    result, err := producer.ProduceJSON(context.Background(), "user-123", userCreatedData)
    if err != nil {
        log.Fatal("Failed to produce message:", err)
    }

    log.Printf("Message sent: %+v", result)
}
```

### 3. Basic Consumer Example

```go
package main

import (
    "context"
    "log"
    "time"

    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/kafka"
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
)

// UserEventHandler implements kafka.MessageHandler
type UserEventHandler struct{}

func (h *UserEventHandler) HandleMessage(ctx context.Context, message *kafka.ConsumedMessage) error {
    log.Printf("Processing message: %s", string(message.Value))
    
    // Parse event based on headers or content
    var userEvent domain.UserCreatedEvent
    if err := json.Unmarshal(message.Value, &userEvent); err != nil {
        return fmt.Errorf("failed to parse user event: %w", err)
    }

    // Process the event
    log.Printf("User created: %s (%s)", userEvent.Username, userEvent.Email)
    
    return nil
}

func main() {
    // Load configuration
    cfg, err := config.Load()
    if err != nil {
        log.Fatal("Failed to load config:", err)
    }

    // Create Kafka manager
    manager, err := kafka.NewManager(&cfg.Kafka)
    if err != nil {
        log.Fatal("Failed to create Kafka manager:", err)
    }
    defer manager.Close()

    // Create consumer
    consumerConfig := &kafka.ConsumerConfig{
        Topic:                "user-events",
        GroupID:              "user-service",
        EnableDeadLetterQueue: true,
        DeadLetterTopic:      "user-events.dlq",
        MaxRetries:           3,
        RetryBackoff:         500 * time.Millisecond,
        MaxProcessingTime:    30 * time.Second,
        EnableMetrics:        true,
        EnableLogging:        true,
        WorkerCount:          2,
        AutoCommit:           true,
    }

    handler := &UserEventHandler{}
    consumer, err := kafka.NewConsumer(manager, consumerConfig, handler)
    if err != nil {
        log.Fatal("Failed to create consumer:", err)
    }
    defer consumer.Close()

    // Start consuming
    ctx := context.Background()
    if err := consumer.Start(ctx); err != nil {
        log.Fatal("Failed to start consumer:", err)
    }

    log.Println("Consumer started, press Ctrl+C to stop...")
    
    // Wait for interrupt signal
    // ... handle graceful shutdown
}
```

## Configuration

### Core Configuration

```yaml
kafka:
  enabled: true
  bootstrap_servers:
    - "localhost:9092"
  security_protocol: "PLAINTEXT"  # PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
  sasl_mechanism: ""              # PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, GSSAPI
  sasl_username: ""
  sasl_password: ""
  timeout: "10s"
  keep_alive: "30s"
  retry_backoff: "100ms"
  max_retry_backoff: "1s"
  health_check: true
```

### Producer Configuration

```yaml
kafka:
  producer:
    batch_size: 100                    # Messages per batch
    batch_timeout: "10ms"              # Max wait time for batch
    required_acks: 1                   # -1=all, 0=none, 1=leader
    max_message_bytes: 1048576         # 1MB max message size
    compression: "lz4"                 # none, gzip, snappy, lz4, zstd
    idempotent_writes: true            # Enable idempotent writes
    max_retries: 5                     # Producer retry attempts
    retry_backoff: "100ms"             # Retry delay
    write_timeout: "10s"               # Write operation timeout
    read_timeout: "10s"                # Read operation timeout
```

### Consumer Configuration

```yaml
kafka:
  consumer:
    group_id: "cloudlab-service"           # Consumer group ID
    auto_offset_reset: "earliest"          # earliest, latest, none
    enable_auto_commit: true               # Auto commit offsets
    auto_commit_interval: "1s"             # Commit interval
    session_timeout: "30s"                 # Session timeout
    heartbeat_interval: "3s"               # Heartbeat interval
    fetch_min_bytes: 1                     # Min bytes per fetch
    fetch_max_bytes: 1048576               # Max bytes per fetch
    fetch_max_wait: "500ms"                # Max wait for fetch
    max_processing_time: "30s"             # Max message processing time
    commit_retries: 3                      # Commit retry attempts
    partition_watch_interval: "5s"         # Partition rebalance check
```

### Topic Management

```yaml
kafka:
  topics:
    auto_create: false                     # Auto-create topics
    default_partitions: 3                  # Default partition count
    replication_factor: 1                  # Replication factor
    retention_ms: 604800000                # 7 days retention
    cleanup_policy: "delete"               # delete, compact, compact,delete
    compression_type: "lz4"                # Topic-level compression
    definitions:                           # Pre-defined topics
      - name: user-events
        partitions: 3
        replication_factor: 1
        configs:
          "retention.ms": "604800000"
          "cleanup.policy": "delete"
          "compression.type": "lz4"
```

## Producer Usage

### Basic Message Production

```go
// Create producer
producer, err := kafka.NewProducer(manager, &kafka.ProducerConfig{
    Topic:                "user-events",
    EnableDeadLetterQueue: true,
    DeadLetterTopic:      "user-events.dlq",
    MaxRetries:           3,
    RetryBackoff:         100 * time.Millisecond,
})

// Send message
message := kafka.Message{
    Key:   []byte("user-123"),
    Value: []byte(`{"event": "user_created", "user_id": "123"}`),
    Headers: map[string]string{
        "event-type": "user.created",
        "version":    "1.0",
    },
}

result, err := producer.ProduceMessage(context.Background(), message)
```

### JSON Message Production

```go
// Send JSON message
userData := domain.UserCreatedEvent{
    UserID:   "user-123",
    Email:    "user@example.com", 
    Username: "user123",
}

result, err := producer.ProduceJSON(context.Background(), "user-123", userData)
```

### Batch Production

```go
// Send multiple messages in batch
items := []interface{}{
    domain.UserCreatedEvent{UserID: "user-1", Email: "user1@example.com"},
    domain.UserCreatedEvent{UserID: "user-2", Email: "user2@example.com"},
    domain.UserCreatedEvent{UserID: "user-3", Email: "user3@example.com"},
}

results, err := producer.ProduceJSONBatch(context.Background(), items)
```

## Consumer Usage

### Message Handler Implementation

```go
type OrderEventHandler struct {
    orderService *OrderService
}

func (h *OrderEventHandler) HandleMessage(ctx context.Context, message *kafka.ConsumedMessage) error {
    // Extract event type from headers
    eventType := message.Headers["event-type"]
    
    switch eventType {
    case "order.created":
        var orderCreated domain.OrderCreatedEvent
        if err := json.Unmarshal(message.Value, &orderCreated); err != nil {
            return fmt.Errorf("failed to parse order created event: %w", err)
        }
        return h.handleOrderCreated(ctx, &orderCreated)
        
    case "order.cancelled":
        var orderCancelled domain.OrderStatusChangedEvent
        if err := json.Unmarshal(message.Value, &orderCancelled); err != nil {
            return fmt.Errorf("failed to parse order cancelled event: %w", err)
        }
        return h.handleOrderCancelled(ctx, &orderCancelled)
        
    default:
        log.Printf("Unknown event type: %s", eventType)
        return nil // Skip unknown events
    }
}

func (h *OrderEventHandler) handleOrderCreated(ctx context.Context, event *domain.OrderCreatedEvent) error {
    // Process order creation
    return h.orderService.ProcessOrderCreated(ctx, event)
}
```

### Consumer with Multiple Workers

```go
consumerConfig := &kafka.ConsumerConfig{
    Topic:             "order-events",
    GroupID:           "order-processor",
    WorkerCount:       5,                    // 5 concurrent workers
    MaxProcessingTime: 30 * time.Second,     // Timeout per message
    EnableMetrics:     true,
    EnableLogging:     true,
}

consumer, err := kafka.NewConsumer(manager, consumerConfig, handler)
```

### Manual Offset Management

```go
consumerConfig := &kafka.ConsumerConfig{
    Topic:      "critical-events",
    GroupID:    "critical-processor",
    AutoCommit: false,  // Disable auto-commit
}

consumer, err := kafka.NewConsumer(manager, consumerConfig, handler)

// Manual message consumption
message, err := consumer.ConsumeMessage(context.Background())
if err != nil {
    log.Printf("Failed to consume message: %v", err)
    return
}

// Process message
if err := processMessage(message); err != nil {
    log.Printf("Failed to process message: %v", err)
    // Don't commit on failure
    return
}

// Manually commit successful processing
if err := consumer.Commit(context.Background(), *message.Message); err != nil {
    log.Printf("Failed to commit offset: %v", err)
}
```

## Event Schemas

### Base Event Structure

All events follow the CloudEvents specification with additional metadata:

```go
type BaseEvent struct {
    ID            string                 `json:"id"`
    Type          EventType              `json:"type"`
    Version       string                 `json:"version"`
    Source        string                 `json:"source"`
    Subject       string                 `json:"subject,omitempty"`
    Timestamp     time.Time              `json:"timestamp"`
    CorrelationID string                 `json:"correlation_id,omitempty"`
    CausationID   string                 `json:"causation_id,omitempty"`
    UserID        string                 `json:"user_id,omitempty"`
    SessionID     string                 `json:"session_id,omitempty"`
    Metadata      map[string]interface{} `json:"metadata,omitempty"`
    Data          json.RawMessage        `json:"data"`
}
```

### Event Types

Pre-defined event types with recommended topic mappings:

| Event Type | Topic | Description |
|------------|-------|-------------|
| `user.created` | `user-events` | User registration |
| `user.updated` | `user-events` | User profile updates |
| `order.created` | `order-events` | New order placed |
| `order.completed` | `order-events` | Order fulfillment |
| `payment.succeeded` | `payment-events` | Successful payment |
| `inventory.updated` | `inventory-events` | Stock level changes |

### Creating Events

```go
// Create a user created event
userData := domain.UserCreatedEvent{
    UserID:   "user-123",
    Email:    "user@example.com",
    Username: "user123",
}

event, err := domain.NewBaseEvent(
    domain.EventTypeUserCreated,
    "user-service",
    userData,
)

// Set additional metadata
event.CorrelationID = "req-456"
event.UserID = "user-123"
event.Metadata = map[string]interface{}{
    "source_ip": "192.168.1.1",
    "user_agent": "Mozilla/5.0...",
}
```

## Topic Management

### Auto Topic Creation

Enable in configuration to automatically create topics:

```yaml
kafka:
  topics:
    auto_create: true
    default_partitions: 3
    replication_factor: 1
```

### Pre-defined Topics

Define topics in configuration for consistent setup:

```yaml
kafka:
  topics:
    definitions:
      - name: user-events
        partitions: 3
        replication_factor: 1
        configs:
          "retention.ms": "604800000"      # 7 days
          "cleanup.policy": "delete"
          "compression.type": "lz4"
          "max.message.bytes": "1048576"   # 1MB
```

### Topic Naming Conventions

Follow these conventions for consistency:

- **Event Topics**: `{domain}-events` (e.g., `user-events`, `order-events`)
- **Command Topics**: `{domain}-commands` (e.g., `payment-commands`)
- **Dead Letter Queues**: `{original-topic}.dlq` (e.g., `user-events.dlq`)

## Dead Letter Queues

### Configuration

```yaml
kafka:
  dead_letter_queue:
    enabled: true
    topic_suffix: ".dlq"
    max_retries: 3
    retry_backoff: "1s"
    timeout_backoff: "5s"
```

### Producer DLQ

Failed messages are automatically sent to DLQ with metadata:

```go
// DLQ message headers
headers := map[string]string{
    "dlq-original-topic":     "user-events",
    "dlq-error-message":      "Connection timeout",
    "dlq-retry-count":        "3",
    "dlq-timestamp":          "2023-12-01T10:30:00Z",
    "dlq-original-timestamp": "2023-12-01T10:29:45Z",
}
```

### Consumer DLQ

Failed message processing sends messages to DLQ with context:

```go
// Consumer DLQ metadata
headers := map[string]string{
    "dlq-original-topic":     "order-events",
    "dlq-original-partition": "2",
    "dlq-original-offset":    "12345",
    "dlq-consumer-group":     "order-processor",
    "dlq-error-message":      "Validation failed",
    "dlq-retry-count":        "3",
}
```

### DLQ Processing

Set up dedicated consumers for DLQ topics:

```go
dlqHandler := &DLQHandler{}
dlqConsumer, err := kafka.NewConsumer(manager, &kafka.ConsumerConfig{
    Topic:   "order-events.dlq",
    GroupID: "dlq-processor",
    // No DLQ for DLQ consumer to avoid infinite loops
    EnableDeadLetterQueue: false,
}, dlqHandler)
```

## Error Handling

### Producer Error Handling

```go
result, err := producer.ProduceMessage(ctx, message)
if err != nil {
    if result != nil {
        log.Printf("Failed after %d retries: %v", result.Retries, err)
        // Check if sent to DLQ
        if producer.dlqWriter != nil {
            log.Println("Message sent to dead letter queue")
        }
    }
    return fmt.Errorf("producer error: %w", err)
}
```

### Consumer Error Handling

```go
func (h *OrderHandler) HandleMessage(ctx context.Context, message *kafka.ConsumedMessage) error {
    // Transient errors - will be retried
    if isNetworkError(err) {
        return fmt.Errorf("network error, will retry: %w", err)
    }
    
    // Permanent errors - skip message, log error
    if isValidationError(err) {
        log.Printf("Validation error for message %s: %v", 
            string(message.Key), err)
        return nil // Return nil to skip retries
    }
    
    // Unknown errors - retry with exponential backoff
    return fmt.Errorf("processing error: %w", err)
}
```

### Circuit Breaker Pattern

```go
type CircuitBreakerHandler struct {
    handler kafka.MessageHandler
    breaker *CircuitBreaker
}

func (h *CircuitBreakerHandler) HandleMessage(ctx context.Context, message *kafka.ConsumedMessage) error {
    if h.breaker.IsOpen() {
        return fmt.Errorf("circuit breaker is open")
    }
    
    err := h.handler.HandleMessage(ctx, message)
    if err != nil {
        h.breaker.RecordFailure()
        return err
    }
    
    h.breaker.RecordSuccess()
    return nil
}
```

## Monitoring & Health Checks

### Kafka Manager Health Check

```go
health := manager.HealthCheck()
// Returns:
// {
//   "status": "healthy",
//   "connected": true,
//   "enabled": true,
//   "producers": 3,
//   "consumers": 2,
//   "topics_managed": 5,
//   "messages_produced": 12345,
//   "messages_consumed": 11234,
//   "errors": 12
// }
```

### Producer Statistics

```go
stats := producer.GetStats()
// Returns producer-specific metrics
```

### Consumer Statistics

```go
stats := consumer.GetStats()
// Returns:
// {
//   "topic": "user-events",
//   "group_id": "user-processor",
//   "running": true,
//   "worker_count": 3,
//   "auto_commit": true
// }
```

### Metrics Integration

The Kafka integration automatically updates manager statistics:

```go
// Update producer stats
manager.UpdateProducerStats()

// Update consumer stats  
manager.UpdateConsumerStats()

// Update error stats
manager.UpdateErrorStats(err)
```

## Security

### TLS Configuration

```yaml
kafka:
  tls:
    enabled: true
    certificate: "/path/to/client.crt"
    certificate_key: "/path/to/client.key"
    ca_certificate: "/path/to/ca.crt"
    skip_verify: false
    verify_hostname: true
    min_version: "1.2"
    max_version: "1.3"
```

### SASL Authentication

```yaml
kafka:
  security_protocol: "SASL_SSL"
  sasl_mechanism: "SCRAM-SHA-256"
  sasl_username: "your-username"
  sasl_password: "your-password"
```

### Environment Variable Security

Use environment variables for sensitive data:

```bash
export SERVICE_KAFKA_SASL_PASSWORD="secure-password"
export SERVICE_KAFKA_TLS_CERTIFICATE="/secure/path/client.crt"
```

## Best Practices

### Message Design

1. **Use structured events** with clear schemas
2. **Include correlation IDs** for tracing
3. **Add metadata** for debugging and routing
4. **Version your events** for schema evolution
5. **Keep messages idempotent**

### Topic Design

1. **Use semantic naming** (`user-events`, not `topic1`)
2. **Partition by business key** (user ID, order ID)
3. **Right-size partitions** (start with 3-6 partitions)
4. **Plan for growth** but avoid over-partitioning
5. **Use appropriate retention** based on business needs

### Producer Best Practices

1. **Use batching** for throughput
2. **Enable idempotent writes** for exactly-once semantics
3. **Configure appropriate acks** (1 for performance, -1 for durability)
4. **Handle backpressure** gracefully
5. **Use compression** for large messages

### Consumer Best Practices

1. **Process messages quickly** or async
2. **Handle duplicates** gracefully (idempotency)
3. **Use appropriate consumer groups**
4. **Monitor consumer lag**
5. **Implement graceful shutdown**

### Error Handling Best Practices

1. **Distinguish transient vs permanent errors**
2. **Use exponential backoff** for retries
3. **Implement dead letter queues**
4. **Add comprehensive logging**
5. **Monitor error rates**

## Troubleshooting

### Common Issues

#### Connection Failures

```
Error: failed to connect to Kafka: dial tcp 127.0.0.1:9092: connect: connection refused
```

**Solutions:**
1. Verify Kafka is running: `docker ps | grep kafka`
2. Check bootstrap servers configuration
3. Verify network connectivity
4. Check firewall settings

#### Authentication Errors

```
Error: failed to authenticate: SASL authentication failed
```

**Solutions:**
1. Verify credentials in configuration
2. Check SASL mechanism compatibility
3. Ensure user has proper permissions
4. Verify security protocol settings

#### Topic Creation Failures

```
Error: failed to create topics: Topic 'user-events' already exists
```

**Solutions:**
1. Check if topic already exists
2. Verify permissions for topic creation
3. Use conditional creation logic
4. Check cluster configuration

#### Consumer Lag

```
Warning: Consumer lag is 10000 messages behind
```

**Solutions:**
1. Increase consumer instances
2. Optimize message processing
3. Check for processing bottlenecks
4. Consider increasing partitions

### Debugging Tools

#### Enable Debug Logging

```yaml
log:
  level: debug
```

#### Check Manager Statistics

```go
stats := manager.GetStats()
log.Printf("Kafka stats: %+v", stats)
```

#### Monitor Health Checks

```go
health := manager.HealthCheck()
if health["status"] != "healthy" {
    log.Printf("Kafka unhealthy: %+v", health)
}
```

### Performance Tuning

#### Producer Tuning

```yaml
kafka:
  producer:
    batch_size: 1000          # Increase for higher throughput
    batch_timeout: "5ms"      # Reduce for lower latency
    compression: "lz4"        # Use compression for large messages
    max_retries: 10           # Increase for better reliability
```

#### Consumer Tuning

```yaml
kafka:
  consumer:
    fetch_max_bytes: 5242880     # 5MB - increase for throughput
    fetch_max_wait: "100ms"      # Reduce for lower latency
    session_timeout: "10s"       # Reduce for faster rebalancing
```

#### Topic Tuning

```yaml
configs:
  "batch.size": "163840"           # 160KB
  "linger.ms": "10"                # 10ms batching
  "buffer.memory": "33554432"      # 32MB buffer
  "compression.type": "lz4"        # LZ4 compression
```

## Migration Guide

### From Basic Kafka Client

1. Replace direct kafka-go usage with manager
2. Update message structures to use domain events
3. Add error handling and retry logic
4. Configure dead letter queues
5. Add monitoring and health checks

### From Other Messaging Systems

1. Map existing message types to domain events
2. Update topic naming conventions
3. Migrate consumer groups and partitioning logic
4. Add Kafka-specific configuration
5. Test message ordering and delivery guarantees

---

For more examples and advanced usage patterns, see the `internal/examples/` directory.
