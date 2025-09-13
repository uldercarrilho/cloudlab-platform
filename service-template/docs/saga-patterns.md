# Saga Patterns Implementation

## Overview

This document describes the comprehensive saga patterns implementation in the CloudLab service template. The implementation provides choreography-based distributed transaction management with compensation logic, state persistence, and monitoring capabilities.

## Table of Contents

1. [What are Saga Patterns?](#what-are-saga-patterns)
2. [Architecture Overview](#architecture-overview)
3. [Implementation Components](#implementation-components)
4. [Choreography vs Orchestration](#choreography-vs-orchestration)
5. [Configuration](#configuration)
6. [Usage Examples](#usage-examples)
7. [Compensation Patterns](#compensation-patterns)
8. [State Management](#state-management)
9. [Monitoring and Debugging](#monitoring-and-debugging)
10. [Best Practices](#best-practices)
11. [Troubleshooting](#troubleshooting)

## What are Saga Patterns?

Saga patterns are a solution for managing distributed transactions across multiple microservices. Unlike traditional ACID transactions that work within a single database, sagas coordinate transactions across multiple services using a sequence of local transactions.

### Key Characteristics

- **Long-running transactions**: Can span multiple services and take significant time
- **Eventual consistency**: Services reach a consistent state over time
- **Compensation**: Failed operations are undone through compensating actions
- **Resilience**: Handle partial failures gracefully

### When to Use Sagas

✅ **Use sagas when:**
- You have distributed transactions across multiple services
- Traditional 2PC (two-phase commit) is not suitable due to performance/availability concerns
- You need to handle long-running business processes
- Services need to maintain local transaction boundaries

❌ **Don't use sagas when:**
- You can use local ACID transactions
- You need strong consistency guarantees
- The transaction is simple and fast
- The overhead of saga management exceeds the benefits

## Architecture Overview

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│  Saga           │    │  Choreography   │    │  Compensation   │
│  Coordinator    │◄──►│  Manager        │◄──►│  Manager        │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│  State          │    │  Kafka Event    │    │  Compensation   │
│  Manager        │    │  Streaming      │    │  Templates      │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│  PostgreSQL     │    │  Saga Events    │    │  Monitoring &   │
│  State Store    │    │  Topic          │    │  Alerting       │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## Implementation Components

### 1. Saga Coordinator (`internal/saga/coordinator.go`)

The central component that manages saga lifecycle:
- Initializes saga components
- Tracks active saga instances
- Handles saga lifecycle events
- Coordinates between different managers

```go
// Initialize saga coordinator
coordinator, err := saga.NewSagaCoordinator(
    dbManager,
    kafkaManager, 
    cache,
    config,
    logger,
)

// Start a new saga
instance, err := coordinator.StartSaga(ctx, sagaDefinition, initialData)
```

### 2. Choreography Manager (`internal/saga/choreography.go`)

Handles choreography-based saga execution:
- Manages event-driven coordination between services
- Processes saga events from Kafka
- Triggers next steps based on dependencies
- Handles step retries and failures

### 3. Compensation Manager (`internal/saga/compensation.go`)

Manages compensation logic for failed sagas:
- Executes compensation operations in reverse order
- Provides compensation templates for common patterns
- Handles partial compensation scenarios
- Tracks compensation execution status

### 4. State Manager (`internal/saga/state.go`)

Handles saga state persistence and retrieval:
- Stores saga instances in PostgreSQL and cache
- Manages saga definitions and templates
- Provides state querying capabilities
- Handles optimistic locking for concurrent access

### 5. Saga Monitor (`internal/saga/monitoring.go`)

Provides monitoring and debugging capabilities:
- Collects saga execution metrics
- Tracks events for debugging
- Generates alerts for issues
- Provides audit logging

## Choreography vs Orchestration

This implementation uses **choreography** over orchestration:

### Choreography (Implemented)
- Services coordinate by listening to and producing events
- No central coordinator service
- Each service knows what to do when receiving specific events
- Loose coupling between services
- Better fault tolerance and scalability

### Orchestration (Not Implemented)
- Central orchestrator service coordinates all steps
- Orchestrator calls services directly
- Services are passive participants
- Tighter coupling but simpler debugging
- Single point of failure

## Configuration

### Environment Variables

```bash
# Enable saga functionality
SERVICE_SAGA_ENABLED=true

# Event processing timeouts
SERVICE_SAGA_EVENT_TIMEOUT=30s
SERVICE_SAGA_RETRY_BACKOFF_INTERVAL=5s
SERVICE_SAGA_MAX_RETRIES=3

# State management
SERVICE_SAGA_STATE_STORAGE_TTL=24h
SERVICE_SAGA_CLEANUP_INTERVAL=1h
SERVICE_SAGA_PERSISTENCE_ENABLED=true

# Monitoring
SERVICE_SAGA_METRICS_ENABLED=true
SERVICE_SAGA_TRACING_ENABLED=true
SERVICE_SAGA_AUDIT_LOG_ENABLED=true

# Kafka topics
SERVICE_SAGA_EVENT_TOPIC=saga-events
SERVICE_SAGA_COMPENSATION_TOPIC=saga-compensations
SERVICE_SAGA_MONITORING_TOPIC=saga-monitoring
```

### Configuration Structure

```yaml
saga:
  enabled: true
  event_timeout: "30s"
  max_retries: 3
  retry_backoff_interval: "5s"
  state_storage_ttl: "24h"
  cleanup_interval: "1h"
  persistence_enabled: true
  metrics_enabled: true
  tracing_enabled: true
  audit_log_enabled: true
  saga_event_topic: "saga-events"
  compensation_topic: "saga-compensations"
  monitoring_topic: "saga-monitoring"
```

## Usage Examples

### 1. Define a Saga

```go
// Define an e-commerce order processing saga
orderSaga := &saga.SagaDefinition{
    ID:          "order-processing-v1",
    Name:        "order-processing",
    Description: "Process customer order with payment and inventory",
    Version:     "1.0",
    Timeout:     10 * time.Minute,
    MaxRetries:  3,
    Steps: []saga.SagaStep{
        {
            ID:                    "validate-order",
            Name:                  "Validate Order",
            ServiceName:           "order-service",
            Action:                "validate_order",
            EventType:             domain.EventTypeOrderCreated,
            Dependencies:          []string{},
            Timeout:               30 * time.Second,
            RetryPolicy: saga.RetryPolicy{
                MaxAttempts:  3,
                BackoffType:  saga.BackoffTypeExponential,
                InitialDelay: 1 * time.Second,
                MaxDelay:     10 * time.Second,
                Multiplier:   2.0,
            },
        },
        {
            ID:                    "reserve-inventory",
            Name:                  "Reserve Inventory",
            ServiceName:           "inventory-service",
            Action:                "reserve_items",
            CompensationAction:    "release_reservation",
            EventType:             domain.EventTypeInventoryReserved,
            CompensationEventType: &domain.EventTypeInventoryReleased,
            Dependencies:          []string{"validate-order"},
            Timeout:               15 * time.Second,
            RetryPolicy: saga.RetryPolicy{
                MaxAttempts:  3,
                BackoffType:  saga.BackoffTypeLinear,
                InitialDelay: 500 * time.Millisecond,
                MaxDelay:     5 * time.Second,
            },
        },
        {
            ID:                    "process-payment",
            Name:                  "Process Payment",
            ServiceName:           "payment-service", 
            Action:                "charge_payment",
            CompensationAction:    "refund_payment",
            EventType:             domain.EventTypePaymentSucceeded,
            CompensationEventType: &domain.EventTypePaymentRefunded,
            Dependencies:          []string{"reserve-inventory"},
            Timeout:               60 * time.Second,
            RetryPolicy: saga.RetryPolicy{
                MaxAttempts:  5,
                BackoffType:  saga.BackoffTypeExponential,
                InitialDelay: 2 * time.Second,
                MaxDelay:     30 * time.Second,
                Multiplier:   1.5,
            },
        },
        {
            ID:           "fulfill-order",
            Name:         "Fulfill Order",
            ServiceName:  "fulfillment-service",
            Action:       "create_shipment",
            EventType:    domain.EventTypeOrderShipped,
            Dependencies: []string{"process-payment"},
            Timeout:      30 * time.Second,
            RetryPolicy: saga.RetryPolicy{
                MaxAttempts:  3,
                BackoffType:  saga.BackoffTypeExponential,
                InitialDelay: 1 * time.Second,
                MaxDelay:     8 * time.Second,
                Multiplier:   2.0,
            },
        },
    },
}
```

### 2. Start a Saga

```go
// Initialize saga data
initialData := map[string]interface{}{
    "order_id":      "order-12345",
    "customer_id":   "customer-67890",
    "items": []map[string]interface{}{
        {
            "product_id": "product-001",
            "quantity":   2,
            "price":      29.99,
        },
        {
            "product_id": "product-002", 
            "quantity":   1,
            "price":      99.99,
        },
    },
    "payment_method": "credit_card",
    "total_amount":   159.97,
    "shipping_address": map[string]interface{}{
        "street":      "123 Main St",
        "city":        "Seattle",
        "state":       "WA",
        "postal_code": "98101",
        "country":     "US",
    },
}

// Start the saga
instance, err := coordinator.StartSaga(ctx, orderSaga, initialData)
if err != nil {
    log.Fatalf("Failed to start saga: %v", err)
}

log.Printf("Started saga: %s", instance.ID)
```

### 3. Handle Saga Events

```go
// Service handler for saga events
type OrderServiceHandler struct {
    orderRepo OrderRepository
    logger    *logrus.Logger
}

func (h *OrderServiceHandler) HandleSagaEvent(ctx context.Context, event *saga.SagaEvent) error {
    switch event.EventType {
    case saga.SagaEventTypeStepStarted:
        if event.Action == "validate_order" {
            return h.validateOrder(ctx, event)
        }
    case saga.SagaEventTypeStepFailed:
        return h.handleOrderValidationFailure(ctx, event)
    }
    return nil
}

func (h *OrderServiceHandler) validateOrder(ctx context.Context, event *saga.SagaEvent) error {
    // Extract order data from event
    var orderData struct {
        OrderID    string  `json:"order_id"`
        CustomerID string  `json:"customer_id"`
        Items      []Item  `json:"items"`
        Total      float64 `json:"total_amount"`
    }
    
    if err := json.Unmarshal(event.Data, &orderData); err != nil {
        return fmt.Errorf("failed to unmarshal order data: %w", err)
    }
    
    // Validate order logic
    if err := h.orderRepo.ValidateOrder(ctx, orderData.OrderID); err != nil {
        // Publish failure event
        return h.publishStepFailed(ctx, event.SagaID, event.StepID, err)
    }
    
    // Publish success event
    return h.publishStepCompleted(ctx, event.SagaID, event.StepID, map[string]interface{}{
        "validated_at": time.Now().UTC(),
        "order_status": "validated",
    })
}
```

## Compensation Patterns

### 1. Direct Compensation

Directly reverses the original operation:

```go
// Original: Create order
// Compensation: Cancel order
compensationTemplate := &saga.CompensationTemplate{
    ID:            "order-cancel-compensation",
    Name:          "Order Cancellation",
    OperationType: "order_creation",
    ServiceName:   "order-service", 
    Strategy:      saga.CompensationStrategyDirect,
    DataMapping: map[string]string{
        "order_id": "order_id",
        "reason":   "compensation_reason",
    },
}
```

### 2. Semantic Compensation

Achieves the same business effect through different means:

```go
// Original: Deduct loyalty points
// Compensation: Add loyalty points (different operation, same effect)
compensationTemplate := &saga.CompensationTemplate{
    ID:            "loyalty-points-compensation", 
    Name:          "Loyalty Points Restoration",
    OperationType: "loyalty_deduction",
    ServiceName:   "loyalty-service",
    Strategy:      saga.CompensationStrategySemantic,
    DataMapping: map[string]string{
        "customer_id": "customer_id",
        "points":      "deducted_points",
        "reason":      "compensation_reason", 
    },
}
```

### 3. Best-Effort Compensation

Compensates what can be compensated, continues with partial failures:

```go
compensationTemplate := &saga.CompensationTemplate{
    ID:            "inventory-release-compensation",
    Name:          "Inventory Release",
    OperationType: "inventory_reservation", 
    ServiceName:   "inventory-service",
    Strategy:      saga.CompensationStrategyBestEffort,
    PostConditions: []saga.CompensationCondition{
        {
            Field:       "inventory_status",
            Operator:    "eq",
            Value:       "available",
            ErrorOnFail: false, // Don't fail if condition not met
        },
    },
}
```

## State Management

### Saga Instance State

```go
type SagaInstance struct {
    ID           string                 `json:"id"`
    Definition   *SagaDefinition        `json:"definition"`
    State        SagaState              `json:"state"`        // started, running, completed, failed, etc.
    Data         map[string]interface{} `json:"data"`         // Saga execution data
    Steps        []SagaStepInstance     `json:"steps"`        // Step execution states
    CurrentStep  int                    `json:"current_step"` // Current step index
    StartedAt    time.Time              `json:"started_at"`
    UpdatedAt    time.Time              `json:"updated_at"`
    CompletedAt  *time.Time             `json:"completed_at,omitempty"`
    FailedAt     *time.Time             `json:"failed_at,omitempty"`
    Error        string                 `json:"error,omitempty"`
    RetryCount   int                    `json:"retry_count"`
    Metadata     map[string]interface{} `json:"metadata,omitempty"`
}
```

### Persistence

States are persisted to:
1. **PostgreSQL** - Primary persistent storage with ACID guarantees
2. **Redis Cache** - Fast access for active sagas
3. **Kafka** - Event streaming for real-time updates

### Querying Sagas

```go
// Get active sagas
activeSagas, err := stateManager.ListActiveSagas(ctx, limit, offset)

// Get saga by ID  
instance, err := stateManager.GetSagaInstance(ctx, sagaID)

// Get saga statistics
stats, err := stateManager.GetSagaStatistics(ctx)
```

## Monitoring and Debugging

### Metrics Collection

The saga monitor collects comprehensive metrics:

```go
type SagaMetrics struct {
    TotalSagas            int64              `json:"total_sagas"`
    ActiveSagas           int64              `json:"active_sagas"`
    CompletedSagas        int64              `json:"completed_sagas"` 
    FailedSagas           int64              `json:"failed_sagas"`
    CompensatedSagas      int64              `json:"compensated_sagas"`
    AverageCompletionTime time.Duration     `json:"average_completion_time"`
    SagasByType          map[string]int64   `json:"sagas_by_type"`
    FailureReasons       map[string]int64   `json:"failure_reasons"`
    LastUpdated          time.Time          `json:"last_updated"`
}
```

### Event Tracking

All saga events are tracked for debugging:

```go
// Record saga event
err := monitor.RecordSagaEvent(ctx, sagaID, saga.SagaEventTypeStepCompleted, 
    "Order validation completed", stepResult)

// Record step event with timing
err := monitor.RecordSagaStepEvent(ctx, sagaID, stepID, 
    saga.SagaEventTypeStepCompleted, duration, true, nil)
```

### Alerts

Built-in alert rules detect common issues:

- **High failure rate**: > 10% of sagas failing
- **Long-running sagas**: Average completion time > 5 minutes  
- **Stuck sagas**: Steps running > 30 minutes
- **High compensation rate**: > 5% of sagas requiring compensation

### Tracing

Get detailed trace for a saga:

```go
trace, err := monitor.GetSagaTrace(sagaID)
// Returns complete event timeline, audit logs, and alerts
```

### Dashboard Data

```go
dashboardData, err := monitor.GetDashboardData(ctx)
// Returns metrics, recent events, alerts, and audit logs
```

## Best Practices

### 1. Saga Design

✅ **Do:**
- Keep sagas as short as possible
- Design idempotent operations
- Use meaningful step IDs and names
- Plan compensation logic upfront
- Consider partial failure scenarios

❌ **Don't:**
- Create very long-running sagas (> 1 hour)
- Ignore compensation design
- Use sagas for simple operations
- Create deep step dependencies

### 2. Error Handling

```go
// Configure appropriate retry policies
retryPolicy := saga.RetryPolicy{
    MaxAttempts:  3,
    BackoffType:  saga.BackoffTypeExponential,
    InitialDelay: 1 * time.Second,
    MaxDelay:     10 * time.Second,
    Multiplier:   2.0,
    RetriableErrors: []string{
        "temporary_failure",
        "timeout",
        "service_unavailable",
    },
}
```

### 3. State Management

- Use optimistic locking for concurrent access
- Cache frequently accessed saga data
- Clean up completed sagas regularly
- Monitor storage growth

### 4. Monitoring

- Set up alerts for high failure rates
- Monitor saga duration trends
- Track compensation rates
- Use distributed tracing for debugging

## Troubleshooting

### Common Issues

#### 1. Saga Stuck in Running State

**Symptoms:** Saga shows as running but no progress
**Causes:** 
- Step failure not properly handled
- Event not published to Kafka
- Consumer not processing events

**Solutions:**
```go
// Check saga trace
trace, err := monitor.GetSagaTrace(sagaID)

// Check step states
for _, step := range instance.Steps {
    if step.State == saga.SagaStepStateRunning {
        // Investigate stuck step
    }
}

// Manually trigger step retry
if step.IsRetryable(retryPolicy) {
    coordinator.RetryStep(ctx, sagaID, stepID)
}
```

#### 2. High Failure Rate

**Symptoms:** Many sagas failing
**Causes:**
- Service unavailability
- Invalid data
- Resource constraints

**Solutions:**
- Check service health
- Validate saga input data
- Review retry policies
- Scale up resources

#### 3. Compensation Not Working

**Symptoms:** Failed sagas not compensating properly
**Causes:**
- Missing compensation logic
- Compensation service unavailable
- Data consistency issues

**Solutions:**
- Verify compensation templates
- Test compensation operations
- Check service dependencies
- Review compensation event handling

### Debugging Tools

#### 1. Saga Trace

```go
trace, err := monitor.GetSagaTrace(sagaID)
fmt.Printf("Saga %s: %d events, %d steps\n", 
    trace.SagaID, len(trace.Events), len(trace.AuditLogs))

// Analyze event timeline
for _, event := range trace.Events {
    fmt.Printf("%s: %s (%s)\n", 
        event.Timestamp, event.EventType, event.StepID)
}
```

#### 2. Health Checks

```go
// Check coordinator health
coordinatorHealth := coordinator.GetHealthStatus(ctx)

// Check component health  
stateHealth := stateManager.GetHealthStatus(ctx)
choreographyHealth := choreographer.GetHealthStatus()
compensationHealth := compensator.GetHealthStatus()
monitorHealth := monitor.GetHealthStatus()
```

#### 3. Event Analysis

```go
// Get recent events
recentEvents := eventTracker.GetRecentEvents(100)

// Filter by saga
sagaEvents := eventTracker.GetSagaEvents(sagaID)

// Analyze event patterns
eventCounts := make(map[saga.SagaEventType]int)
for _, event := range recentEvents {
    eventCounts[event.EventType]++
}
```

## Conclusion

This saga patterns implementation provides a robust foundation for managing distributed transactions in microservices architectures. It combines choreography-based coordination with comprehensive compensation, state management, and monitoring capabilities.

Key benefits:
- **Reliability**: Handles partial failures gracefully
- **Scalability**: Event-driven choreography scales well
- **Observability**: Comprehensive monitoring and debugging
- **Flexibility**: Configurable compensation strategies
- **Maintainability**: Clear separation of concerns

For questions or issues, refer to the troubleshooting section or examine the saga trace and monitoring data.
