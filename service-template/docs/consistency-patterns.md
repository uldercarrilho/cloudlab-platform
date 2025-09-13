# Data Consistency Patterns

This service template provides comprehensive data consistency patterns for distributed systems, including strong consistency, eventual consistency, event sourcing, and CQRS (Command Query Responsibility Segregation).

## Overview

The service template implements four key data consistency patterns:

1. **Strong Consistency** - ACID guarantees for critical operations
2. **Eventual Consistency** - Asynchronous propagation for scalable operations  
3. **Event Sourcing** - Complete audit trail and state reconstruction
4. **CQRS** - Separation of read and write operations for performance

## Architecture Components

### Core Components

- **TransactionCoordinator** - Manages distributed transactions using Two-Phase Commit (2PC)
- **UnitOfWork** - Coordinates multiple repository operations within a single transaction
- **EventStore** - Persistent storage for domain events with snapshots
- **CQRSCoordinator** - Manages command/query separation and read model synchronization
- **ReadModelSynchronizer** - Keeps read models eventually consistent with write models

### Database Integration

```go
// Database layers for different consistency models
PostgreSQL -> Strong consistency (ACID transactions)
Redis      -> Fast read models and caching  
ClickHouse -> Analytics and historical data
```

## Strong Consistency Patterns

### Two-Phase Commit (2PC) for Distributed Transactions

Use when you need ACID guarantees across multiple databases or services.

```go
package main

import (
    "context"
    "log"
    
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/repositories"
)

func demonstrateStrongConsistency(
    coordinator repositories.TransactionCoordinator,
) {
    ctx := context.Background()
    
    // Start distributed transaction across PostgreSQL and other databases
    dtx, err := coordinator.BeginDistributedTransaction(ctx, []string{"postgresql"})
    if err != nil {
        log.Fatalf("Failed to begin distributed transaction: %v", err)
    }
    
    // Perform multiple operations that must all succeed or all fail
    if err := performCriticalOperations(ctx, dtx); err != nil {
        // Rollback on any error
        if rbErr := coordinator.RollbackDistributedTransaction(ctx, dtx); rbErr != nil {
            log.Printf("Failed to rollback: %v", rbErr)
        }
        log.Fatalf("Operations failed: %v", err)
    }
    
    // Commit all operations atomically
    if err := coordinator.CommitDistributedTransaction(ctx, dtx); err != nil {
        log.Fatalf("Failed to commit: %v", err)
    }
    
    log.Println("All operations committed successfully")
}

func performCriticalOperations(ctx context.Context, dtx *repositories.DistributedTransaction) error {
    // Example: Transfer money between accounts
    // Both operations must succeed or both must fail
    
    // Operation 1: Debit from source account
    // Operation 2: Credit to destination account
    
    // These operations are performed within the distributed transaction
    // ensuring atomicity across the entire operation
    
    return nil
}
```

### Unit of Work Pattern

Use for coordinating multiple repository operations within a single database transaction.

```go
func demonstrateUnitOfWork(
    uowManager *repositories.UnitOfWorkManager,
    userRepo repositories.UserRepository,
) {
    ctx := context.Background()
    
    // Create multi-repository unit of work
    muow, err := uowManager.CreateMultiRepositoryUnitOfWork(userRepo)
    if err != nil {
        log.Fatalf("Failed to create unit of work: %v", err)
    }
    
    // Execute operations within a single transaction
    err = muow.ExecuteUserTransaction(ctx, func(ctx context.Context, userRepo repositories.UserRepository, tx pgx.Tx) error {
        // All operations within this function are in the same transaction
        
        // Create user
        user := &domain.User{
            ID:    uuid.New().String(),
            Email: "user@example.com",
            Name:  "John Doe",
        }
        
        if err := userRepo.Create(ctx, user); err != nil {
            return err // This will cause rollback
        }
        
        // Update user profile
        user.Profile = map[string]interface{}{
            "preferences": map[string]string{
                "theme": "dark",
            },
        }
        
        if err := userRepo.Update(ctx, user); err != nil {
            return err // This will cause rollback
        }
        
        // Both operations succeed or both are rolled back
        return nil
    })
    
    if err != nil {
        log.Fatalf("Transaction failed: %v", err)
    }
    
    log.Println("User operations completed successfully")
}
```

## Eventual Consistency Patterns

### CQRS with Read Model Synchronization

Use for scalable read operations with eventual consistency.

```go
func demonstrateEventualConsistency(
    cqrsCoordinator repositories.CQRSCoordinator,
) {
    ctx := context.Background()
    
    // Execute a command (write operation)
    command := &repositories.BaseCommand{
        Type: "CreateUser",
        Data: map[string]interface{}{
            "email": "user@example.com",
            "name":  "John Doe",
        },
    }
    
    result, err := cqrsCoordinator.ExecuteCommand(ctx, command)
    if err != nil {
        log.Fatalf("Command failed: %v", err)
    }
    
    log.Printf("Command executed: %+v", result)
    
    // The write operation is immediately consistent
    // Read models are updated asynchronously for eventual consistency
    
    // Execute a query (read operation) - may return eventually consistent data
    query := &repositories.BaseQuery{
        Type: "GetUserByEmail",
        Criteria: map[string]interface{}{
            "email": "user@example.com",
        },
    }
    
    queryResult, err := cqrsCoordinator.ExecuteQuery(ctx, query)
    if err != nil {
        log.Fatalf("Query failed: %v", err)
    }
    
    log.Printf("Query result: %+v", queryResult)
    
    // Manually trigger read model synchronization if needed
    if err := cqrsCoordinator.SyncReadModels(ctx); err != nil {
        log.Printf("Failed to sync read models: %v", err)
    }
}
```

### Cache-Based Eventual Consistency

Use for performance-critical read operations that can tolerate slightly stale data.

```go
func demonstrateCacheConsistency(
    cache cache.Cache,
    userRepo repositories.UserRepository,
) {
    ctx := context.Background()
    
    // Write operation - immediately consistent in database
    user := &domain.User{
        ID:    "user-123",
        Email: "user@example.com",
        Name:  "John Doe",
    }
    
    if err := userRepo.Create(ctx, user); err != nil {
        log.Fatalf("Failed to create user: %v", err)
    }
    
    // Cache the user data
    cacheKey := fmt.Sprintf("user:%s", user.ID)
    if err := cache.Set(ctx, cacheKey, user, 3600); err != nil { // 1 hour TTL
        log.Printf("Failed to cache user: %v", err)
    }
    
    // Read operation - may return cached (potentially stale) data
    var cachedUser domain.User
    if err := cache.Get(ctx, cacheKey, &cachedUser); err == nil {
        log.Printf("Retrieved from cache: %+v", cachedUser)
    } else {
        // Fallback to database if cache miss
        dbUser, err := userRepo.GetByID(ctx, user.ID)
        if err != nil {
            log.Fatalf("Failed to get user from database: %v", err)
        }
        
        // Update cache for future reads
        cache.Set(ctx, cacheKey, dbUser, 3600)
        
        log.Printf("Retrieved from database: %+v", dbUser)
    }
    
    // Cache invalidation after updates ensures eventual consistency
    if err := cache.Delete(ctx, cacheKey); err != nil {
        log.Printf("Failed to invalidate cache: %v", err)
    }
}
```

## Event Sourcing Pattern

### Complete Event History and State Reconstruction

Use when you need complete audit trail and ability to reconstruct state at any point.

```go
func demonstrateEventSourcing(
    eventStore repositories.EventStore,
) {
    ctx := context.Background()
    aggregateID := "user-123"
    
    // Store a series of events
    events := []repositories.DomainEvent{
        {
            ID:            uuid.New().String(),
            Type:          "UserCreated",
            AggregateID:   aggregateID,
            AggregateType: "User",
            Version:       1,
            Data: map[string]interface{}{
                "email": "user@example.com",
                "name":  "John Doe",
            },
            Metadata: map[string]interface{}{
                "source":    "user-service",
                "timestamp": time.Now(),
            },
            Timestamp: time.Now(),
        },
        {
            ID:            uuid.New().String(),
            Type:          "UserEmailChanged",
            AggregateID:   aggregateID,
            AggregateType: "User",
            Version:       2,
            Data: map[string]interface{}{
                "old_email": "user@example.com",
                "new_email": "john.doe@example.com",
            },
            Metadata: map[string]interface{}{
                "source": "user-service",
                "reason": "user-requested",
            },
            Timestamp: time.Now(),
        },
    }
    
    // Store events atomically
    if err := eventStore.StoreEvents(ctx, events); err != nil {
        log.Fatalf("Failed to store events: %v", err)
    }
    
    // Reconstruct state from events
    storedEvents, err := eventStore.Get(ctx, aggregateID, 0)
    if err != nil {
        log.Fatalf("Failed to get events: %v", err)
    }
    
    // Replay events to reconstruct current state
    user := reconstructUserFromEvents(storedEvents)
    log.Printf("Reconstructed user state: %+v", user)
    
    // Create snapshot for performance
    currentVersion, err := eventStore.GetAggregateVersion(ctx, aggregateID)
    if err != nil {
        log.Printf("Failed to get aggregate version: %v", err)
    }
    
    if err := eventStore.CreateSnapshot(ctx, aggregateID, currentVersion, user); err != nil {
        log.Printf("Failed to create snapshot: %v", err)
    }
    
    // Use snapshot + events for efficient state reconstruction
    snapshot, snapshotVersion, err := eventStore.GetLatestSnapshot(ctx, aggregateID)
    if err != nil {
        log.Printf("Failed to get snapshot: %v", err)
    }
    
    if snapshot != nil {
        // Start from snapshot and apply only events after snapshot version
        eventsAfterSnapshot, err := eventStore.Get(ctx, aggregateID, snapshotVersion+1)
        if err != nil {
            log.Printf("Failed to get events after snapshot: %v", err)
        }
        
        log.Printf("Using snapshot at version %d with %d additional events", 
            snapshotVersion, len(eventsAfterSnapshot))
    }
}

func reconstructUserFromEvents(events []repositories.DomainEvent) *domain.User {
    user := &domain.User{}
    
    for _, event := range events {
        switch event.Type {
        case "UserCreated":
            if data, ok := event.Data.(map[string]interface{}); ok {
                if email, ok := data["email"].(string); ok {
                    user.Email = email
                }
                if name, ok := data["name"].(string); ok {
                    user.Name = name
                }
            }
            
        case "UserEmailChanged":
            if data, ok := event.Data.(map[string]interface{}); ok {
                if newEmail, ok := data["new_email"].(string); ok {
                    user.Email = newEmail
                }
            }
        }
    }
    
    return user
}
```

## CQRS Pattern Implementation

### Complete Command and Query Separation

```go
func setupCQRSPattern(
    dbManager *database.Manager,
    cache cache.Cache,
    logger *logrus.Logger,
) {
    // Create event store
    eventStore := repositories.NewEventStore(dbManager, cache, logger)
    
    // Create CQRS coordinator
    cqrsCoordinator := repositories.NewCQRSCoordinator(dbManager, cache, eventStore, logger)
    
    // Create and register command handlers
    userRepo := repositories.NewUserRepository(dbManager)
    userCommandHandler := repositories.NewUserCommandHandler(userRepo, logger)
    
    if err := cqrsCoordinator.RegisterCommand("CreateUser", userCommandHandler); err != nil {
        log.Fatalf("Failed to register command handler: %v", err)
    }
    
    // Create and register query handlers  
    userQueryHandler := repositories.NewUserQueryHandler(userRepo, cache, logger)
    
    if err := cqrsCoordinator.RegisterQuery("GetUser", userQueryHandler); err != nil {
        log.Fatalf("Failed to register query handler: %v", err)
    }
    
    // Use the coordinator for all operations
    demonstrateEventualConsistency(cqrsCoordinator)
}
```

## Pattern Selection Guidelines

### When to Use Strong Consistency

- **Financial transactions** (payments, transfers)
- **Critical business operations** (order processing, inventory updates)
- **Security-sensitive operations** (authentication, authorization)
- **Regulatory compliance requirements**

```go
// Example: Financial transaction requiring strong consistency
func processPayment(coordinator repositories.TransactionCoordinator) error {
    ctx := context.Background()
    
    // Start distributed transaction
    dtx, err := coordinator.BeginDistributedTransaction(ctx, []string{"postgresql"})
    if err != nil {
        return err
    }
    
    // All operations must succeed atomically
    // - Debit source account
    // - Credit destination account  
    // - Update transaction logs
    // - Send notification
    
    return coordinator.CommitDistributedTransaction(ctx, dtx)
}
```

### When to Use Eventual Consistency

- **Analytics and reporting** (views can be slightly stale)
- **Social media feeds** (posts can appear with slight delay)
- **Search indexes** (updates can be asynchronous)
- **Caching layers** (performance over absolute consistency)

```go
// Example: Social media post with eventual consistency
func createPost(cqrsCoordinator repositories.CQRSCoordinator) {
    ctx := context.Background()
    
    // Command is immediately consistent
    command := &repositories.BaseCommand{
        Type: "CreatePost",
        Data: map[string]interface{}{
            "user_id": "user-123",
            "content": "Hello, world!",
        },
    }
    
    cqrsCoordinator.ExecuteCommand(ctx, command)
    
    // Read models (feeds, search indexes) updated asynchronously
    // Users may not see the post immediately in their feeds
}
```

### When to Use Event Sourcing

- **Audit trail requirements** (banking, healthcare)
- **Complex business workflows** (order processing, approval chains)
- **Time-travel capabilities** (debugging, compliance reporting)
- **Event-driven architectures** (microservices communication)

```go
// Example: Order processing with complete audit trail
func processOrder(eventStore repositories.EventStore) error {
    ctx := context.Background()
    orderID := "order-123"
    
    events := []repositories.DomainEvent{
        createEvent("OrderCreated", orderID, orderData),
        createEvent("PaymentProcessed", orderID, paymentData),
        createEvent("InventoryReserved", orderID, inventoryData),
        createEvent("ShippingScheduled", orderID, shippingData),
    }
    
    // Store complete event history
    return eventStore.StoreEvents(ctx, events)
}
```

### When to Use CQRS

- **Read-heavy applications** (content management, e-commerce catalogs)
- **Complex reporting requirements** (analytics, dashboards)
- **Different scaling needs** for reads vs writes
- **Multiple read model optimizations** (search, caching, denormalization)

```go
// Example: E-commerce product catalog with CQRS
func setupProductCatalog(cqrsCoordinator repositories.CQRSCoordinator) {
    // Write model: Normalized product data with strong consistency
    // Read models: 
    //   - Search index for fast text search
    //   - Cached denormalized views for product pages
    //   - Analytics aggregations for recommendations
    
    // Commands modify the write model
    command := &repositories.BaseCommand{
        Type: "UpdateProduct",
        Data: productData,
    }
    
    cqrsCoordinator.ExecuteCommand(ctx, command)
    
    // Queries use optimized read models
    query := &repositories.BaseQuery{
        Type: "SearchProducts",
        Criteria: searchCriteria,
    }
    
    cqrsCoordinator.ExecuteQuery(ctx, query)
}
```

## Performance Considerations

### Transaction Coordination Overhead

- **2PC has network overhead** - use for critical operations only
- **Consider timeout configurations** for distributed transactions
- **Implement circuit breakers** for external service failures

### Event Store Performance

- **Use snapshots** for aggregates with many events
- **Partition events** by aggregate type or date
- **Consider event archival** for old events

### Read Model Synchronization

- **Batch updates** for better performance
- **Use message queues** for reliable event propagation  
- **Monitor sync lag** and adjust based on requirements

## Monitoring and Observability

### Key Metrics to Track

```go
// Transaction metrics
- Active distributed transactions
- Transaction success/failure rates
- Transaction duration
- Rollback frequency

// Event store metrics  
- Events per second
- Event storage size
- Snapshot creation frequency
- Query performance

// CQRS metrics
- Command/query execution times
- Read model sync lag
- Cache hit rates
- Error rates
```

### Health Checks

```go
func checkConsistencyPatterns(
    coordinator repositories.TransactionCoordinator,
    eventStore repositories.EventStore,
    cqrsCoordinator repositories.CQRSCoordinator,
) error {
    ctx := context.Background()
    
    // Check transaction coordinator health
    activeTransactions := coordinator.GetActiveTransactions()
    if len(activeTransactions) > 100 {
        return fmt.Errorf("too many active transactions: %d", len(activeTransactions))
    }
    
    // Check event store health
    stats, err := eventStore.GetStatistics(ctx)
    if err != nil {
        return fmt.Errorf("event store unhealthy: %w", err)
    }
    
    // Check CQRS coordinator health
    metrics := cqrsCoordinator.GetCommandMetrics()
    if metrics.Commands.Failed > metrics.Commands.Successful {
        return fmt.Errorf("high command failure rate")
    }
    
    return nil
}
```

## Best Practices

### 1. Pattern Composition

- **Combine patterns appropriately** - use strong consistency for writes, eventual consistency for reads
- **Layer patterns** - event sourcing + CQRS for complex domains
- **Gradual adoption** - start with simple patterns, add complexity as needed

### 2. Error Handling

- **Implement comprehensive rollback** logic for distributed transactions
- **Use dead letter queues** for failed event processing
- **Monitor and alert** on pattern-specific failures

### 3. Testing Strategies

- **Unit test** individual pattern implementations
- **Integration test** pattern interactions
- **Chaos test** failure scenarios and recovery
- **Performance test** under realistic load

### 4. Documentation and Monitoring

- **Document consistency guarantees** for each operation
- **Monitor pattern-specific metrics** 
- **Implement distributed tracing** for complex workflows
- **Create runbooks** for operational issues

This comprehensive set of consistency patterns provides a solid foundation for building reliable, scalable distributed systems with appropriate consistency guarantees for different use cases.
