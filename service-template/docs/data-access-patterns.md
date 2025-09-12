# Data Access Patterns Documentation

## Overview

This document describes the comprehensive data access patterns implemented in the service template. These patterns provide robust, scalable, and maintainable data access solutions for distributed systems.

## 📋 Table of Contents

1. [Repository Patterns](#repository-patterns)
2. [Unit of Work Pattern](#unit-of-work-pattern)
3. [Specification Pattern](#specification-pattern)
4. [Transaction Management](#transaction-management)
5. [Connection Pool Optimization](#connection-pool-optimization)
6. [CQRS Patterns](#cqrs-patterns)
7. [Multi-Database Coordination](#multi-database-coordination)
8. [Usage Examples](#usage-examples)

## 🏗️ Repository Patterns

### Base Repository

The `BaseRepository` provides common functionality for all repositories:

```go
type Repository interface {
    SetDB(db *pgxpool.Pool)
    Health(ctx context.Context) error
    GetName() string
    GetMetrics(ctx context.Context) (*RepositoryMetrics, error)
}
```

**Features:**
- Connection management
- Health checking
- Performance metrics tracking
- Repository identification

### Extended Repository Interfaces

#### Transactional Repository
```go
type TransactionalRepository interface {
    Repository
    WithTransaction(ctx context.Context, fn func(tx pgx.Tx) error) error
    BeginTx(ctx context.Context) (pgx.Tx, error)
}
```

#### Specification Repository
```go
type SpecificationRepository interface {
    Repository
    FindBySpecification(ctx context.Context, spec Specification, limit, offset int) (interface{}, error)
    CountBySpecification(ctx context.Context, spec Specification) (int64, error)
}
```

#### Cacheable Repository
```go
type CacheableRepository interface {
    Repository
    GetCached(ctx context.Context, key string, dest interface{}) error
    SetCache(ctx context.Context, key string, value interface{}, ttl int) error
    InvalidateCache(ctx context.Context, pattern string) error
    GetCacheStats(ctx context.Context) (*CacheStats, error)
}
```

## 🔄 Unit of Work Pattern

The Unit of Work pattern coordinates multiple repository operations within a single transaction.

### Key Components

1. **UnitOfWork Interface**: Manages transaction lifecycle
2. **Repository Registration**: Registers repositories for coordination
3. **Transaction Execution**: Executes operations within a single transaction
4. **Automatic Rollback**: Handles errors with automatic rollback

### Example Usage

```go
// Create unit of work
uow, err := NewUnitOfWork(dbManager, cacheManager, logger)
if err != nil {
    return err
}

// Register repositories
uow.RegisterRepository("user", userRepo)

// Execute coordinated operations
err = uow.Execute(ctx, func(ctx context.Context, tx pgx.Tx) error {
    // Multiple operations within single transaction
    user, err := userRepo.GetByID(ctx, userID)
    if err != nil {
        return err
    }
    
    user.Status = "active"
    return userRepo.Update(ctx, user)
})
```

### Multi-Repository Unit of Work

```go
muow, err := NewMultiRepositoryUnitOfWork(dbManager, cacheManager, userRepo, logger)
if err != nil {
    return err
}

err = muow.ExecuteUserTransaction(ctx, func(ctx context.Context, userRepo UserRepository, tx pgx.Tx) error {
    // Operations using user repository within transaction
    return nil
})
```

## 🔍 Specification Pattern

The Specification pattern enables complex query building with composable criteria.

### Core Interfaces

```go
type Specification interface {
    ToSQL() (string, []interface{}, error)
    And(other Specification) Specification
    Or(other Specification) Specification
    Not() Specification
}
```

### Specification Types

#### Field Specification
```go
// Single field criteria
spec := NewFieldSpecification("email", "=", "user@example.com")
```

#### Composite Specification
```go
// Multiple criteria combined
specs := []Specification{
    NewFieldSpecification("status", "=", "active"),
    NewFieldSpecification("email", "ILIKE", "%@company.com"),
}
composite := NewCompositeSpecification("AND", specs...)
```

#### Range Specification
```go
// Range queries
spec := NewRangeSpecification("created_at", startDate, endDate)
```

#### In Specification
```go
// IN clause queries
values := []interface{}{"active", "pending", "verified"}
spec := NewInSpecification("status", values)
```

### Pre-built Specifications

#### User Specifications
```go
userSpecs := NewUserSpecifications()

// Find active users with company email
activeCompanyUsers := userSpecs.Active().And(
    userSpecs.EmailDomain("@company.com"),
)

users, err := userRepo.FindBySpecification(ctx, activeCompanyUsers, 50, 0)
```

#### Search Specifications
```go
searchSpecs := NewSearchSpecifications()

// Find published articles by author
publishedByAuthor := searchSpecs.Published().And(
    searchSpecs.ByAuthor(authorID),
)

documents, err := searchRepo.FindBySpecification(ctx, publishedByAuthor, 20, 0)
```

### Specification Builder

```go
builder := NewSpecificationBuilder()
spec := builder.
    Add(userSpecs.Active()).
    Add(userSpecs.CreatedAfter("2023-01-01")).
    And()

users, err := userRepo.FindBySpecification(ctx, spec, 100, 0)
```

## 🔄 Transaction Management

### Distributed Transaction Coordinator

Manages distributed transactions across multiple databases using the Two-Phase Commit (2PC) protocol.

```go
coordinator := NewTransactionCoordinator(dbManager, cache, logger)

// Start distributed transaction
participants := []string{"postgresql", "redis"}
dtx, err := coordinator.BeginDistributedTransaction(ctx, participants)
if err != nil {
    return err
}

// Perform operations across multiple databases
// ...

// Commit all participants
err = coordinator.CommitDistributedTransaction(ctx, dtx)
```

### Transaction Features

- **Two-Phase Commit**: Ensures atomicity across multiple databases
- **Automatic Rollback**: Handles partial failures gracefully
- **Timeout Management**: Prevents hanging transactions
- **Health Monitoring**: Tracks transaction health and performance
- **Cleanup Routines**: Automatically cleans up expired transactions

## ⚡ Connection Pool Optimization

### Workload-Based Optimization

The connection pool optimizer provides recommendations based on workload patterns:

```go
optimizer := NewConnectionPoolOptimizer(dbManager, logger)

// Optimize for OLTP workload
err := optimizer.OptimizeForWorkload(ctx, WorkloadTypeOLTP)

// Get recommendations
recommendations, err := optimizer.GetOptimalPoolSize(WorkloadTypeOLTP)
```

### Workload Types

- **OLTP**: High concurrency, small transactions
- **OLAP**: Large analytical queries
- **Mixed**: Combination of transactional and analytical
- **Batch**: Large batch processing
- **Read Heavy**: Primarily read operations
- **Write Heavy**: Primarily write operations
- **Real Time**: Low-latency requirements

### Pool Health Monitoring

```go
healthReport, err := optimizer.MonitorPoolHealth(ctx)
if err != nil {
    return err
}

// Check overall health
if healthReport.Overall == HealthStatusCritical {
    // Handle critical health issues
}

// Review recommendations
for _, recommendation := range healthReport.Recommendations {
    log.Info("Pool recommendation: %s", recommendation)
}
```

### Auto-Tuning

```go
// Automatically adjust pool settings based on health metrics
err := optimizer.AutoTuneConnections(ctx)
```

## 📊 CQRS Patterns

Command Query Responsibility Segregation (CQRS) separates read and write operations for better scalability.

### CQRS Coordinator

```go
coordinator := NewCQRSCoordinator(writeDB, readCache, eventStore, logger)

// Register handlers
coordinator.RegisterCommand("create_user", userCommandHandler)
coordinator.RegisterQuery("get_user_by_email", userQueryHandler)
```

### Command Execution

```go
cmd := &BaseCommand{
    Type: "create_user",
    Data: map[string]interface{}{
        "email": "user@example.com",
        "name":  "John Doe",
    },
}

result, err := coordinator.ExecuteCommand(ctx, cmd)
if err != nil {
    return err
}

// Process domain events
for _, event := range result.Events {
    // Handle event
}
```

### Query Execution

```go
query := &BaseQuery{
    Type: "get_user_by_email",
    Criteria: map[string]interface{}{
        "email": "user@example.com",
    },
}

result, err := coordinator.ExecuteQuery(ctx, query)
```

### Read Model Synchronization

```go
// Manual synchronization
err := coordinator.SyncReadModels(ctx)

// Event-based synchronization happens automatically
// when commands are executed
```

## 🗄️ Multi-Database Coordination

The service template supports coordination across multiple database types:

### Supported Databases

1. **PostgreSQL**: Primary OLTP database
2. **Redis**: Caching and session storage
3. **ClickHouse**: OLAP analytics database
4. **Elasticsearch**: Search and indexing

### Database Manager

```go
dbManager, err := database.NewManager(cfg.Database, logger)
if err != nil {
    return err
}

// Access specific databases
if dbManager.PostgreSQL != nil {
    // PostgreSQL operations
}

if dbManager.Redis != nil {
    // Redis operations
}

if dbManager.ClickHouse != nil {
    // ClickHouse operations
}

if dbManager.Elasticsearch != nil {
    // Elasticsearch operations
}
```

### Cross-Database Operations

```go
// Unit of work across multiple repositories
uow, err := NewUnitOfWork(dbManager, cacheManager, logger)

// Register repositories from different databases
uow.RegisterRepository("user", postgresUserRepo)      // PostgreSQL
uow.RegisterRepository("search", elasticsearchRepo)   // Elasticsearch
uow.RegisterRepository("analytics", clickhouseRepo)   // ClickHouse
```

## 💻 Usage Examples

### Complete User Service Example

```go
func NewUserService(
    dbManager *database.Manager,
    cacheManager cache.Cache,
    logger *logrus.Logger,
) (*UserService, error) {
    // Create repositories
    userRepo := NewUserRepositoryWithCache(dbManager.PostgreSQL.Pool(), cacheManager, logger)
    
    // Create unit of work
    uowManager := NewUnitOfWorkManager(dbManager, cacheManager, logger)
    
    // Create connection pool optimizer
    optimizer := NewConnectionPoolOptimizer(dbManager, logger)
    
    // Create CQRS coordinator
    coordinator := NewCQRSCoordinator(dbManager, cacheManager, eventStore, logger)
    
    return &UserService{
        userRepo:    userRepo,
        uowManager:  uowManager,
        optimizer:   optimizer,
        coordinator: coordinator,
        logger:      logger,
    }, nil
}

func (s *UserService) CreateUserWithProfile(ctx context.Context, userData map[string]interface{}) error {
    // Use specifications for validation
    userSpecs := NewUserSpecifications()
    email := userData["email"].(string)
    
    // Check if user exists
    existingSpec := userSpecs.ByEmail(email)
    count, err := s.userRepo.CountBySpecification(ctx, existingSpec)
    if err != nil {
        return err
    }
    if count > 0 {
        return fmt.Errorf("user already exists")
    }
    
    // Use unit of work for transaction
    muow, err := s.uowManager.CreateMultiRepositoryUnitOfWork(s.userRepo)
    if err != nil {
        return err
    }
    
    return muow.ExecuteUserTransaction(ctx, func(ctx context.Context, userRepo UserRepository, tx pgx.Tx) error {
        // Create user within transaction
        user := &domain.User{
            ID:       uuid.New(),
            Email:    email,
            Name:     userData["name"].(string),
            Status:   domain.UserStatusActive,
            Profile:  userData["profile"],
            CreatedAt: time.Now(),
            UpdatedAt: time.Now(),
        }
        
        if err := userRepo.Create(ctx, user); err != nil {
            return err
        }
        
        // Cache the user
        cacheKey := fmt.Sprintf("user:id:%s", user.ID.String())
        if err := userRepo.SetCache(ctx, cacheKey, user, 300); err != nil {
            s.logger.WithError(err).Warning("Failed to cache user")
        }
        
        return nil
    })
}

func (s *UserService) SearchUsers(ctx context.Context, criteria map[string]interface{}) ([]*domain.User, error) {
    // Build specification
    builder := NewSpecificationBuilder()
    userSpecs := NewUserSpecifications()
    
    // Add criteria based on parameters
    if status, ok := criteria["status"]; ok {
        builder.Add(userSpecs.ByStatus(status.(string)))
    }
    
    if domain, ok := criteria["email_domain"]; ok {
        builder.Add(userSpecs.EmailDomain(domain.(string)))
    }
    
    if createdAfter, ok := criteria["created_after"]; ok {
        builder.Add(userSpecs.CreatedAfter(createdAfter.(string)))
    }
    
    spec := builder.And()
    
    // Execute specification query
    result, err := s.userRepo.FindBySpecification(ctx, spec, 50, 0)
    if err != nil {
        return nil, err
    }
    
    return result.([]*domain.User), nil
}

func (s *UserService) OptimizeConnections(ctx context.Context) error {
    // Monitor pool health
    healthReport, err := s.optimizer.MonitorPoolHealth(ctx)
    if err != nil {
        return err
    }
    
    // Log health status
    s.logger.WithFields(logrus.Fields{
        "overall_health": healthReport.Overall,
        "databases":      len(healthReport.Databases),
    }).Info("Connection pool health report")
    
    // Auto-tune if needed
    if healthReport.Overall != HealthStatusHealthy {
        return s.optimizer.AutoTuneConnections(ctx)
    }
    
    return nil
}
```

### CQRS Command and Query Example

```go
// Command handler
type CreateUserCommandHandler struct {
    userRepo UserRepository
    logger   *logrus.Logger
}

func (h *CreateUserCommandHandler) Handle(ctx context.Context, cmd Command) (*CommandResult, error) {
    userData := cmd.GetData().(map[string]interface{})
    
    user := &domain.User{
        ID:        uuid.New(),
        Email:     userData["email"].(string),
        Name:      userData["name"].(string),
        Status:    domain.UserStatusActive,
        CreatedAt: time.Now(),
        UpdatedAt: time.Now(),
    }
    
    if err := h.userRepo.Create(ctx, user); err != nil {
        return &CommandResult{
            CommandID: cmd.GetID(),
            Success:   false,
            Error:     err.Error(),
        }, err
    }
    
    return &CommandResult{
        CommandID: cmd.GetID(),
        Success:   true,
        Data:      user,
        Events: []DomainEvent{
            {
                ID:            uuid.New().String(),
                Type:          "UserCreated",
                AggregateID:   user.ID.String(),
                AggregateType: "User",
                Version:       1,
                Data:          user,
                Timestamp:     time.Now(),
            },
        },
    }, nil
}

// Query handler
type GetUserQueryHandler struct {
    userRepo UserRepository
    cache    cache.Cache
    logger   *logrus.Logger
}

func (h *GetUserQueryHandler) Handle(ctx context.Context, query Query) (*QueryResult, error) {
    criteria := query.GetCriteria().(map[string]interface{})
    email := criteria["email"].(string)
    
    // Try cache first
    cacheKey := fmt.Sprintf("user:email:%s", email)
    var user domain.User
    if err := h.cache.Get(ctx, cacheKey, &user); err == nil {
        return &QueryResult{
            QueryID: query.GetID(),
            Success: true,
            Data:    &user,
            Count:   1,
        }, nil
    }
    
    // Query database
    dbUser, err := h.userRepo.GetByEmail(ctx, email)
    if err != nil {
        return &QueryResult{
            QueryID: query.GetID(),
            Success: false,
            Error:   err.Error(),
        }, err
    }
    
    // Cache result
    h.cache.Set(ctx, cacheKey, dbUser, 5*time.Minute)
    
    return &QueryResult{
        QueryID: query.GetID(),
        Success: true,
        Data:    dbUser,
        Count:   1,
    }, nil
}
```

## 🔧 Configuration

### Database Configuration

All data access patterns are configured through the main configuration system:

```yaml
database:
  postgresql:
    enabled: true
    host: localhost
    port: 5432
    database: cloudlab
    username: cloudlab
    password: development
    max_open_conns: 25
    max_idle_conns: 5
    conn_max_lifetime: 1h
    
  redis:
    enabled: true
    host: localhost
    port: 6379
    password: development
    max_retries: 3
    
  clickhouse:
    enabled: true
    host: localhost
    port: 8123
    database: analytics
    max_open_conns: 10
    
  elasticsearch:
    enabled: true
    hosts: ["http://localhost:9200"]
    index_prefix: "cloudlab"
```

### Environment Variables

```bash
# Database connections
SERVICE_DATABASE_POSTGRESQL_HOST=localhost
SERVICE_DATABASE_POSTGRESQL_PORT=5432
SERVICE_DATABASE_REDIS_HOST=localhost
SERVICE_DATABASE_REDIS_PORT=6379

# Connection pool tuning
SERVICE_DATABASE_POSTGRESQL_MAX_OPEN_CONNS=50
SERVICE_DATABASE_POSTGRESQL_MAX_IDLE_CONNS=10
```

## 📈 Performance Considerations

### Connection Pool Sizing

- **OLTP Workloads**: 2-4x CPU cores for PostgreSQL
- **OLAP Workloads**: 0.5-1x CPU cores for PostgreSQL, 3x for ClickHouse
- **Redis**: 1.5x CPU cores (lightweight connections)

### Caching Strategy

- **User Data**: 5-15 minute TTL
- **Configuration**: 1-hour TTL
- **Search Results**: 30 seconds TTL
- **Analytics**: 5-30 minute TTL

### Query Optimization

- Use specifications for complex queries
- Implement proper indexing strategies
- Monitor query performance metrics
- Use connection pooling effectively

## 🚨 Error Handling

### Graceful Degradation

All patterns include graceful degradation:

```go
// Cache miss fallback
if err := cache.Get(ctx, key, &data); err != nil {
    // Fall back to database
    data, err = repo.GetFromDB(ctx, id)
    if err != nil {
        return err
    }
    
    // Try to cache for next time
    cache.Set(ctx, key, data, ttl)
}
```

### Error Recovery

- **Connection Failures**: Automatic retry with exponential backoff
- **Transaction Failures**: Automatic rollback and cleanup
- **Cache Failures**: Graceful fallback to primary data source
- **Distributed Transaction Failures**: Compensation actions

## 📊 Monitoring and Metrics

### Repository Metrics

- Query execution times
- Connection pool utilization
- Cache hit/miss ratios
- Error rates and types

### Health Monitoring

- Database connectivity
- Connection pool health
- Cache availability
- Query performance trends

### Alerting

- High error rates
- Connection pool exhaustion
- Query performance degradation
- Cache failure patterns

## 🎯 Best Practices

### Repository Design

1. **Interface Segregation**: Use specific interfaces for different capabilities
2. **Dependency Injection**: Accept dependencies through constructors
3. **Error Handling**: Provide meaningful error messages
4. **Logging**: Include structured logging for debugging

### Transaction Management

1. **Keep Transactions Short**: Minimize transaction duration
2. **Avoid Nested Transactions**: Use unit of work for coordination
3. **Handle Timeouts**: Set appropriate timeouts for operations
4. **Monitor Health**: Track transaction success/failure rates

### Caching

1. **Cache Invalidation**: Implement proper cache invalidation strategies
2. **TTL Management**: Use appropriate TTL values for different data types
3. **Cache Warming**: Pre-populate frequently accessed data
4. **Monitoring**: Track cache performance and hit rates

### Performance

1. **Connection Pooling**: Configure pools based on workload patterns
2. **Query Optimization**: Use indexes and efficient queries
3. **Batch Operations**: Use batch operations for bulk data changes
4. **Async Processing**: Use background processing for non-critical operations

## 🔍 Troubleshooting

### Common Issues

1. **Connection Pool Exhaustion**
   - Check max_connections configuration
   - Monitor active connections
   - Look for connection leaks

2. **High Cache Miss Rates**
   - Review TTL settings
   - Check cache key patterns
   - Monitor cache memory usage

3. **Slow Query Performance**
   - Analyze query execution plans
   - Check index usage
   - Review connection pool health

4. **Distributed Transaction Failures**
   - Check participant health
   - Review timeout configurations
   - Monitor transaction coordinator logs

### Debugging Tools

- **Connection Pool Stats**: Monitor active/idle connections
- **Query Metrics**: Track execution times and patterns  
- **Cache Statistics**: Monitor hit rates and evictions
- **Health Check Endpoints**: Verify component health

---

This comprehensive data access pattern implementation provides a solid foundation for building scalable, maintainable distributed systems. The patterns work together to provide robust data access capabilities while maintaining performance and reliability.
