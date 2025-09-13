# Service Template

Baseline Go microservice template for CloudLab. This template establishes a consistent project layout, build/deploy scripts, and configuration loader to bootstrap new services quickly.

## Structure

```
service-template/
├── cmd/
│   └── server/
│       └── main.go
├── internal/
│   ├── config/
│   │   └── config.go
│   ├── domain/
│   ├── handlers/
│   ├── middleware/
│   ├── repositories/
│   └── services/
├── pkg/
├── api/
│   ├── proto/
│   ├── rest/
│   └── graphql/
├── deployments/
│   ├── docker/
│   │   ├── Dockerfile
│   │   └── .dockerignore
│   └── k8s/
│       └── README.md
├── scripts/
│   ├── build.sh
│   ├── dev.sh
│   ├── lint.sh
│   ├── run.sh
│   └── test.sh
├── test/
├── tools/
├── Makefile
├── .gitignore
└── go.mod
```

## Prerequisites

- Go 1.25+
- Protocol Buffer compiler (`protoc`)
- gqlgen (for GraphQL code generation)

### Installing protoc

**Ubuntu/Debian:**
```bash
sudo apt update
sudo apt install -y protobuf-compiler
```

**macOS:**
```bash
brew install protobuf
```

**Windows:**
Download from [Protocol Buffers releases](https://github.com/protocolbuffers/protobuf/releases) or use:
```bash
choco install protoc
```

### Installing gqlgen

```bash
go install github.com/99designs/gqlgen/cmd/gqlgen@latest
```

## Quick start

```
make build
make run
```

## Configuration

- Default values are embedded; override via YAML or environment variables.
- Env vars use prefix `SERVICE_` and replace dots with underscores.
- Optional `.env` file is supported for local development via `gotenv`.
- You can set `SERVICE_CONFIG_FILE` to point to a specific YAML file path.

Examples:

```bash
export SERVICE_SERVER_PORT=9090
export SERVICE_LOG_LEVEL=debug
./bin/service-template
```

YAML file lookup order:

- `./config.yaml`
- `./configs/config.yaml`
- `../configs/config.yaml`

Hot-reload:

- If a config file is used, non-critical values like `log.level` are reloaded on change.

## gRPC Integration

- Enable and configure in YAML or env:

```yaml
grpc:
  enabled: true
  port: 50051
  reflection: true
```

Env equivalents:

```bash
export SERVICE_GRPC_ENABLED=true
export SERVICE_GRPC_PORT=50051
```

- Code generation for `.proto` files under `api/proto`:

```bash
make proto-tools   # one-time plugin install (requires protoc)
make proto-gen     # generates to internal/genproto
```

**Note:** `make proto-tools` installs Go plugins but requires `protoc` to be installed first (see Prerequisites above).

Register your services via the gRPC registrar hook in `cmd/server/main.go` (currently a no-op) when you add generated code.

## GraphQL Integration

The template includes comprehensive GraphQL support with the following features:

### Features
- **Schema-First Development**: Define your API schema in GraphQL SDL
- **Type Safety**: Generated Go types from GraphQL schema
- **Query Complexity Analysis**: Prevent expensive queries with configurable limits
- **Introspection**: Built-in schema introspection for development
- **GraphQL Playground**: Interactive query interface for testing
- **Real-time Subscriptions**: WebSocket-based subscriptions (placeholder implementation)
- **Error Handling**: Structured error responses with proper HTTP status codes
- **Context Integration**: Request context propagation for authentication and tracing

### Configuration

Enable GraphQL in your configuration:

```yaml
graphql:
  enabled: true
  path: "/graphql"
  playground:
    enabled: true
    path: "/playground"
  introspection: true
  complexity:
    enabled: true
    max_depth: 10
    max_cost: 1000
    default_cost: 1
```

Environment variables:
```bash
export SERVICE_GRAPHQL_ENABLED=true
export SERVICE_GRAPHQL_PATH=/graphql
export SERVICE_GRAPHQL_PLAYGROUND_ENABLED=true
```

### Code Generation

Generate GraphQL code from schema:

```bash
make graphql-tools   # one-time gqlgen install
make graphql-gen     # generates to internal/graphql
```

### Usage

1. Define your schema in `api/graphql/schema/schema.graphql`
2. Configure gqlgen in `api/graphql/gqlgen.yml`
3. Run `make graphql-gen` to generate resolvers
4. Implement your resolvers in `internal/graphql/`
5. Enable GraphQL in configuration and restart the service

Access the GraphQL playground at `/playground` (or configured path) for interactive testing.

For detailed GraphQL usage, see [GraphQL Documentation](docs/graphql.md).

## Redis Integration

The template includes comprehensive Redis integration for caching and session management.

### Features

- **Connection Management**: Robust connection pooling with health checks and statistics
- **Caching Interface**: Clean abstraction with namespace support and batch operations  
- **Session Management**: Complete session handling with security features and expiration
- **Health Monitoring**: Integrated health checks with connection pool statistics
- **No-Op Fallback**: Graceful degradation when Redis is unavailable

### Configuration

Enable Redis in your configuration:

```yaml
database:
  redis:
    enabled: true
    host: localhost
    port: 6379
    password: "your-password"
    pool_size: 10
    health_check: true
```

### Usage Examples

**Basic caching:**
```go
// Create cache with namespace
cache := cache.NewRedisCache(dbManager.Redis, logger).WithNamespace("users")

// Set with expiration
err := cache.Set(ctx, "profile:123", userProfile, time.Hour)

// Get value
var profile UserProfile
err := cache.Get(ctx, "profile:123", &profile)
```

**Session management:**
```go
// Create session manager
sessions := session.NewManager(cache, logger)

// Create user session
sess, err := sessions.Create(ctx, userID, clientIP, userAgent)

// Update session data
err = sessions.Update(ctx, sess.ID, map[string]interface{}{
    "permissions": []string{"read", "write"},
})
```

See [docs/redis.md](docs/redis.md) for complete documentation.

## ClickHouse Integration

The template includes comprehensive ClickHouse integration for high-performance analytics workloads.

### Features

- **HTTP Client**: Reliable HTTP-based ClickHouse client with connection pooling
- **Analytics Repository**: High-level analytics operations for event tracking and reporting
- **Health Monitoring**: Built-in connectivity monitoring and performance statistics
- **Batch Operations**: Optimized batch inserts for high-throughput analytics
- **Flexible Queries**: Support for complex analytical queries and aggregations
- **Graceful Degradation**: Service continues to function when ClickHouse is disabled

### Configuration

Enable ClickHouse in your configuration:

```yaml
database:
  clickhouse:
    enabled: true
    host: localhost
    port: 8123
    database: analytics
    username: default
    password: ""
    compression: lz4
```

### Usage Example

```go
// Record analytics events
event, _ := domain.CreateAnalyticsEvent(
    domain.EventPageView,
    "user-123",
    "session-456", 
    "/home",
    "Mozilla/5.0...",
    "192.168.1.1",
    map[string]interface{}{
        "source": "organic",
    },
)

err := analyticsRepo.RecordEvent(ctx, event)

// Query analytics data
topPages, err := analyticsRepo.GetTopPages(ctx, startTime, endTime, 10)
```

See [docs/clickhouse.md](docs/clickhouse.md) for complete documentation.

## Elasticsearch Integration

The template includes comprehensive Elasticsearch integration for advanced search functionality.

### Features

- **Connection Management**: Robust cluster connection with health checks and statistics
- **Document Indexing**: Full-text indexing with bulk operations and mapping support
- **Advanced Search**: Multi-field search with filters, sorting, highlighting, and aggregations
- **Index Management**: Dynamic index creation and management with custom mappings
- **Search Repository**: High-level search operations with domain model integration
- **Health Monitoring**: Integrated cluster health monitoring and performance statistics
- **Graceful Degradation**: Service continues to function when Elasticsearch is disabled

### Configuration

Enable Elasticsearch in your configuration:

```yaml
database:
  elasticsearch:
    enabled: true
    hosts:
      - "http://localhost:9200"
    username: "elastic"
    password: "your-password"
    index_prefix: "myapp"
    gzip: true
    health_check: true
```

### Usage Examples

**Document indexing:**
```go
// Index a document
doc := &domain.SearchDocument{
    ID:        "article-123",
    IndexName: "articles",
    Type:      domain.DocumentTypeArticle,
    Title:     "Introduction to Search",
    Content:   "Learn about search functionality...",
    Tags:      []string{"search", "elasticsearch"},
    Status:    domain.DocumentStatusPublished,
}

err := searchRepo.IndexDocument(ctx, doc)
```

**Advanced search:**
```go
// Build search query
query := &domain.SearchQuery{
    Query:      "search functionality",
    Types:      []domain.DocumentType{domain.DocumentTypeArticle},
    Status:     []domain.DocumentStatus{domain.DocumentStatusPublished},
    Categories: []string{"technology"},
    SortBy: []domain.SortField{
        {Field: "_score", Order: domain.SortOrderDesc},
    },
    Pagination: domain.Pagination{Offset: 0, Limit: 10},
    Highlight:  true,
}

result, err := searchRepo.SearchDocuments(ctx, query)

// Process results
for _, doc := range result.Documents {
    fmt.Printf("Found: %s (score: %.2f)\n", doc.Title, doc.Score)
}
```

**Bulk operations:**
```go
// Bulk index multiple documents
docs := []*domain.SearchDocument{doc1, doc2, doc3}
result, err := searchRepo.BulkIndexDocuments(ctx, docs)

fmt.Printf("Indexed %d documents, %d failed", 
           result.Successful, result.Failed)
```

See [docs/elasticsearch.md](docs/elasticsearch.md) for complete documentation.

## REST API Integration

The template includes a comprehensive REST API with the following features:

### Features
- **API Versioning**: Multiple versioning strategies (URL path, headers, Accept header)
- **Request Validation**: Comprehensive input validation with custom validators
- **Response Serialization**: Consistent JSON response formatting
- **Error Handling**: Standardized error responses with detailed information
- **Middleware**: Request ID, logging, recovery, and content type handling
- **OpenAPI Specification**: Complete OpenAPI 3.0 specification

### API Endpoints
- Health checks: `/healthz`, `/readyz`, `/startupz`
- API health: `/api/v1/health`
- Resource management: `/api/v1/resources` (CRUD operations)
- Admin endpoints: `/api/v1/admin/metrics`, `/api/v1/admin/config`

### Configuration
```yaml
api:
  versioning:
    enabled: true
    default_version: v1
    supported_versions: [v1, v2]
  validation:
    enabled: true
    custom_validators: true
  serialization:
    enabled: true
    include_metadata: true
```

### Environment Variables
```bash
SERVICE_API_VERSIONING_ENABLED=true
SERVICE_API_VALIDATION_ENABLED=true
SERVICE_API_SERIALIZATION_ENABLED=true
```

### Usage Examples
```bash
# Health check
curl http://localhost:8080/healthz

# List resources
curl http://localhost:8080/api/v1/resources

# Create resource
curl -X POST http://localhost:8080/api/v1/resources \
  -H "Content-Type: application/json" \
  -d '{"name": "Test Resource", "description": "Test description"}'
```

For detailed API documentation, see [docs/rest-api.md](docs/rest-api.md) and [docs/api-versioning.md](docs/api-versioning.md).

## Observability

The template includes comprehensive observability features for production-ready monitoring, tracing, logging, and profiling.

### Features

- **Prometheus Metrics**: Application and infrastructure metrics collection with custom metrics support
- **Distributed Tracing**: Request tracing with Jaeger and OpenTelemetry integration
- **Structured Logging**: Enhanced logging with correlation IDs, performance tracking, and multiple output formats  
- **Performance Profiling**: Runtime profiling with Go's pprof package
- **Health Checks**: Comprehensive health monitoring for all service components
- **Observability Endpoints**: Dedicated endpoints for metrics, health, and service information

### Configuration

Enable observability features in your configuration:

```yaml
observability:
  # Prometheus Metrics
  metrics:
    enabled: true
    path: "/metrics"
    namespace: "cloudlab"
    subsystem: "service"
    http_metrics: true
    db_metrics: true
    kafka_metrics: true
  
  # Distributed Tracing
  tracing:
    enabled: true
    service_name: "user-service"
    jaeger_endpoint: "http://localhost:14268/api/traces"
    sampling_rate: 0.1
    http_tracing: true
    db_tracing: true
  
  # Enhanced Logging
  logging:
    correlation_id: true
    request_logging: true
    performance_log: true
    log_format: "json"
    
  # Performance Profiling
  profiling:
    enabled: true
    path: "/debug/pprof"
    cpu_profile: true
    mem_profile: true
    
  # Health Checks
  health_check:
    enabled: true
    path: "/health"
    database_check: true
```

### Usage Examples

**Custom Metrics:**
```go
// Register custom business metric
orderCounter := prometheus.NewCounterVec(
    prometheus.CounterOpts{
        Namespace: "cloudlab",
        Subsystem: "orders", 
        Name:      "created_total",
        Help:      "Total orders created",
    },
    []string{"status"},
)
obsManager.Metrics.RegisterCustomMetric("order_counter", orderCounter)

// Use the metric
orderCounter.WithLabelValues("completed").Inc()
```

**Distributed Tracing:**
```go
// Create custom spans
ctx, span := obsManager.Tracing.StartSpan(ctx, "process_payment")
defer span.End()

// Add attributes
obsManager.Tracing.AddSpanAttributes(ctx,
    attribute.String("payment_id", paymentID),
    attribute.Float64("amount", amount),
)
```

**Enhanced Logging:**
```go
// Logger with correlation ID and tracing
logger := obsManager.Logging.FromContext(ctx)
logger.WithField("user_id", userID).Info("Processing request")

// Performance logging
obsManager.Logging.LogBusinessOperation(ctx, "process_order", duration, success, metadata)
```

### Monitoring Integration

**Prometheus Integration:**
- Metrics endpoint: `GET /observability/metrics` or `GET /metrics`
- Health endpoint: `GET /observability/health`
- Detailed health: `GET /observability/health/detailed`

**Jaeger Integration:**
- Traces automatically sent to configured Jaeger endpoint
- Trace correlation with logs via trace/span IDs
- HTTP, database, and Kafka operations automatically traced

**Performance Profiling:**
```bash
# CPU profiling
curl "http://localhost:8080/debug/pprof/profile?seconds=30" > cpu.prof
go tool pprof -http=:8081 cpu.prof

# Memory profiling  
curl "http://localhost:8080/debug/pprof/heap" > heap.prof
go tool pprof -http=:8082 heap.prof

# Runtime stats
curl "http://localhost:8080/debug/pprof/stats" | jq
```

### Environment Variables
```bash
# Enable observability
export SERVICE_OBSERVABILITY_METRICS_ENABLED=true
export SERVICE_OBSERVABILITY_TRACING_ENABLED=true
export SERVICE_OBSERVABILITY_TRACING_JAEGER_ENDPOINT=http://jaeger:14268/api/traces
export SERVICE_OBSERVABILITY_PROFILING_ENABLED=true

# Logging configuration  
export SERVICE_OBSERVABILITY_LOGGING_LOG_FORMAT=json
export SERVICE_OBSERVABILITY_LOGGING_PERFORMANCE_LOG=true
export SERVICE_OBSERVABILITY_LOGGING_CORRELATION_ID=true
```

For complete observability documentation, see [docs/observability.md](docs/observability.md).

## Documentation

- [Configuration Guide](docs/configuration.md)
- [REST API Documentation](docs/rest-api.md)
- [API Versioning Strategy](docs/api-versioning.md)
- [GraphQL Documentation](docs/graphql.md)
- [Redis Integration](docs/redis.md)
- [ClickHouse Analytics](docs/clickhouse.md)
- [Elasticsearch Search](docs/elasticsearch.md)
- [OpenAPI Specification](api/rest/openapi/v1/service.yaml)
