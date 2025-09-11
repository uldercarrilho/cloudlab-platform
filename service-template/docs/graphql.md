# GraphQL Integration Guide

This document provides comprehensive guidance on using the GraphQL integration in the CloudLab service template.

## Overview

The GraphQL integration provides a flexible, type-safe API layer that complements the existing REST and gRPC endpoints. It's designed for client applications that need to fetch exactly the data they require, reducing over-fetching and under-fetching issues common with REST APIs.

## Features

- **Schema-First Development**: Define your API schema in GraphQL SDL
- **Type Safety**: Generated Go types from GraphQL schema
- **Query Complexity Analysis**: Prevent expensive queries with configurable limits
- **Introspection**: Built-in schema introspection for development
- **GraphQL Playground**: Interactive query interface for testing
- **Real-time Subscriptions**: WebSocket-based subscriptions (placeholder implementation)
- **Error Handling**: Structured error responses with proper HTTP status codes
- **Context Integration**: Request context propagation for authentication and tracing

## Configuration

### Basic Configuration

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
  subscriptions:
    enabled: false
    path: "/subscriptions"
```

### Environment Variables

```bash
# Enable GraphQL
SERVICE_GRAPHQL_ENABLED=true

# Customize paths
SERVICE_GRAPHQL_PATH=/api/graphql
SERVICE_GRAPHQL_PLAYGROUND_PATH=/graphql-playground

# Configure complexity limits
SERVICE_GRAPHQL_COMPLEXITY_MAX_DEPTH=15
SERVICE_GRAPHQL_COMPLEXITY_MAX_COST=2000
```

## Schema Development

### Schema Definition

The GraphQL schema is defined in `api/graphql/schema/schema.graphql`. This file contains:

- **Types**: Domain objects and their fields
- **Queries**: Read operations
- **Mutations**: Write operations
- **Subscriptions**: Real-time updates
- **Scalars**: Custom scalar types (Time, UUID, JSON)

### Example Schema

```graphql
type User implements Node {
  id: UUID!
  email: String!
  name: String!
  status: UserStatus!
  profile: UserProfile
  createdAt: Time!
  updatedAt: Time!
}

type Query {
  user(id: UUID!): User
  users(
    first: Int
    after: String
    filter: UserFilter
    orderBy: UserOrderBy
  ): UserConnection!
}

type Mutation {
  createUser(input: CreateUserInput!): CreateUserPayload!
  updateUser(input: UpdateUserInput!): UpdateUserPayload!
}
```

### Code Generation

The template uses `gqlgen` for code generation. Configuration is in `api/graphql/gqlgen.yml`:

```yaml
schema:
  - api/graphql/schema/schema.graphql

exec:
  filename: internal/graphql/generated.go
  package: graphql

model:
  filename: internal/graphql/models_gen.go
  package: graphql

resolver:
  layout: follow-schema
  dir: internal/graphql
  package: graphql
```

To generate code:

```bash
# Install gqlgen
go install github.com/99designs/gqlgen/cmd/gqlgen@latest

# Generate code
gqlgen generate
```

## Resolver Implementation

### Basic Resolver Structure

```go
type Resolver struct {
    userService UserService
    logger      *logrus.Logger
}

func (r *Resolver) User(ctx context.Context, id uuid.UUID) (*domain.User, error) {
    r.logger.WithContext(ctx).WithField("user_id", id).Debug("Getting user")
    
    user, err := r.userService.GetUser(ctx, id)
    if err != nil {
        return nil, fmt.Errorf("failed to get user: %w", err)
    }
    
    return user, nil
}
```

### Error Handling

GraphQL resolvers should return structured errors:

```go
func (r *Resolver) CreateUser(ctx context.Context, input domain.CreateUserInput) (*domain.CreateUserPayload, error) {
    user, err := r.userService.CreateUser(ctx, &input)
    if err != nil {
        return &domain.CreateUserPayload{
            User: nil,
            Errors: []*domain.Error{
                {
                    Message: "Failed to create user",
                    Code:    "CREATE_USER_FAILED",
                },
            },
        }, nil
    }
    
    return &domain.CreateUserPayload{
        User:   user,
        Errors: []*domain.Error{},
    }, nil
}
```

### Context Usage

Use context for authentication, tracing, and request metadata:

```go
func (r *Resolver) Me(ctx context.Context) (*domain.User, error) {
    userID, ok := ctx.Value("user_id").(string)
    if !ok {
        return nil, fmt.Errorf("user not authenticated")
    }
    
    id, err := uuid.Parse(userID)
    if err != nil {
        return nil, fmt.Errorf("invalid user ID: %w", err)
    }
    
    return r.User(ctx, id)
}
```

## Query Examples

### Basic Queries

```graphql
# Get a single user
query GetUser($id: UUID!) {
  user(id: $id) {
    id
    email
    name
    status
    createdAt
  }
}

# Get users with pagination
query GetUsers($first: Int, $after: String) {
  users(first: $first, after: $after) {
    edges {
      node {
        id
        email
        name
        status
      }
      cursor
    }
    pageInfo {
      hasNextPage
      hasPreviousPage
      startCursor
      endCursor
    }
    totalCount
  }
}
```

### Filtered Queries

```graphql
query GetActiveUsers {
  users(
    filter: { status: ACTIVE }
    orderBy: { field: CREATED_AT, direction: DESC }
    first: 10
  ) {
    edges {
      node {
        id
        email
        name
        profile {
          firstName
          lastName
          avatar
        }
      }
    }
  }
}
```

### Mutations

```graphql
mutation CreateUser($input: CreateUserInput!) {
  createUser(input: $input) {
    user {
      id
      email
      name
      status
      createdAt
    }
    errors {
      message
      code
      field
    }
  }
}

mutation UpdateUser($input: UpdateUserInput!) {
  updateUser(input: $input) {
    user {
      id
      email
      name
      status
      updatedAt
    }
    errors {
      message
      code
    }
  }
}
```

## Best Practices

### Schema Design

1. **Use descriptive names**: Choose clear, self-documenting field and type names
2. **Implement Node interface**: Use the Node interface for consistent ID handling
3. **Use connections for lists**: Implement cursor-based pagination with connections
4. **Define input types**: Create separate input types for mutations
5. **Use enums for fixed values**: Define enums for status fields and similar constants

### Resolver Implementation

1. **Keep resolvers thin**: Delegate business logic to service layers
2. **Handle errors gracefully**: Return structured errors in payload types
3. **Use context**: Leverage context for authentication and tracing
4. **Log appropriately**: Add debug logging for troubleshooting
5. **Validate inputs**: Use validation middleware or manual validation

### Performance

1. **Implement DataLoader**: Use DataLoader pattern for N+1 query prevention
2. **Set complexity limits**: Configure appropriate complexity limits
3. **Use caching**: Implement caching for expensive operations
4. **Monitor query performance**: Track slow queries and optimize
5. **Limit query depth**: Prevent deeply nested queries

### Security

1. **Validate all inputs**: Sanitize and validate all user inputs
2. **Implement rate limiting**: Add rate limiting for GraphQL endpoints
3. **Use authentication**: Require authentication for sensitive operations
4. **Disable introspection in production**: Turn off introspection for production
5. **Audit queries**: Log and monitor GraphQL queries

## Testing

### Unit Testing Resolvers

```go
func TestUserResolver(t *testing.T) {
    mockUserService := &MockUserService{}
    resolver := NewResolver(mockUserService, logrus.New())
    
    ctx := context.Background()
    userID := uuid.New()
    
    expectedUser := &domain.User{
        ID:    userID,
        Email: "test@example.com",
        Name:  "Test User",
    }
    
    mockUserService.On("GetUser", ctx, userID).Return(expectedUser, nil)
    
    user, err := resolver.User(ctx, userID)
    
    assert.NoError(t, err)
    assert.Equal(t, expectedUser, user)
    mockUserService.AssertExpectations(t)
}
```

### Integration Testing

```go
func TestGraphQLIntegration(t *testing.T) {
    // Setup test server
    server := setupTestServer()
    defer server.Close()
    
    // Test query
    query := `
        query GetUser($id: UUID!) {
            user(id: $id) {
                id
                email
                name
            }
        }
    `
    
    variables := map[string]interface{}{
        "id": "123e4567-e89b-12d3-a456-426614174000",
    }
    
    response := executeGraphQLQuery(server, query, variables)
    
    assert.Equal(t, 200, response.StatusCode)
    // Assert response body
}
```

## Monitoring and Observability

### Metrics

The GraphQL server exposes metrics for:

- Query execution time
- Query complexity
- Error rates
- Request volume

### Logging

Structured logging includes:

- Request ID tracking
- Query complexity
- Execution time
- Error details
- User context

### Tracing

Distributed tracing integration:

- Request context propagation
- Span creation for resolvers
- Service dependency tracking

## Troubleshooting

### Common Issues

1. **Schema compilation errors**: Check GraphQL syntax and type definitions
2. **Code generation failures**: Verify gqlgen configuration and dependencies
3. **Resolver panics**: Add proper error handling and recovery
4. **Performance issues**: Monitor query complexity and implement DataLoader
5. **Authentication failures**: Verify context propagation and middleware setup

### Debug Mode

Enable debug logging:

```yaml
log:
  level: debug
```

### GraphQL Playground

Use the GraphQL Playground for interactive testing:

1. Navigate to `/playground` (or configured path)
2. Write and test queries
3. Explore schema documentation
4. Debug query execution

## Migration from REST

### Gradual Migration

1. **Start with read operations**: Implement queries first
2. **Add mutations gradually**: Migrate write operations
3. **Maintain REST endpoints**: Keep existing REST APIs during transition
4. **Update clients incrementally**: Migrate client applications gradually

### Coexistence

GraphQL and REST can coexist:

- Use GraphQL for complex queries and real-time updates
- Keep REST for simple CRUD operations
- Share business logic between both APIs
- Maintain consistent data models

## Advanced Features

### Subscriptions (Placeholder)

The template includes subscription resolvers as placeholders:

```go
func (r *Resolver) UserCreated(ctx context.Context) (<-chan *domain.User, error) {
    // Implement with WebSocket or Server-Sent Events
    ch := make(chan *domain.User)
    // ... implementation
    return ch, nil
}
```

### Federation

For microservices architecture, consider GraphQL Federation:

- Schema composition across services
- Distributed query execution
- Service-specific resolvers

### Custom Scalars

The template includes custom scalars:

- `Time`: RFC3339 timestamp
- `UUID`: UUID string format
- `JSON`: Arbitrary JSON data

## Resources

- [GraphQL Specification](https://spec.graphql.org/)
- [gqlgen Documentation](https://gqlgen.com/)
- [GraphQL Best Practices](https://graphql.org/learn/best-practices/)
- [Apollo GraphQL](https://www.apollographql.com/docs/)
- [GraphQL Playground](https://github.com/graphql/graphql-playground)
