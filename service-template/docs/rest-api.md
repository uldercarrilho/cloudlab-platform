# REST API Documentation

This document provides comprehensive documentation for the REST API patterns implemented in the CloudLab service template.

## Overview

The service template implements a complete REST API with the following features:

- **API Versioning**: Multiple versioning strategies (URL path, headers, Accept header)
- **Request Validation**: Comprehensive input validation with custom validators
- **Response Serialization**: Consistent JSON response formatting
- **Error Handling**: Standardized error responses with detailed information
- **Middleware**: Request ID, logging, recovery, and content type handling
- **OpenAPI Specification**: Complete OpenAPI 3.0 specification

## API Endpoints

### Health Check Endpoints

#### GET /healthz
Basic liveness check endpoint.

**Response:**
```json
{
  "status": "ok",
  "timestamp": "2024-01-01T00:00:00Z"
}
```

#### GET /readyz
Readiness check endpoint.

**Response:**
```json
{
  "status": "ready",
  "timestamp": "2024-01-01T00:00:00Z"
}
```

#### GET /startupz
Startup check endpoint.

**Response:**
```json
{
  "status": "started",
  "timestamp": "2024-01-01T00:00:00Z"
}
```

### API Health Endpoints

#### GET /api/v1/health
API versioned health check with detailed status.

**Response:**
```json
{
  "status": "ok",
  "checks": {
    "database": "ok",
    "cache": "ok",
    "external_services": "ok"
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

### Resource Management Endpoints

#### GET /api/v1/resources
List resources with pagination and filtering.

**Query Parameters:**
- `page` (optional): Page number (default: 1)
- `limit` (optional): Items per page (default: 20, max: 100)
- `sort` (optional): Sort field and direction (e.g., `created_at:desc`)
- `filter` (optional): Filter criteria (e.g., `status:active,type:premium`)

**Response:**
```json
{
  "success": true,
  "data": [
    {
      "id": "uuid",
      "name": "Resource Name",
      "description": "Resource description",
      "status": "active",
      "metadata": {},
      "created_at": "2024-01-01T00:00:00Z",
      "updated_at": "2024-01-01T00:00:00Z"
    }
  ],
  "pagination": {
    "page": 1,
    "limit": 20,
    "total": 100,
    "total_pages": 5
  },
  "meta": {
    "request_id": "abc123",
    "version": "v1"
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

#### POST /api/v1/resources
Create a new resource.

**Request Body:**
```json
{
  "name": "New Resource",
  "description": "Resource description",
  "metadata": {
    "category": "sample",
    "priority": "medium"
  }
}
```

**Response:**
```json
{
  "success": true,
  "data": {
    "id": "uuid",
    "name": "New Resource",
    "description": "Resource description",
    "status": "active",
    "metadata": {
      "category": "sample",
      "priority": "medium"
    },
    "created_at": "2024-01-01T00:00:00Z",
    "updated_at": "2024-01-01T00:00:00Z"
  },
  "meta": {
    "request_id": "abc123",
    "version": "v1"
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

#### GET /api/v1/resources/{id}
Get a specific resource by ID.

**Response:**
```json
{
  "success": true,
  "data": {
    "id": "uuid",
    "name": "Resource Name",
    "description": "Resource description",
    "status": "active",
    "metadata": {},
    "created_at": "2024-01-01T00:00:00Z",
    "updated_at": "2024-01-01T00:00:00Z"
  },
  "meta": {
    "request_id": "abc123",
    "version": "v1"
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

#### PUT /api/v1/resources/{id}
Update an existing resource.

**Request Body:**
```json
{
  "name": "Updated Resource",
  "description": "Updated description",
  "status": "inactive",
  "metadata": {
    "category": "updated",
    "priority": "high"
  }
}
```

**Response:**
```json
{
  "success": true,
  "data": {
    "id": "uuid",
    "name": "Updated Resource",
    "description": "Updated description",
    "status": "inactive",
    "metadata": {
      "category": "updated",
      "priority": "high"
    },
    "created_at": "2024-01-01T00:00:00Z",
    "updated_at": "2024-01-01T00:00:00Z"
  },
  "meta": {
    "request_id": "abc123",
    "version": "v1"
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

#### DELETE /api/v1/resources/{id}
Delete a specific resource.

**Response:**
```
HTTP 204 No Content
```

### Admin Endpoints

#### GET /api/v1/admin/metrics
Get service metrics.

**Response:**
```json
{
  "uptime_seconds": 3600,
  "total_requests": 1000,
  "active_connections": 10,
  "memory_usage_mb": 128.5,
  "cpu_usage_percent": 15.2,
  "timestamp": "2024-01-01T00:00:00Z"
}
```

#### GET /api/v1/admin/config
Get non-sensitive configuration.

**Response:**
```json
{
  "server_port": 8080,
  "debug_mode": true,
  "log_level": "info",
  "api_version": "v1",
  "timestamp": "2024-01-01T00:00:00Z"
}
```

## API Versioning

The API supports multiple versioning strategies:

### URL Path Versioning (Primary)
```
GET /api/v1/resources
GET /api/v2/resources
```

### Header-based Versioning (Secondary)
```bash
curl -H "X-API-Version: v1" http://localhost:8080/api/resources
```

### Accept Header Versioning (Tertiary)
```bash
curl -H "Accept: application/vnd.api+json;version=1" http://localhost:8080/api/resources
```

## Request Validation

The API includes comprehensive request validation:

### Built-in Validators
- `required`: Field is required
- `min`: Minimum length/value
- `max`: Maximum length/value
- `email`: Valid email format
- `url`: Valid URL format
- `uuid`: Valid UUID format

### Custom Validators
- `not_empty_string`: String cannot be empty
- `slug`: Valid slug format (lowercase, numbers, hyphens)
- `email_domain`: Valid email domain

### Validation Error Response
```json
{
  "success": false,
  "error": {
    "code": "validation_error",
    "message": "Request validation failed",
    "details": {
      "validation_errors": [
        {
          "field": "name",
          "tag": "required",
          "value": "",
          "message": "This field is required"
        }
      ]
    }
  },
  "meta": {
    "request_id": "abc123",
    "version": "v1"
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

## Error Handling

### Standard Error Response Format
```json
{
  "success": false,
  "error": {
    "code": "error_code",
    "message": "Human-readable error message",
    "details": {
      "additional": "error details"
    }
  },
  "meta": {
    "request_id": "abc123",
    "version": "v1"
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

### Common Error Codes
- `validation_error`: Request validation failed
- `resource_not_found`: Resource not found
- `duplicate_resource`: Resource already exists
- `unauthorized`: Authentication required
- `forbidden`: Access denied
- `internal_server_error`: Server error

### HTTP Status Codes
- `200`: Success
- `201`: Created
- `204`: No Content
- `400`: Bad Request
- `401`: Unauthorized
- `403`: Forbidden
- `404`: Not Found
- `409`: Conflict
- `500`: Internal Server Error

## Response Format

### Success Response
```json
{
  "success": true,
  "data": { ... },
  "meta": {
    "request_id": "abc123",
    "version": "v1",
    "pagination": { ... }
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

### Error Response
```json
{
  "success": false,
  "error": {
    "code": "error_code",
    "message": "Error message",
    "details": { ... }
  },
  "meta": {
    "request_id": "abc123",
    "version": "v1"
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

## Middleware

### Request ID Middleware
Adds unique request ID to all requests and responses.

**Headers:**
- `X-Request-ID`: Unique request identifier

### Logging Middleware
Structured request logging with:
- Request ID
- Method and path
- Status code
- Response time
- Client IP
- User agent

### Recovery Middleware
Panic recovery with structured error logging.

### Content Type Middleware
Sets appropriate content type headers for API responses.

### Validation Middleware
Enables request validation for JSON payloads.

### Serialization Middleware
Provides consistent JSON response formatting.

## Configuration

### API Configuration
```yaml
api:
  versioning:
    enabled: true
    default_version: v1
    supported_versions: [v1, v2]
    deprecation_warnings: true
  validation:
    enabled: true
    strict_mode: false
    custom_validators: true
    error_details: true
  serialization:
    enabled: true
    pretty_print: false
    include_metadata: true
    timestamp_format: "2006-01-02T15:04:05Z07:00"
```

### Environment Variables
```bash
SERVICE_API_VERSIONING_ENABLED=true
SERVICE_API_VERSIONING_DEFAULT_VERSION=v1
SERVICE_API_VERSIONING_SUPPORTED_VERSIONS=v1,v2
SERVICE_API_VALIDATION_ENABLED=true
SERVICE_API_SERIALIZATION_ENABLED=true
```

## OpenAPI Specification

The complete OpenAPI 3.0 specification is available at:
- `api/rest/openapi/v1/service.yaml`

### Generate Documentation
```bash
# Install swagger tools
go install github.com/swaggo/swag/cmd/swag@latest

# Generate documentation
swag init -g cmd/server/main.go -o docs/swagger
```

## Testing

### Unit Tests
```bash
go test ./internal/handlers/...
go test ./internal/middleware/...
```

### Integration Tests
```bash
go test ./test/...
```

### API Testing with curl
```bash
# Health check
curl http://localhost:8080/healthz

# List resources
curl http://localhost:8080/api/v1/resources

# Create resource
curl -X POST http://localhost:8080/api/v1/resources \
  -H "Content-Type: application/json" \
  -d '{"name": "Test Resource", "description": "Test description"}'

# Get resource
curl http://localhost:8080/api/v1/resources/{id}

# Update resource
curl -X PUT http://localhost:8080/api/v1/resources/{id} \
  -H "Content-Type: application/json" \
  -d '{"name": "Updated Resource"}'

# Delete resource
curl -X DELETE http://localhost:8080/api/v1/resources/{id}
```

## Best Practices

### Request Design
- Use appropriate HTTP methods (GET, POST, PUT, DELETE)
- Include proper status codes
- Provide meaningful error messages
- Use consistent naming conventions

### Response Design
- Include request ID for tracing
- Provide consistent response format
- Include relevant metadata
- Use appropriate HTTP status codes

### Validation
- Validate all input data
- Provide clear validation error messages
- Use appropriate validation rules
- Handle edge cases gracefully

### Error Handling
- Use consistent error response format
- Include request ID in error responses
- Provide helpful error messages
- Log errors with appropriate level

### Versioning
- Plan for backward compatibility
- Document version differences
- Provide migration guides
- Use semantic versioning

## Security Considerations

### Input Validation
- Validate all input data
- Sanitize user input
- Prevent injection attacks
- Use appropriate validation rules

### Error Information
- Don't expose sensitive information in errors
- Use generic error messages for security
- Log detailed errors server-side
- Include request ID for tracing

### Rate Limiting
- Implement rate limiting (future enhancement)
- Monitor API usage
- Prevent abuse
- Provide appropriate error responses

## Performance Considerations

### Response Size
- Minimize response payload
- Use pagination for large datasets
- Include only necessary fields
- Consider compression

### Caching
- Implement appropriate caching headers
- Use ETags for conditional requests
- Cache static responses
- Consider CDN integration

### Database Queries
- Optimize database queries
- Use appropriate indexes
- Implement connection pooling
- Monitor query performance

## Monitoring and Observability

### Metrics
- Request count and duration
- Error rates
- Response times
- Resource usage

### Logging
- Structured logging
- Request tracing
- Error logging
- Performance logging

### Health Checks
- Liveness probes
- Readiness probes
- Startup probes
- Dependency checks

## Future Enhancements

### Planned Features
- Authentication and authorization
- Rate limiting
- Caching
- WebSocket support
- GraphQL integration
- Advanced filtering and search
- Bulk operations
- File upload support
- Real-time notifications

### Performance Improvements
- Response compression
- Connection pooling
- Query optimization
- Caching strategies
- Load balancing
- Auto-scaling
