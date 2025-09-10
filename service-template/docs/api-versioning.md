# API Versioning Strategy

This document outlines the comprehensive API versioning strategy implemented in the CloudLab service template.

## Overview

The service template supports multiple API versioning strategies to provide flexibility for different client types and migration scenarios:

1. **URL Path Versioning** (Primary)
2. **Header-based Versioning** (Secondary)
3. **Accept Header Versioning** (Tertiary)

## Versioning Strategies

### 1. URL Path Versioning (Primary)

**Format**: `/api/{version}/{resource}`

**Examples**:
```
GET /api/v1/resources
POST /api/v1/resources
GET /api/v2/resources
```

**Advantages**:
- Clear and explicit versioning
- Easy to understand and implement
- RESTful and follows common conventions
- Easy to route and cache

**Disadvantages**:
- URL changes between versions
- Can lead to URL proliferation

### 2. Header-based Versioning (Secondary)

**Format**: `X-API-Version: {version}`

**Examples**:
```bash
curl -H "X-API-Version: v1" http://localhost:8080/api/resources
curl -H "X-API-Version: v2" http://localhost:8080/api/resources
```

**Advantages**:
- Clean URLs without version in path
- Easy to change version without URL modification
- Good for API gateways and proxies

**Disadvantages**:
- Less discoverable
- Requires client to set headers
- Can be forgotten by developers

### 3. Accept Header Versioning (Tertiary)

**Format**: `Accept: application/vnd.api+json;version={version}`

**Examples**:
```bash
curl -H "Accept: application/vnd.api+json;version=1" http://localhost:8080/api/resources
curl -H "Accept: application/vnd.api+json;version=2" http://localhost:8080/api/resources
```

**Advantages**:
- Standards-compliant
- Good for content negotiation
- Follows HTTP semantics

**Disadvantages**:
- More complex to implement
- Less common in practice
- Can conflict with other Accept header usage

## Version Precedence

The versioning middleware follows this precedence order:

1. **URL Path** - Highest priority
2. **X-API-Version Header** - Medium priority  
3. **Accept Header** - Lowest priority
4. **Default to v1** - Fallback

## Implementation Details

### Middleware Configuration

The versioning is handled by the `APIVersioning()` middleware:

```go
// Apply to all routes
router.Use(middleware.APIVersioning())

// Or apply to specific route groups
v1 := router.Group("/api/v1")
v2 := router.Group("/api/v2")
```

### Version Detection

```go
// Get current API version in handlers
version := middleware.GetAPIVersion(c)

// Check for specific version
if version == "v2" {
    // Handle v2 specific logic
}
```

### Route Registration

```go
// Version-specific routes
v1 := router.Group("/api/v1")
{
    v1.GET("/resources", handlers.ListResourcesV1)
    v1.POST("/resources", handlers.CreateResourceV1)
}

v2 := router.Group("/api/v2")
{
    v2.GET("/resources", handlers.ListResourcesV2)
    v2.POST("/resources", handlers.CreateResourceV2)
}
```

## Version Lifecycle Management

### Version Deprecation

```go
// Mark version as deprecated
func DeprecatedVersionMiddleware(version string) gin.HandlerFunc {
    return func(c *gin.Context) {
        if middleware.GetAPIVersion(c) == version {
            c.Header("X-API-Deprecated", "true")
            c.Header("X-API-Deprecation-Date", "2024-12-31")
            c.Header("X-API-Sunset-Date", "2025-06-30")
        }
        c.Next()
    }
}
```

### Version Sunset

```go
// Block access to sunset versions
func SunsetVersionMiddleware(version string, sunsetDate time.Time) gin.HandlerFunc {
    return func(c *gin.Context) {
        if middleware.GetAPIVersion(c) == version && time.Now().After(sunsetDate) {
            c.JSON(http.StatusGone, gin.H{
                "error": "version_sunset",
                "message": "This API version has been sunset",
                "sunset_date": sunsetDate.Format(time.RFC3339),
            })
            c.Abort()
            return
        }
        c.Next()
    }
}
```

## Migration Strategies

### 1. Parallel Versioning

Run multiple versions simultaneously:

```go
// Both v1 and v2 available
v1 := router.Group("/api/v1")
v2 := router.Group("/api/v2")
```

### 2. Gradual Migration

Migrate endpoints one by one:

```go
// v1 endpoint
v1.GET("/resources", handlers.ListResourcesV1)

// v2 endpoint with new features
v2.GET("/resources", handlers.ListResourcesV2)
```

### 3. Backward Compatibility

Maintain compatibility within versions:

```go
// v1 handler supports both old and new request formats
func ListResourcesV1(c *gin.Context) {
    // Handle both old and new request formats
    if c.Query("format") == "legacy" {
        // Return legacy format
    } else {
        // Return new format
    }
}
```

## Best Practices

### 1. Version Naming

- Use semantic versioning: `v1`, `v2`, `v3`
- Avoid date-based versions: `v2024-01-01`
- Keep versions simple and memorable

### 2. Breaking Changes

- Major version increment for breaking changes
- Minor version for new features (backward compatible)
- Patch version for bug fixes

### 3. Documentation

- Document all version differences
- Provide migration guides
- Include deprecation notices

### 4. Testing

- Test all supported versions
- Validate version detection
- Test migration scenarios

## Example Usage

### Client Examples

```bash
# URL Path Versioning
curl http://localhost:8080/api/v1/resources

# Header Versioning
curl -H "X-API-Version: v1" http://localhost:8080/api/resources

# Accept Header Versioning
curl -H "Accept: application/vnd.api+json;version=1" http://localhost:8080/api/resources
```

### Server Response

```json
{
  "success": true,
  "data": [...],
  "meta": {
    "request_id": "abc123",
    "version": "v1"
  },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

## Configuration

### Environment Variables

```bash
# Default API version
SERVICE_API_DEFAULT_VERSION=v1

# Supported versions (comma-separated)
SERVICE_API_SUPPORTED_VERSIONS=v1,v2

# Enable versioning middleware
SERVICE_API_VERSIONING_ENABLED=true
```

### Configuration File

```yaml
api:
  versioning:
    enabled: true
    default_version: v1
    supported_versions: [v1, v2]
    deprecation_warnings: true
```

## Monitoring and Metrics

### Version Usage Tracking

```go
// Track version usage
func VersionMetricsMiddleware() gin.HandlerFunc {
    return func(c *gin.Context) {
        version := middleware.GetAPIVersion(c)
        
        // Increment version usage counter
        versionUsageCounter.WithLabelValues(version).Inc()
        
        c.Next()
    }
}
```

### Deprecation Monitoring

```go
// Monitor deprecated version usage
func DeprecationMonitoringMiddleware() gin.HandlerFunc {
    return func(c *gin.Context) {
        version := middleware.GetAPIVersion(c)
        
        if isDeprecated(version) {
            // Log deprecation usage
            log.WithFields(log.Fields{
                "version": version,
                "endpoint": c.Request.URL.Path,
                "client_ip": c.ClientIP(),
            }).Warn("Deprecated API version used")
        }
        
        c.Next()
    }
}
```

## Troubleshooting

### Common Issues

1. **Version Not Detected**
   - Check middleware order
   - Verify header names
   - Check URL path format

2. **Wrong Version Used**
   - Check precedence order
   - Verify client headers
   - Check default version setting

3. **Version Not Supported**
   - Add version to supported list
   - Update version validation
   - Check configuration

### Debug Mode

Enable debug logging to troubleshoot versioning:

```go
// Enable versioning debug logs
log.SetLevel(log.DebugLevel)

// Debug version detection
log.WithFields(log.Fields{
    "path": c.Request.URL.Path,
    "headers": c.Request.Header,
    "detected_version": version,
}).Debug("API version detected")
```

## Future Enhancements

1. **Automatic Version Detection** - Based on client capabilities
2. **Version Negotiation** - Content negotiation for best version
3. **Version Analytics** - Detailed usage analytics
4. **A/B Testing** - Version-based feature flags
5. **Smart Routing** - Route to best available version
