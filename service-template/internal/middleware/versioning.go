package middleware

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

const (
	// API version constants
	APIVersionV1 = "v1"
	APIVersionV2 = "v2" // Future version

	// Header names for versioning
	APIVersionHeader = "X-API-Version"
	AcceptHeader     = "Accept"
)

// APIVersioning middleware handles API versioning through multiple strategies:
// 1. URL path versioning: /api/v1/resources
// 2. Header-based versioning: X-API-Version: v1
// 3. Accept header versioning: Accept: application/vnd.api+json;version=1
func APIVersioning() gin.HandlerFunc {
	return func(c *gin.Context) {
		version := extractAPIVersion(c)

		// Set the version in context for handlers to use
		c.Set("api_version", version)

		// Validate version
		if !isValidVersion(version) {
			c.JSON(http.StatusBadRequest, gin.H{
				"error":      "unsupported_api_version",
				"message":    "Unsupported API version",
				"supported":  []string{APIVersionV1},
				"request_id": GetRequestID(c),
			})
			c.Abort()
			return
		}

		c.Next()
	}
}

// extractAPIVersion extracts the API version from multiple sources in order of precedence:
// 1. URL path (/api/v1/...)
// 2. X-API-Version header
// 3. Accept header with version parameter
// 4. Default to v1
func extractAPIVersion(c *gin.Context) string {
	// 1. Check URL path versioning
	if version := extractVersionFromPath(c.Request.URL.Path); version != "" {
		return version
	}

	// 2. Check X-API-Version header
	if version := c.GetHeader(APIVersionHeader); version != "" {
		return strings.TrimSpace(version)
	}

	// 3. Check Accept header for version parameter
	if version := extractVersionFromAcceptHeader(c.GetHeader(AcceptHeader)); version != "" {
		return version
	}

	// 4. Default to v1
	return APIVersionV1
}

// extractVersionFromPath extracts version from URL path like /api/v1/resources
func extractVersionFromPath(path string) string {
	// Remove leading slash and split by /
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")

	// Look for /api/vX/ pattern
	if len(parts) >= 2 && parts[0] == "api" {
		version := parts[1]
		// Validate version format (v followed by number)
		if strings.HasPrefix(version, "v") && len(version) > 1 {
			return version
		}
	}

	return ""
}

// extractVersionFromAcceptHeader extracts version from Accept header
// Example: Accept: application/vnd.api+json;version=1
func extractVersionFromAcceptHeader(accept string) string {
	if accept == "" {
		return ""
	}

	// Split by semicolon to get parameters
	parts := strings.Split(accept, ";")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, "version=") {
			version := strings.TrimPrefix(part, "version=")
			// Convert version number to vX format
			if version == "1" {
				return "v1"
			}
			if version == "2" {
				return "v2"
			}
			return "v" + version
		}
	}

	return ""
}

// isValidVersion checks if the provided version is supported
func isValidVersion(version string) bool {
	switch version {
	case APIVersionV1, APIVersionV2:
		return true
	default:
		return false
	}
}

// GetAPIVersion retrieves the API version from the context
func GetAPIVersion(c *gin.Context) string {
	if v, ok := c.Get("api_version"); ok {
		if version, ok := v.(string); ok {
			return version
		}
	}
	return APIVersionV1
}

// VersionedRouteGroup creates a versioned route group
func VersionedRouteGroup(router *gin.Engine, version string) *gin.RouterGroup {
	basePath := "/api/" + version
	return router.Group(basePath)
}

// VersionedHandler is a helper to create version-specific handlers
type VersionedHandler struct {
	V1 gin.HandlerFunc
	V2 gin.HandlerFunc // Future version
}

// Handle returns the appropriate handler for the current API version
func (vh VersionedHandler) Handle(c *gin.Context) {
	version := GetAPIVersion(c)

	switch version {
	case APIVersionV1:
		if vh.V1 != nil {
			vh.V1(c)
		} else {
			c.JSON(http.StatusNotImplemented, gin.H{
				"error":      "not_implemented",
				"message":    "Handler not implemented for this version",
				"version":    version,
				"request_id": GetRequestID(c),
			})
		}
	case APIVersionV2:
		if vh.V2 != nil {
			vh.V2(c)
		} else {
			c.JSON(http.StatusNotImplemented, gin.H{
				"error":      "not_implemented",
				"message":    "Handler not implemented for this version",
				"version":    version,
				"request_id": GetRequestID(c),
			})
		}
	default:
		c.JSON(http.StatusBadRequest, gin.H{
			"error":      "unsupported_version",
			"message":    "Unsupported API version",
			"version":    version,
			"request_id": GetRequestID(c),
		})
	}
}
