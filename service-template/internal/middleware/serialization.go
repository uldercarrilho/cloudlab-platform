package middleware

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/types"
)

// ResponseWrapper provides consistent JSON response formatting
type ResponseWrapper struct {
	Success   bool        `json:"success"`
	Data      interface{} `json:"data,omitempty"`
	Error     *ErrorInfo  `json:"error,omitempty"`
	Meta      *MetaInfo   `json:"meta,omitempty"`
	Timestamp time.Time   `json:"timestamp"`
}

// ErrorInfo represents error information in responses
type ErrorInfo struct {
	Code    string                 `json:"code"`
	Message string                 `json:"message"`
	Details map[string]interface{} `json:"details,omitempty"`
}

// MetaInfo represents metadata in responses
type MetaInfo struct {
	RequestID  string                 `json:"request_id"`
	Version    string                 `json:"version,omitempty"`
	Pagination *PaginationMeta        `json:"pagination,omitempty"`
	Extra      map[string]interface{} `json:"extra,omitempty"`
}

// PaginationMeta represents pagination metadata
type PaginationMeta struct {
	Page       int `json:"page"`
	Limit      int `json:"limit"`
	Total      int `json:"total"`
	TotalPages int `json:"total_pages"`
}

// JSONResponseMiddleware provides consistent JSON response formatting
func JSONResponseMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		// Store original JSON method
		originalJSON := c.JSON

		// Create a custom JSON method that wraps responses
		customJSON := func(code int, obj interface{}) {
			// Don't wrap health check endpoints
			if isHealthEndpoint(c.Request.URL.Path) {
				originalJSON(code, obj)
				return
			}

			// Don't wrap error responses that are already formatted
			if isErrorResponse(obj) {
				originalJSON(code, obj)
				return
			}

			// Wrap successful responses
			if code >= 200 && code < 300 {
				response := ResponseWrapper{
					Success:   true,
					Data:      obj,
					Timestamp: time.Now(),
					Meta: &MetaInfo{
						RequestID: GetRequestID(c),
						Version:   GetAPIVersion(c),
					},
				}
				originalJSON(code, response)
			} else {
				// For error codes, don't wrap
				originalJSON(code, obj)
			}
		}

		// Store the custom JSON method in context for handlers to use
		c.Set("custom_json", customJSON)

		c.Next()
	}
}

// SuccessResponse sends a successful response with data
func SuccessResponse(c *gin.Context, code int, data interface{}) {
	response := ResponseWrapper{
		Success:   true,
		Data:      data,
		Timestamp: time.Now(),
		Meta: &MetaInfo{
			RequestID: GetRequestID(c),
			Version:   GetAPIVersion(c),
		},
	}
	c.JSON(code, response)
}

// SuccessResponseWithPagination sends a successful response with pagination metadata
func SuccessResponseWithPagination(c *gin.Context, code int, data interface{}, pagination *PaginationMeta) {
	response := ResponseWrapper{
		Success:   true,
		Data:      data,
		Timestamp: time.Now(),
		Meta: &MetaInfo{
			RequestID:  GetRequestID(c),
			Version:    GetAPIVersion(c),
			Pagination: pagination,
		},
	}
	c.JSON(code, response)
}

// ErrorResponse sends an error response
func ErrorResponse(c *gin.Context, code int, errorCode, message string, details map[string]interface{}) {
	response := ResponseWrapper{
		Success: false,
		Error: &ErrorInfo{
			Code:    errorCode,
			Message: message,
			Details: details,
		},
		Timestamp: time.Now(),
		Meta: &MetaInfo{
			RequestID: GetRequestID(c),
			Version:   GetAPIVersion(c),
		},
	}
	c.JSON(code, response)
}

// SendValidationErrorResponse sends a validation error response
func SendValidationErrorResponse(c *gin.Context, errors []types.ValidationError) {
	details := make(map[string]interface{})
	details["validation_errors"] = errors

	response := ResponseWrapper{
		Success: false,
		Error: &ErrorInfo{
			Code:    "validation_error",
			Message: "Request validation failed",
			Details: details,
		},
		Timestamp: time.Now(),
		Meta: &MetaInfo{
			RequestID: GetRequestID(c),
			Version:   GetAPIVersion(c),
		},
	}
	c.JSON(http.StatusBadRequest, response)
}

// Helper functions

func isHealthEndpoint(path string) bool {
	healthEndpoints := []string{"/healthz", "/readyz", "/startupz", "/health"}
	for _, endpoint := range healthEndpoints {
		if path == endpoint || path == "/api/v1"+endpoint {
			return true
		}
	}
	return false
}

func isErrorResponse(obj interface{}) bool {
	// Check if the object is already an error response format
	if obj == nil {
		return false
	}

	// Try to marshal and check for error-like structure
	data, err := json.Marshal(obj)
	if err != nil {
		return false
	}

	var response map[string]interface{}
	if err := json.Unmarshal(data, &response); err != nil {
		return false
	}

	// Check if it has error-like fields
	_, hasError := response["error"]
	_, hasMessage := response["message"]
	_, hasRequestID := response["request_id"]

	return hasError && hasMessage && hasRequestID
}

// ContentTypeMiddleware ensures proper content type headers
func ContentTypeMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		// Set default content type for API responses
		if strings.HasPrefix(c.Request.URL.Path, "/api/") {
			c.Header("Content-Type", "application/json; charset=utf-8")
		}

		c.Next()
	}
}
