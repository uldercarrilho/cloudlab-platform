package handlers

import (
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	log "github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/middleware"
)

// VersionedResourceResponse represents different response formats for different API versions
type VersionedResourceResponse struct {
	// Common fields
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`

	// V1 specific fields
	Description string `json:"description,omitempty"`
	Status      string `json:"status,omitempty"`

	// V2 specific fields
	Metadata map[string]interface{} `json:"metadata,omitempty"`
	Tags     []string               `json:"tags,omitempty"`
	Version  string                 `json:"version,omitempty"`
}

// VersionedListResponse represents different list response formats
type VersionedListResponse struct {
	// Common fields
	Data      []VersionedResourceResponse `json:"data"`
	Timestamp time.Time                   `json:"timestamp"`

	// V1 specific fields
	Total int `json:"total,omitempty"`

	// V2 specific fields
	Pagination *middleware.PaginationMeta `json:"pagination,omitempty"`
	Links      map[string]string          `json:"links,omitempty"`
}

// ListResourcesVersioned demonstrates version-aware resource listing
func ListResourcesVersioned(c *gin.Context) {
	version := middleware.GetAPIVersion(c)
	requestID := middleware.GetRequestID(c)

	log.WithFields(log.Fields{
		"version":    version,
		"request_id": requestID,
		"endpoint":   "list_resources",
	}).Debug("Handling versioned resource list request")

	// Simulate resource data
	resources := []VersionedResourceResponse{
		{
			ID:        "1",
			Name:      "Sample Resource 1",
			CreatedAt: time.Now().Add(-24 * time.Hour),
			UpdatedAt: time.Now().Add(-1 * time.Hour),
		},
		{
			ID:        "2",
			Name:      "Sample Resource 2",
			CreatedAt: time.Now().Add(-12 * time.Hour),
			UpdatedAt: time.Now().Add(-30 * time.Minute),
		},
	}

	// Add version-specific fields
	for i := range resources {
		resources[i].Version = version

		switch version {
		case "v1":
			resources[i].Description = "V1 description for " + resources[i].Name
			resources[i].Status = "active"
		case "v2":
			resources[i].Metadata = map[string]interface{}{
				"category": "sample",
				"priority": "medium",
			}
			resources[i].Tags = []string{"sample", "template", "v2"}
		}
	}

	// Create version-specific response
	response := VersionedListResponse{
		Data:      resources,
		Timestamp: time.Now(),
	}

	switch version {
	case "v1":
		response.Total = len(resources)
		middleware.SuccessResponse(c, http.StatusOK, response)
	case "v2":
		response.Pagination = &middleware.PaginationMeta{
			Page:       1,
			Limit:      20,
			Total:      len(resources),
			TotalPages: 1,
		}
		response.Links = map[string]string{
			"self":  "/api/v2/resources",
			"next":  "",
			"prev":  "",
			"first": "/api/v2/resources?page=1",
			"last":  "/api/v2/resources?page=1",
		}
		middleware.SuccessResponseWithPagination(c, http.StatusOK, response, response.Pagination)
	default:
		// Fallback to v1 format
		response.Total = len(resources)
		middleware.SuccessResponse(c, http.StatusOK, response)
	}
}

// CreateResourceVersioned demonstrates version-aware resource creation
func CreateResourceVersioned(c *gin.Context) {
	version := middleware.GetAPIVersion(c)
	requestID := middleware.GetRequestID(c)

	log.WithFields(log.Fields{
		"version":    version,
		"request_id": requestID,
		"endpoint":   "create_resource",
	}).Debug("Handling versioned resource creation request")

	// Parse version-specific request
	var requestData map[string]interface{}
	if err := c.ShouldBindJSON(&requestData); err != nil {
		middleware.ErrorResponse(c, http.StatusBadRequest, "validation_error", "Invalid request payload", map[string]interface{}{
			"error": err.Error(),
		})
		return
	}

	// Validate version-specific requirements
	if err := validateVersionedRequest(version, requestData); err != nil {
		middleware.ErrorResponse(c, http.StatusBadRequest, "validation_error", err.Error(), nil)
		return
	}

	// Create resource with version-specific fields
	resource := VersionedResourceResponse{
		ID:        "new-resource-id",
		Name:      requestData["name"].(string),
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
		Version:   version,
	}

	// Add version-specific fields
	switch version {
	case "v1":
		if desc, ok := requestData["description"].(string); ok {
			resource.Description = desc
		}
		resource.Status = "active"
	case "v2":
		if metadata, ok := requestData["metadata"].(map[string]interface{}); ok {
			resource.Metadata = metadata
		}
		if tags, ok := requestData["tags"].([]string); ok {
			resource.Tags = tags
		}
	}

	log.WithFields(log.Fields{
		"resource_id": resource.ID,
		"version":     version,
		"request_id":  requestID,
	}).Info("Resource created with version-specific fields")

	middleware.SuccessResponse(c, http.StatusCreated, resource)
}

// validateVersionedRequest validates request data based on API version
func validateVersionedRequest(version string, data map[string]interface{}) error {
	// Common validation
	if name, ok := data["name"].(string); !ok || name == "" {
		return errors.New("name is required")
	}

	// Version-specific validation
	switch version {
	case "v1":
		// V1 requires description
		if desc, ok := data["description"].(string); !ok || desc == "" {
			return errors.New("description is required for v1")
		}
	case "v2":
		// V2 requires metadata
		if metadata, ok := data["metadata"].(map[string]interface{}); !ok || len(metadata) == 0 {
			return errors.New("metadata is required for v2")
		}
		// V2 requires tags
		if tags, ok := data["tags"].([]string); !ok || len(tags) == 0 {
			return errors.New("tags are required for v2")
		}
	}

	return nil
}

// GetResourceVersioned demonstrates version-aware resource retrieval
func GetResourceVersioned(c *gin.Context) {
	version := middleware.GetAPIVersion(c)
	requestID := middleware.GetRequestID(c)
	resourceID := c.Param("id")

	log.WithFields(log.Fields{
		"version":     version,
		"request_id":  requestID,
		"resource_id": resourceID,
		"endpoint":    "get_resource",
	}).Debug("Handling versioned resource retrieval request")

	// Simulate resource retrieval
	resource := VersionedResourceResponse{
		ID:        resourceID,
		Name:      "Sample Resource",
		CreatedAt: time.Now().Add(-24 * time.Hour),
		UpdatedAt: time.Now().Add(-1 * time.Hour),
		Version:   version,
	}

	// Add version-specific fields
	switch version {
	case "v1":
		resource.Description = "V1 description for the resource"
		resource.Status = "active"
	case "v2":
		resource.Metadata = map[string]interface{}{
			"category": "sample",
			"priority": "medium",
			"owner":    "system",
		}
		resource.Tags = []string{"sample", "template", "v2", "retrieved"}
	}

	middleware.SuccessResponse(c, http.StatusOK, resource)
}

// UpdateResourceVersioned demonstrates version-aware resource updates
func UpdateResourceVersioned(c *gin.Context) {
	version := middleware.GetAPIVersion(c)
	requestID := middleware.GetRequestID(c)
	resourceID := c.Param("id")

	log.WithFields(log.Fields{
		"version":     version,
		"request_id":  requestID,
		"resource_id": resourceID,
		"endpoint":    "update_resource",
	}).Debug("Handling versioned resource update request")

	// Parse version-specific update request
	var requestData map[string]interface{}
	if err := c.ShouldBindJSON(&requestData); err != nil {
		middleware.ErrorResponse(c, http.StatusBadRequest, "validation_error", "Invalid request payload", map[string]interface{}{
			"error": err.Error(),
		})
		return
	}

	// Simulate resource update
	resource := VersionedResourceResponse{
		ID:        resourceID,
		Name:      "Updated Resource",
		CreatedAt: time.Now().Add(-24 * time.Hour),
		UpdatedAt: time.Now(),
		Version:   version,
	}

	// Apply version-specific updates
	switch version {
	case "v1":
		if name, ok := requestData["name"].(string); ok {
			resource.Name = name
		}
		if desc, ok := requestData["description"].(string); ok {
			resource.Description = desc
		}
		resource.Status = "active"
	case "v2":
		if name, ok := requestData["name"].(string); ok {
			resource.Name = name
		}
		if metadata, ok := requestData["metadata"].(map[string]interface{}); ok {
			resource.Metadata = metadata
		}
		if tags, ok := requestData["tags"].([]string); ok {
			resource.Tags = tags
		}
	}

	log.WithFields(log.Fields{
		"resource_id": resource.ID,
		"version":     version,
		"request_id":  requestID,
	}).Info("Resource updated with version-specific fields")

	middleware.SuccessResponse(c, http.StatusOK, resource)
}

// DeleteResourceVersioned demonstrates version-aware resource deletion
func DeleteResourceVersioned(c *gin.Context) {
	version := middleware.GetAPIVersion(c)
	requestID := middleware.GetRequestID(c)
	resourceID := c.Param("id")

	log.WithFields(log.Fields{
		"version":     version,
		"request_id":  requestID,
		"resource_id": resourceID,
		"endpoint":    "delete_resource",
	}).Debug("Handling versioned resource deletion request")

	// Version-specific deletion logic
	switch version {
	case "v1":
		// V1: Hard delete
		log.WithFields(log.Fields{
			"resource_id": resourceID,
			"version":     version,
			"request_id":  requestID,
		}).Info("Resource hard deleted (v1)")
	case "v2":
		// V2: Soft delete (mark as deleted)
		log.WithFields(log.Fields{
			"resource_id": resourceID,
			"version":     version,
			"request_id":  requestID,
		}).Info("Resource soft deleted (v2)")
	}

	// Return appropriate response based on version
	switch version {
	case "v1":
		c.Status(http.StatusNoContent)
	case "v2":
		middleware.SuccessResponse(c, http.StatusOK, gin.H{
			"message":    "Resource deleted successfully",
			"deleted_at": time.Now(),
		})
	default:
		c.Status(http.StatusNoContent)
	}
}
