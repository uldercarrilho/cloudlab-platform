package handlers

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/middleware"
)

// Resource represents a sample resource for the template
type Resource struct {
	ID          string                 `json:"id"`
	Name        string                 `json:"name"`
	Description string                 `json:"description,omitempty"`
	Status      string                 `json:"status"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
	CreatedAt   time.Time              `json:"created_at"`
	UpdatedAt   time.Time              `json:"updated_at"`
}

// CreateResourceRequest represents the request payload for creating a resource
type CreateResourceRequest struct {
	Name        string                 `json:"name" binding:"required,min=1,max=255"`
	Description string                 `json:"description,omitempty" binding:"max=1000"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
}

// UpdateResourceRequest represents the request payload for updating a resource
type UpdateResourceRequest struct {
	Name        *string                `json:"name,omitempty" binding:"omitempty,min=1,max=255"`
	Description *string                `json:"description,omitempty" binding:"omitempty,max=1000"`
	Status      *string                `json:"status,omitempty" binding:"omitempty,oneof=active inactive pending archived"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
}

// ResourceListResponse represents the response for listing resources
type ResourceListResponse struct {
	Data       []Resource     `json:"data"`
	Pagination PaginationInfo `json:"pagination"`
}

// PaginationInfo represents pagination metadata
type PaginationInfo struct {
	Page       int `json:"page"`
	Limit      int `json:"limit"`
	Total      int `json:"total"`
	TotalPages int `json:"total_pages"`
}

// ErrorResponse represents a standardized error response
type ErrorResponse struct {
	Error     string                 `json:"error"`
	Message   string                 `json:"message"`
	Details   map[string]interface{} `json:"details,omitempty"`
	RequestID string                 `json:"request_id"`
	Timestamp time.Time              `json:"timestamp"`
}

// In-memory storage for demo purposes (replace with actual database in real implementation)
var (
	resources = make(map[string]Resource)
	nextID    = 1
)

// ListResources handles GET /api/v1/resources
func ListResources(c *gin.Context) {
	// Parse query parameters
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "20"))
	sort := c.DefaultQuery("sort", "created_at:desc")
	filter := c.Query("filter")

	// Validate pagination parameters
	if page < 1 {
		page = 1
	}
	if limit < 1 || limit > 100 {
		limit = 20
	}

	// Apply filters (simplified implementation)
	filteredResources := make([]Resource, 0)
	for _, resource := range resources {
		if applyFilter(resource, filter) {
			filteredResources = append(filteredResources, resource)
		}
	}

	// Apply sorting (simplified implementation)
	applySorting(filteredResources, sort)

	// Calculate pagination
	total := len(filteredResources)
	totalPages := (total + limit - 1) / limit
	start := (page - 1) * limit
	end := start + limit

	if start >= total {
		filteredResources = []Resource{}
	} else {
		if end > total {
			end = total
		}
		filteredResources = filteredResources[start:end]
	}

	response := ResourceListResponse{
		Data: filteredResources,
		Pagination: PaginationInfo{
			Page:       page,
			Limit:      limit,
			Total:      total,
			TotalPages: totalPages,
		},
	}

	c.JSON(http.StatusOK, response)
}

// CreateResource handles POST /api/v1/resources
func CreateResource(c *gin.Context) {
	var req CreateResourceRequest
	if validationErr, err := middleware.ValidateJSON(c, &req); err != nil {
		respondWithError(c, http.StatusBadRequest, "validation_error", "Invalid request payload", err.Error())
		return
	} else if validationErr != nil {
		middleware.SendValidationErrorResponse(c, validationErr.Details)
		return
	}

	// Check for duplicate name
	for _, resource := range resources {
		if resource.Name == req.Name {
			respondWithError(c, http.StatusConflict, "duplicate_resource", "Resource with this name already exists", nil)
			return
		}
	}

	// Create new resource
	now := time.Now()
	resource := Resource{
		ID:          uuid.New().String(),
		Name:        req.Name,
		Description: req.Description,
		Status:      "active",
		Metadata:    req.Metadata,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	resources[resource.ID] = resource

	log.WithFields(log.Fields{
		"resource_id": resource.ID,
		"name":        resource.Name,
		"request_id":  middleware.GetRequestID(c),
	}).Info("Resource created")

	c.JSON(http.StatusCreated, resource)
}

// GetResource handles GET /api/v1/resources/{id}
func GetResource(c *gin.Context) {
	id := c.Param("id")
	if id == "" {
		respondWithError(c, http.StatusBadRequest, "invalid_id", "Resource ID is required", nil)
		return
	}

	resource, exists := resources[id]
	if !exists {
		respondWithError(c, http.StatusNotFound, "resource_not_found", "Resource not found", nil)
		return
	}

	c.JSON(http.StatusOK, resource)
}

// UpdateResource handles PUT /api/v1/resources/{id}
func UpdateResource(c *gin.Context) {
	id := c.Param("id")
	if id == "" {
		respondWithError(c, http.StatusBadRequest, "invalid_id", "Resource ID is required", nil)
		return
	}

	resource, exists := resources[id]
	if !exists {
		respondWithError(c, http.StatusNotFound, "resource_not_found", "Resource not found", nil)
		return
	}

	var req UpdateResourceRequest
	if validationErr, err := middleware.ValidateJSON(c, &req); err != nil {
		respondWithError(c, http.StatusBadRequest, "validation_error", "Invalid request payload", err.Error())
		return
	} else if validationErr != nil {
		middleware.SendValidationErrorResponse(c, validationErr.Details)
		return
	}

	// Update fields if provided
	updated := false
	if req.Name != nil && *req.Name != resource.Name {
		// Check for duplicate name
		for rid, r := range resources {
			if rid != id && r.Name == *req.Name {
				respondWithError(c, http.StatusConflict, "duplicate_resource", "Resource with this name already exists", nil)
				return
			}
		}
		resource.Name = *req.Name
		updated = true
	}
	if req.Description != nil {
		resource.Description = *req.Description
		updated = true
	}
	if req.Status != nil {
		resource.Status = *req.Status
		updated = true
	}
	if req.Metadata != nil {
		resource.Metadata = req.Metadata
		updated = true
	}

	if updated {
		resource.UpdatedAt = time.Now()
		resources[id] = resource

		log.WithFields(log.Fields{
			"resource_id": resource.ID,
			"request_id":  middleware.GetRequestID(c),
		}).Info("Resource updated")
	}

	c.JSON(http.StatusOK, resource)
}

// DeleteResource handles DELETE /api/v1/resources/{id}
func DeleteResource(c *gin.Context) {
	id := c.Param("id")
	if id == "" {
		respondWithError(c, http.StatusBadRequest, "invalid_id", "Resource ID is required", nil)
		return
	}

	resource, exists := resources[id]
	if !exists {
		respondWithError(c, http.StatusNotFound, "resource_not_found", "Resource not found", nil)
		return
	}

	delete(resources, id)

	log.WithFields(log.Fields{
		"resource_id": resource.ID,
		"name":        resource.Name,
		"request_id":  middleware.GetRequestID(c),
	}).Info("Resource deleted")

	c.Status(http.StatusNoContent)
}

// Helper functions

func respondWithError(c *gin.Context, statusCode int, errorCode, message string, details interface{}) {
	response := ErrorResponse{
		Error:     errorCode,
		Message:   message,
		RequestID: middleware.GetRequestID(c),
		Timestamp: time.Now(),
	}

	if details != nil {
		response.Details = map[string]interface{}{
			"validation": details,
		}
	}

	c.JSON(statusCode, response)
}

func applyFilter(resource Resource, filter string) bool {
	if filter == "" {
		return true
	}

	// Simple filter implementation - in real implementation, use proper query builder
	filters := strings.Split(filter, ",")
	for _, f := range filters {
		parts := strings.Split(f, ":")
		if len(parts) != 2 {
			continue
		}
		key, value := parts[0], parts[1]

		switch key {
		case "status":
			if resource.Status != value {
				return false
			}
		case "name":
			if !strings.Contains(strings.ToLower(resource.Name), strings.ToLower(value)) {
				return false
			}
		}
	}

	return true
}

func applySorting(resources []Resource, sort string) {
	// Simple sorting implementation - in real implementation, use proper query builder
	parts := strings.Split(sort, ":")
	if len(parts) != 2 {
		return
	}

	field, direction := parts[0], parts[1]

	// Sort by field and direction
	for i := 0; i < len(resources)-1; i++ {
		for j := i + 1; j < len(resources); j++ {
			var shouldSwap bool

			switch field {
			case "name":
				shouldSwap = resources[i].Name > resources[j].Name
			case "created_at":
				shouldSwap = resources[i].CreatedAt.After(resources[j].CreatedAt)
			case "updated_at":
				shouldSwap = resources[i].UpdatedAt.After(resources[j].UpdatedAt)
			default:
				continue
			}

			if direction == "desc" {
				shouldSwap = !shouldSwap
			}

			if shouldSwap {
				resources[i], resources[j] = resources[j], resources[i]
			}
		}
	}
}
