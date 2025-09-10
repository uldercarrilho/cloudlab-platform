package routes

import (
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/handlers"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/middleware"
)

// SetupRESTRoutes configures all REST API routes with versioning support
func SetupRESTRoutes(router *gin.Engine) {
	// Apply API versioning middleware to all routes
	router.Use(middleware.APIVersioning())

	// Health check routes (no versioning required)
	router.GET("/healthz", handlers.Liveness)
	router.GET("/readyz", handlers.Readiness)
	router.GET("/startupz", handlers.Startup)

	// API v1 routes
	v1 := router.Group("/api/v1")
	{
		// Health endpoint with API versioning
		v1.GET("/health", handlers.HealthAPI)

		// Resource management routes
		resources := v1.Group("/resources")
		{
			resources.GET("", handlers.ListResources)
			resources.POST("", handlers.CreateResource)
			resources.GET("/:id", handlers.GetResource)
			resources.PUT("/:id", handlers.UpdateResource)
			resources.DELETE("/:id", handlers.DeleteResource)
		}

		// Admin routes (future implementation)
		admin := v1.Group("/admin")
		{
			admin.GET("/metrics", handlers.AdminMetrics)
			admin.GET("/config", handlers.AdminConfig)
		}
	}

	// API v2 routes (future implementation)
	v2 := router.Group("/api/v2")
	{
		// Health endpoint for v2
		v2.GET("/health", handlers.HealthAPIV2)

		// Future v2 resource routes would go here
		// resources := v2.Group("/resources")
		// {
		//     resources.GET("", handlers.ListResourcesV2)
		//     // ... other v2 handlers
		// }
	}

	// Handle unsupported API versions
	router.NoRoute(func(c *gin.Context) {
		// Check if this is an API request
		if strings.HasPrefix(c.Request.URL.Path, "/api/") {
			c.JSON(404, gin.H{
				"error":      "api_version_not_found",
				"message":    "API version not found",
				"path":       c.Request.URL.Path,
				"supported":  []string{"/api/v1"},
				"request_id": middleware.GetRequestID(c),
			})
		} else {
			c.JSON(404, gin.H{
				"error":      "not_found",
				"message":    "Endpoint not found",
				"path":       c.Request.URL.Path,
				"request_id": middleware.GetRequestID(c),
			})
		}
	})
}
