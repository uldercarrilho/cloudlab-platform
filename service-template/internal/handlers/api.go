package handlers

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	log "github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/middleware"
)

// HealthAPI handles GET /api/v1/health
func HealthAPI(c *gin.Context) {
	version := middleware.GetAPIVersion(c)

	// Perform health checks (simplified for template)
	checks := make(map[string]string)
	checks["database"] = "ok"
	checks["cache"] = "ok"
	checks["external_services"] = "ok"

	response := HealthStatus{
		Status:    "ok",
		Checks:    checks,
		Timestamp: time.Now(),
	}

	log.WithFields(log.Fields{
		"version":    version,
		"request_id": middleware.GetRequestID(c),
	}).Debug("Health check requested")

	c.JSON(http.StatusOK, response)
}

// HealthAPIV2 handles GET /api/v2/health (future implementation)
func HealthAPIV2(c *gin.Context) {
	// Future v2 health check implementation
	c.JSON(http.StatusNotImplemented, gin.H{
		"error":      "not_implemented",
		"message":    "API v2 health endpoint not yet implemented",
		"version":    "v2",
		"request_id": middleware.GetRequestID(c),
	})
}

// AdminMetrics handles GET /api/v1/admin/metrics
func AdminMetrics(c *gin.Context) {
	// Return basic metrics (in real implementation, integrate with Prometheus)
	metrics := gin.H{
		"uptime_seconds":     time.Since(startTime).Seconds(),
		"total_requests":     totalRequests,
		"active_connections": activeConnections,
		"memory_usage_mb":    getMemoryUsage(),
		"cpu_usage_percent":  getCPUUsage(),
		"timestamp":          time.Now(),
	}

	c.JSON(http.StatusOK, metrics)
}

// AdminConfig handles GET /api/v1/admin/config
func AdminConfig(c *gin.Context) {
	// Return non-sensitive configuration (in real implementation, filter sensitive data)
	config := gin.H{
		"server_port": 8080,
		"debug_mode":  true,
		"log_level":   "info",
		"api_version": middleware.GetAPIVersion(c),
		"timestamp":   time.Now(),
	}

	c.JSON(http.StatusOK, config)
}

// Global variables for metrics (in real implementation, use proper metrics collection)
var (
	startTime         = time.Now()
	totalRequests     = 0
	activeConnections = 0
)

// Helper functions for metrics (simplified implementations)
func getMemoryUsage() float64 {
	// In real implementation, use runtime.MemStats or system metrics
	return 128.5 // MB
}

func getCPUUsage() float64 {
	// In real implementation, use system metrics
	return 15.2 // percent
}
