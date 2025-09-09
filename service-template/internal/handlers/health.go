package handlers

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

type HealthStatus struct {
	Status    string            `json:"status"`
	Checks    map[string]string `json:"checks,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
}

// Startup returns ok when the service has finished initializing
func Startup(c *gin.Context) {
	// Check if service has completed initialization
	if !isServiceInitialized() {
		c.JSON(http.StatusServiceUnavailable, HealthStatus{
			Status:    "starting",
			Timestamp: time.Now(),
		})
		return
	}

	c.JSON(http.StatusOK, HealthStatus{
		Status:    "started",
		Timestamp: time.Now(),
	})
}

func isServiceInitialized() bool {
	// Add your initialization checks here
	// e.g., database migrations completed, caches warmed up, etc.
	return true
}

// Liveness returns basic ok when the process is running.
func Liveness(c *gin.Context) {
	c.JSON(http.StatusOK, HealthStatus{Status: "ok", Timestamp: time.Now()})
}

// Readiness returns ok when the service is ready to accept traffic.
// In the basic template, it mirrors liveness; future steps will add dependency checks.
func Readiness(c *gin.Context) {
	c.JSON(http.StatusOK, HealthStatus{Status: "ready", Timestamp: time.Now()})
}
