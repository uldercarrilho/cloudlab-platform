package handlers

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
)

type HealthStatus struct {
	Status    string            `json:"status"`
	Checks    map[string]string `json:"checks,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
	Uptime    string            `json:"uptime,omitempty"`
}

// HealthDependencies holds the dependencies needed for health checks
type HealthDependencies struct {
	DatabaseManager *database.Manager
	StartTime       time.Time
}

var healthDeps *HealthDependencies

// SetHealthDependencies sets the global health dependencies
func SetHealthDependencies(deps *HealthDependencies) {
	healthDeps = deps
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
// Checks database connectivity and other dependencies.
func Readiness(c *gin.Context) {
	status := "ready"
	httpStatus := http.StatusOK
	checks := make(map[string]string)

	var uptime string
	if healthDeps != nil {
		uptime = time.Since(healthDeps.StartTime).String()
	}

	// Check database connectivity if enabled
	if healthDeps != nil && healthDeps.DatabaseManager != nil {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()

		if err := healthDeps.DatabaseManager.Health(ctx); err != nil {
			status = "not_ready"
			httpStatus = http.StatusServiceUnavailable
			checks["database"] = "failed: " + err.Error()
		} else {
			checks["database"] = "ok"
		}

		// Add database statistics if PostgreSQL is enabled
		if healthDeps.DatabaseManager.IsPostgreSQLEnabled() {
			stats := healthDeps.DatabaseManager.GetPostgreSQLStats()
			if enabled, ok := stats["enabled"].(bool); ok && enabled {
				if totalConns, ok := stats["total_conns"].(int32); ok {
					checks["database_connections"] = fmt.Sprintf("total: %d", totalConns)
				}
			}
		}

		// Add migration status if migrations are enabled
		if healthDeps.DatabaseManager.IsMigrationsEnabled() {
			if migrationStatus, err := healthDeps.DatabaseManager.GetMigrationStatus(); err == nil {
				if enabled, ok := migrationStatus["enabled"].(bool); ok && enabled {
					if version, ok := migrationStatus["version"].(uint); ok {
						if dirty, ok := migrationStatus["dirty"].(bool); ok {
							dirtyStatus := "clean"
							if dirty {
								dirtyStatus = "dirty"
								status = "not_ready"
								httpStatus = http.StatusServiceUnavailable
							}
							checks["migrations"] = fmt.Sprintf("version: %d (%s)", version, dirtyStatus)
						}
					}
				}
			} else {
				checks["migrations"] = "failed: " + err.Error()
				status = "not_ready"
				httpStatus = http.StatusServiceUnavailable
			}
		}

		// Add Redis status if enabled
		if healthDeps.DatabaseManager.IsRedisEnabled() {
			stats := healthDeps.DatabaseManager.GetRedisStats()
			if enabled, ok := stats["enabled"].(bool); ok && enabled {
				// Redis health is already checked in database health check above
				// Just add connection statistics
				if totalConns, ok := stats["total_conns"].(uint32); ok {
					checks["redis_connections"] = fmt.Sprintf("total: %d", totalConns)
				}
				if hits, ok := stats["hits"].(uint32); ok {
					if misses, ok := stats["misses"].(uint32); ok {
						if hits+misses > 0 {
							hitRatio := float64(hits) / float64(hits+misses) * 100
							checks["redis_cache"] = fmt.Sprintf("hit_ratio: %.1f%%", hitRatio)
						}
					}
				}
			}
		}

		// Add ClickHouse status if enabled
		if healthDeps.DatabaseManager.IsClickHouseEnabled() {
			stats := healthDeps.DatabaseManager.GetClickHouseStats()
			if enabled, ok := stats["enabled"].(bool); ok && enabled {
				// ClickHouse health is already checked in database health check above
				// Just add connection statistics
				if baseURL, ok := stats["base_url"].(string); ok {
					checks["clickhouse_endpoint"] = baseURL
				}
				if database, ok := stats["database"].(string); ok {
					checks["clickhouse_database"] = database
				}
				if secure, ok := stats["secure"].(bool); ok {
					secureStatus := "http"
					if secure {
						secureStatus = "https"
					}
					checks["clickhouse_protocol"] = secureStatus
				}
			}
		}

		// Add Elasticsearch status if enabled
		if healthDeps.DatabaseManager.IsElasticsearchEnabled() {
			stats := healthDeps.DatabaseManager.GetElasticsearchStats()
			if enabled, ok := stats["enabled"].(bool); ok && enabled {
				// Elasticsearch health is already checked in database health check above
				// Just add connection statistics
				if hosts, ok := stats["hosts"].([]string); ok && len(hosts) > 0 {
					checks["elasticsearch_hosts"] = fmt.Sprintf("%d host(s)", len(hosts))
				}
				if indexPrefix, ok := stats["index_prefix"].(string); ok {
					checks["elasticsearch_prefix"] = indexPrefix
				}
				if health, ok := stats["health"].(string); ok {
					checks["elasticsearch_cluster"] = health
				}
				if gzip, ok := stats["gzip"].(bool); ok {
					gzipStatus := "disabled"
					if gzip {
						gzipStatus = "enabled"
					}
					checks["elasticsearch_compression"] = gzipStatus
				}
			}
		}
	} else {
		checks["database"] = "disabled"

		// Check Redis independently if database is disabled but Redis is enabled
		if healthDeps.DatabaseManager.IsRedisEnabled() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			if err := healthDeps.DatabaseManager.Health(ctx); err != nil {
				status = "not_ready"
				httpStatus = http.StatusServiceUnavailable
				checks["redis"] = "failed: " + err.Error()
			} else {
				checks["redis"] = "ok"
				stats := healthDeps.DatabaseManager.GetRedisStats()
				if enabled, ok := stats["enabled"].(bool); ok && enabled {
					if totalConns, ok := stats["total_conns"].(uint32); ok {
						checks["redis_connections"] = fmt.Sprintf("total: %d", totalConns)
					}
				}
			}
		}

		// Check ClickHouse independently if database is disabled but ClickHouse is enabled
		if healthDeps.DatabaseManager.IsClickHouseEnabled() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			if err := healthDeps.DatabaseManager.Health(ctx); err != nil {
				status = "not_ready"
				httpStatus = http.StatusServiceUnavailable
				checks["clickhouse"] = "failed: " + err.Error()
			} else {
				checks["clickhouse"] = "ok"
				stats := healthDeps.DatabaseManager.GetClickHouseStats()
				if enabled, ok := stats["enabled"].(bool); ok && enabled {
					if baseURL, ok := stats["base_url"].(string); ok {
						checks["clickhouse_endpoint"] = baseURL
					}
				}
			}
		}
	}

	response := HealthStatus{
		Status:    status,
		Checks:    checks,
		Timestamp: time.Now(),
		Uptime:    uptime,
	}

	c.JSON(httpStatus, response)
}
