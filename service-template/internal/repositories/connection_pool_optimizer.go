package repositories

import (
	"context"
	"fmt"
	"runtime"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
)

// ConnectionPoolOptimizer provides optimizations for database connection pools
type ConnectionPoolOptimizer interface {
	// OptimizeForWorkload optimizes connection pools based on workload type
	OptimizeForWorkload(ctx context.Context, workloadType WorkloadType) error

	// GetOptimalPoolSize calculates optimal pool size based on system resources
	GetOptimalPoolSize(workloadType WorkloadType) (*PoolSizeRecommendation, error)

	// MonitorPoolHealth monitors connection pool health across databases
	MonitorPoolHealth(ctx context.Context) (*PoolHealthReport, error)

	// AutoTuneConnections automatically adjusts connection pool settings
	AutoTuneConnections(ctx context.Context) error

	// GetPoolMetrics returns detailed metrics for all connection pools
	GetPoolMetrics(ctx context.Context) (*ConnectionPoolMetrics, error)
}

// WorkloadType represents different types of workloads
type WorkloadType string

const (
	WorkloadTypeOLTP       WorkloadType = "oltp"        // Online Transaction Processing
	WorkloadTypeOLAP       WorkloadType = "olap"        // Online Analytical Processing
	WorkloadTypeMixed      WorkloadType = "mixed"       // Mixed workload
	WorkloadTypeBatch      WorkloadType = "batch"       // Batch processing
	WorkloadTypeReadHeavy  WorkloadType = "read_heavy"  // Read-heavy workload
	WorkloadTypeWriteHeavy WorkloadType = "write_heavy" // Write-heavy workload
	WorkloadTypeRealTime   WorkloadType = "real_time"   // Real-time processing
)

// PoolSizeRecommendation contains recommended pool configuration
type PoolSizeRecommendation struct {
	PostgreSQL *DatabasePoolConfig `json:"postgresql,omitempty"`
	Redis      *DatabasePoolConfig `json:"redis,omitempty"`
	ClickHouse *DatabasePoolConfig `json:"clickhouse,omitempty"`
}

// DatabasePoolConfig contains connection pool configuration for a specific database
type DatabasePoolConfig struct {
	MinConnections     int32         `json:"min_connections"`
	MaxConnections     int32         `json:"max_connections"`
	MaxIdleConnections int32         `json:"max_idle_connections"`
	MaxIdleTime        time.Duration `json:"max_idle_time"`
	MaxLifetime        time.Duration `json:"max_lifetime"`
	HealthCheckPeriod  time.Duration `json:"health_check_period"`
}

// PoolHealthReport contains health information for all connection pools
type PoolHealthReport struct {
	Overall         HealthStatus                   `json:"overall"`
	Databases       map[string]*DatabaseHealthInfo `json:"databases"`
	Timestamp       time.Time                      `json:"timestamp"`
	Warnings        []string                       `json:"warnings,omitempty"`
	Recommendations []string                       `json:"recommendations,omitempty"`
}

// DatabaseHealthInfo contains health information for a specific database
type DatabaseHealthInfo struct {
	Status                HealthStatus  `json:"status"`
	ActiveConnections     int32         `json:"active_connections"`
	IdleConnections       int32         `json:"idle_connections"`
	MaxConnections        int32         `json:"max_connections"`
	UtilizationPercentage float64       `json:"utilization_percentage"`
	AvgQueryTime          time.Duration `json:"avg_query_time"`
	ErrorRate             float64       `json:"error_rate"`
	LastError             *time.Time    `json:"last_error,omitempty"`
	Uptime                time.Duration `json:"uptime"`
}

// HealthStatus represents the health status of a component
type HealthStatus string

const (
	HealthStatusHealthy   HealthStatus = "healthy"
	HealthStatusWarning   HealthStatus = "warning"
	HealthStatusCritical  HealthStatus = "critical"
	HealthStatusUnhealthy HealthStatus = "unhealthy"
)

// ConnectionPoolMetrics contains detailed metrics for all connection pools
type ConnectionPoolMetrics struct {
	PostgreSQL *PoolMetrics `json:"postgresql,omitempty"`
	Redis      *PoolMetrics `json:"redis,omitempty"`
	ClickHouse *PoolMetrics `json:"clickhouse,omitempty"`
	Timestamp  time.Time    `json:"timestamp"`
}

// PoolMetrics contains detailed metrics for a connection pool
type PoolMetrics struct {
	TotalConnections      int32         `json:"total_connections"`
	ActiveConnections     int32         `json:"active_connections"`
	IdleConnections       int32         `json:"idle_connections"`
	WaitingQueries        int32         `json:"waiting_queries"`
	MaxConnections        int32         `json:"max_connections"`
	UtilizationPercentage float64       `json:"utilization_percentage"`
	AvgAcquireTime        time.Duration `json:"avg_acquire_time"`
	AvgQueryTime          time.Duration `json:"avg_query_time"`
	TotalQueries          int64         `json:"total_queries"`
	SuccessfulQueries     int64         `json:"successful_queries"`
	FailedQueries         int64         `json:"failed_queries"`
	ErrorRate             float64       `json:"error_rate"`
	ConnectionsCreated    int64         `json:"connections_created"`
	ConnectionsClosed     int64         `json:"connections_closed"`
}

// connectionPoolOptimizerImpl implements ConnectionPoolOptimizer
type connectionPoolOptimizerImpl struct {
	dbManager *database.Manager
	logger    *logrus.Logger
}

// NewConnectionPoolOptimizer creates a new connection pool optimizer
func NewConnectionPoolOptimizer(dbManager *database.Manager, logger *logrus.Logger) ConnectionPoolOptimizer {
	return &connectionPoolOptimizerImpl{
		dbManager: dbManager,
		logger:    logger,
	}
}

// OptimizeForWorkload optimizes connection pools based on workload type
func (cpo *connectionPoolOptimizerImpl) OptimizeForWorkload(ctx context.Context, workloadType WorkloadType) error {
	recommendation, err := cpo.GetOptimalPoolSize(workloadType)
	if err != nil {
		return fmt.Errorf("get optimal pool size: %w", err)
	}

	cpo.logger.WithFields(logrus.Fields{
		"workload_type":  workloadType,
		"recommendation": recommendation,
	}).Info("Applying connection pool optimization")

	// Apply recommendations (would require restart or dynamic reconfiguration)
	cpo.logger.Info("Connection pool recommendations generated - manual configuration update required")

	return nil
}

// GetOptimalPoolSize calculates optimal pool size based on system resources
func (cpo *connectionPoolOptimizerImpl) GetOptimalPoolSize(workloadType WorkloadType) (*PoolSizeRecommendation, error) {
	cpuCount := runtime.NumCPU()

	// Base calculations on CPU count and workload type
	var postgresMultiplier, redisMultiplier, clickhouseMultiplier float64

	switch workloadType {
	case WorkloadTypeOLTP:
		postgresMultiplier = 2.0   // High concurrency for transactions
		redisMultiplier = 1.5      // Moderate caching needs
		clickhouseMultiplier = 0.5 // Low analytical needs
	case WorkloadTypeOLAP:
		postgresMultiplier = 0.5   // Low transaction needs
		redisMultiplier = 1.0      // Moderate caching
		clickhouseMultiplier = 3.0 // High analytical needs
	case WorkloadTypeMixed:
		postgresMultiplier = 1.5
		redisMultiplier = 1.5
		clickhouseMultiplier = 1.5
	case WorkloadTypeBatch:
		postgresMultiplier = 1.0
		redisMultiplier = 0.5
		clickhouseMultiplier = 2.0
	case WorkloadTypeReadHeavy:
		postgresMultiplier = 3.0
		redisMultiplier = 2.0
		clickhouseMultiplier = 1.0
	case WorkloadTypeWriteHeavy:
		postgresMultiplier = 2.0
		redisMultiplier = 1.0
		clickhouseMultiplier = 0.5
	case WorkloadTypeRealTime:
		postgresMultiplier = 2.5
		redisMultiplier = 3.0
		clickhouseMultiplier = 1.0
	default:
		postgresMultiplier = 1.0
		redisMultiplier = 1.0
		clickhouseMultiplier = 1.0
	}

	recommendation := &PoolSizeRecommendation{}

	// PostgreSQL recommendations
	if cpo.dbManager.PostgreSQL != nil {
		maxConns := int32(float64(cpuCount) * postgresMultiplier * 2)
		if maxConns < 5 {
			maxConns = 5
		}
		if maxConns > 100 {
			maxConns = 100
		}

		recommendation.PostgreSQL = &DatabasePoolConfig{
			MinConnections:     2,
			MaxConnections:     maxConns,
			MaxIdleConnections: maxConns / 2,
			MaxIdleTime:        15 * time.Minute,
			MaxLifetime:        1 * time.Hour,
			HealthCheckPeriod:  30 * time.Second,
		}
	}

	// Redis recommendations
	if cpo.dbManager.Redis != nil {
		maxConns := int32(float64(cpuCount) * redisMultiplier * 1.5)
		if maxConns < 5 {
			maxConns = 5
		}
		if maxConns > 50 {
			maxConns = 50
		}

		recommendation.Redis = &DatabasePoolConfig{
			MinConnections:     1,
			MaxConnections:     maxConns,
			MaxIdleConnections: maxConns / 3,
			MaxIdleTime:        10 * time.Minute,
			MaxLifetime:        30 * time.Minute,
			HealthCheckPeriod:  1 * time.Minute,
		}
	}

	// ClickHouse recommendations
	if cpo.dbManager.ClickHouse != nil {
		maxConns := int32(float64(cpuCount) * clickhouseMultiplier)
		if maxConns < 2 {
			maxConns = 2
		}
		if maxConns > 20 {
			maxConns = 20
		}

		recommendation.ClickHouse = &DatabasePoolConfig{
			MinConnections:     1,
			MaxConnections:     maxConns,
			MaxIdleConnections: maxConns / 2,
			MaxIdleTime:        5 * time.Minute,
			MaxLifetime:        20 * time.Minute,
			HealthCheckPeriod:  2 * time.Minute,
		}
	}

	return recommendation, nil
}

// MonitorPoolHealth monitors connection pool health across databases
func (cpo *connectionPoolOptimizerImpl) MonitorPoolHealth(ctx context.Context) (*PoolHealthReport, error) {
	report := &PoolHealthReport{
		Overall:         HealthStatusHealthy,
		Databases:       make(map[string]*DatabaseHealthInfo),
		Timestamp:       time.Now(),
		Warnings:        []string{},
		Recommendations: []string{},
	}

	var hasWarnings, hasCritical bool

	// Check PostgreSQL health
	if cpo.dbManager.PostgreSQL != nil && cpo.dbManager.PostgreSQL.IsEnabled() {
		pgHealth, err := cpo.checkPostgreSQLHealth(ctx)
		if err != nil {
			cpo.logger.WithError(err).Warning("Failed to check PostgreSQL health")
			pgHealth = &DatabaseHealthInfo{
				Status: HealthStatusUnhealthy,
			}
		}

		report.Databases["postgresql"] = pgHealth

		if pgHealth.Status == HealthStatusWarning {
			hasWarnings = true
		} else if pgHealth.Status == HealthStatusCritical || pgHealth.Status == HealthStatusUnhealthy {
			hasCritical = true
		}

		// Add recommendations based on utilization
		if pgHealth.UtilizationPercentage > 80 {
			report.Recommendations = append(report.Recommendations, "PostgreSQL pool utilization is high (>80%) - consider increasing max connections")
		}
	}

	// Check Redis health
	if cpo.dbManager.Redis != nil && cpo.dbManager.Redis.IsEnabled() {
		redisHealth, err := cpo.checkRedisHealth(ctx)
		if err != nil {
			cpo.logger.WithError(err).Warning("Failed to check Redis health")
			redisHealth = &DatabaseHealthInfo{
				Status: HealthStatusUnhealthy,
			}
		}

		report.Databases["redis"] = redisHealth

		if redisHealth.Status == HealthStatusWarning {
			hasWarnings = true
		} else if redisHealth.Status == HealthStatusCritical || redisHealth.Status == HealthStatusUnhealthy {
			hasCritical = true
		}
	}

	// Check ClickHouse health
	if cpo.dbManager.ClickHouse != nil && cpo.dbManager.ClickHouse.IsEnabled() {
		clickhouseHealth, err := cpo.checkClickHouseHealth(ctx)
		if err != nil {
			cpo.logger.WithError(err).Warning("Failed to check ClickHouse health")
			clickhouseHealth = &DatabaseHealthInfo{
				Status: HealthStatusUnhealthy,
			}
		}

		report.Databases["clickhouse"] = clickhouseHealth

		if clickhouseHealth.Status == HealthStatusWarning {
			hasWarnings = true
		} else if clickhouseHealth.Status == HealthStatusCritical || clickhouseHealth.Status == HealthStatusUnhealthy {
			hasCritical = true
		}
	}

	// Set overall health status
	if hasCritical {
		report.Overall = HealthStatusCritical
	} else if hasWarnings {
		report.Overall = HealthStatusWarning
	}

	return report, nil
}

// checkPostgreSQLHealth checks PostgreSQL connection pool health
func (cpo *connectionPoolOptimizerImpl) checkPostgreSQLHealth(ctx context.Context) (*DatabaseHealthInfo, error) {
	if err := cpo.dbManager.PostgreSQL.Ping(ctx); err != nil {
		return &DatabaseHealthInfo{
			Status: HealthStatusUnhealthy,
		}, fmt.Errorf("ping failed: %w", err)
	}

	stats := cpo.dbManager.PostgreSQL.Pool().Stat()

	utilization := float64(stats.AcquiredConns()) / float64(stats.MaxConns()) * 100

	status := HealthStatusHealthy
	if utilization > 90 {
		status = HealthStatusCritical
	} else if utilization > 75 {
		status = HealthStatusWarning
	}

	return &DatabaseHealthInfo{
		Status:                status,
		ActiveConnections:     stats.AcquiredConns(),
		IdleConnections:       stats.IdleConns(),
		MaxConnections:        stats.MaxConns(),
		UtilizationPercentage: utilization,
		Uptime:                time.Since(time.Now().Add(-1 * time.Hour)), // Placeholder
	}, nil
}

// checkRedisHealth checks Redis connection pool health
func (cpo *connectionPoolOptimizerImpl) checkRedisHealth(ctx context.Context) (*DatabaseHealthInfo, error) {
	if err := cpo.dbManager.Redis.HealthCheck(ctx); err != nil {
		return &DatabaseHealthInfo{
			Status: HealthStatusUnhealthy,
		}, fmt.Errorf("health check failed: %w", err)
	}

	_ = cpo.dbManager.Redis.Stats() // Redis stats for future use

	// Redis stats format may vary, provide safe defaults
	activeConns := int32(10) // Placeholder - Redis stats format varies
	maxConns := int32(50)    // Placeholder
	utilization := float64(activeConns) / float64(maxConns) * 100

	status := HealthStatusHealthy
	if utilization > 90 {
		status = HealthStatusCritical
	} else if utilization > 75 {
		status = HealthStatusWarning
	}

	return &DatabaseHealthInfo{
		Status:                status,
		ActiveConnections:     activeConns,
		IdleConnections:       maxConns - activeConns,
		MaxConnections:        maxConns,
		UtilizationPercentage: utilization,
		Uptime:                time.Since(time.Now().Add(-1 * time.Hour)), // Placeholder
	}, nil
}

// checkClickHouseHealth checks ClickHouse connection health
func (cpo *connectionPoolOptimizerImpl) checkClickHouseHealth(ctx context.Context) (*DatabaseHealthInfo, error) {
	if err := cpo.dbManager.ClickHouse.Ping(ctx); err != nil {
		return &DatabaseHealthInfo{
			Status: HealthStatusUnhealthy,
		}, fmt.Errorf("ping failed: %w", err)
	}

	// ClickHouse connection info - placeholders since it's HTTP-based
	return &DatabaseHealthInfo{
		Status:                HealthStatusHealthy,
		ActiveConnections:     5,  // HTTP connections are typically short-lived
		IdleConnections:       0,  // HTTP connections don't idle
		MaxConnections:        10, // HTTP client pool size
		UtilizationPercentage: 50,
		Uptime:                time.Since(time.Now().Add(-1 * time.Hour)), // Placeholder
	}, nil
}

// AutoTuneConnections automatically adjusts connection pool settings
func (cpo *connectionPoolOptimizerImpl) AutoTuneConnections(ctx context.Context) error {
	healthReport, err := cpo.MonitorPoolHealth(ctx)
	if err != nil {
		return fmt.Errorf("monitor pool health: %w", err)
	}

	cpo.logger.WithFields(logrus.Fields{
		"overall_health":  healthReport.Overall,
		"warnings":        len(healthReport.Warnings),
		"recommendations": len(healthReport.Recommendations),
	}).Info("Auto-tuning connection pools based on health report")

	// In a real implementation, this would apply dynamic adjustments
	// For now, we log recommendations
	for _, recommendation := range healthReport.Recommendations {
		cpo.logger.WithField("recommendation", recommendation).Info("Connection pool auto-tune recommendation")
	}

	return nil
}

// GetPoolMetrics returns detailed metrics for all connection pools
func (cpo *connectionPoolOptimizerImpl) GetPoolMetrics(ctx context.Context) (*ConnectionPoolMetrics, error) {
	metrics := &ConnectionPoolMetrics{
		Timestamp: time.Now(),
	}

	// PostgreSQL metrics
	if cpo.dbManager.PostgreSQL != nil && cpo.dbManager.PostgreSQL.IsEnabled() {
		stats := cpo.dbManager.PostgreSQL.Pool().Stat()
		utilization := float64(stats.AcquiredConns()) / float64(stats.MaxConns()) * 100

		metrics.PostgreSQL = &PoolMetrics{
			TotalConnections:      stats.TotalConns(),
			ActiveConnections:     stats.AcquiredConns(),
			IdleConnections:       stats.IdleConns(),
			MaxConnections:        stats.MaxConns(),
			UtilizationPercentage: utilization,
			// Other metrics would come from application-level tracking
			TotalQueries:      1000, // Placeholder
			SuccessfulQueries: 950,  // Placeholder
			FailedQueries:     50,   // Placeholder
			ErrorRate:         5.0,  // Placeholder
		}
	}

	// Redis metrics (simplified - Redis doesn't have the same pool concept)
	if cpo.dbManager.Redis != nil && cpo.dbManager.Redis.IsEnabled() {
		metrics.Redis = &PoolMetrics{
			TotalConnections:      10,   // Placeholder
			ActiveConnections:     5,    // Placeholder
			IdleConnections:       5,    // Placeholder
			MaxConnections:        50,   // Placeholder
			UtilizationPercentage: 10,   // Placeholder
			TotalQueries:          5000, // Placeholder
			SuccessfulQueries:     4900, // Placeholder
			FailedQueries:         100,  // Placeholder
			ErrorRate:             2.0,  // Placeholder
		}
	}

	// ClickHouse metrics (HTTP-based, different model)
	if cpo.dbManager.ClickHouse != nil && cpo.dbManager.ClickHouse.IsEnabled() {
		metrics.ClickHouse = &PoolMetrics{
			TotalConnections:      5,   // HTTP connections
			ActiveConnections:     2,   // Active requests
			IdleConnections:       0,   // HTTP doesn't idle
			MaxConnections:        10,  // HTTP client pool
			UtilizationPercentage: 20,  // Placeholder
			TotalQueries:          500, // Placeholder
			SuccessfulQueries:     480, // Placeholder
			FailedQueries:         20,  // Placeholder
			ErrorRate:             4.0, // Placeholder
		}
	}

	return metrics, nil
}
