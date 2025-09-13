package observability

import (
	"context"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/observability/logging"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/observability/metrics"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/observability/profiling"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/observability/tracing"
)

// Manager manages all observability components (metrics, tracing, logging, profiling)
type Manager struct {
	config config.ObservabilityConfig
	logger *logrus.Logger

	Metrics   *metrics.Manager
	Tracing   *tracing.Manager
	Logging   *logging.Manager
	Profiling *profiling.Manager
}

// NewManager creates a new observability manager that coordinates all observability components
func NewManager(cfg config.ObservabilityConfig, logger *logrus.Logger) (*Manager, error) {
	m := &Manager{
		config: cfg,
		logger: logger,
	}

	var err error

	// Initialize logging manager first (needed by other components)
	m.Logging, err = logging.NewManager(cfg.Logging, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize logging manager: %w", err)
	}

	// Initialize tracing manager
	m.Tracing, err = tracing.NewManager(cfg.Tracing, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize tracing manager: %w", err)
	}

	// Initialize metrics manager
	m.Metrics, err = metrics.NewManager(cfg.Metrics, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize metrics manager: %w", err)
	}

	// Initialize profiling manager
	m.Profiling, err = profiling.NewManager(cfg.Profiling, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize profiling manager: %w", err)
	}

	logger.Info("Observability manager initialized successfully")

	return m, nil
}

// Start starts all observability components
func (m *Manager) Start() error {
	// Start metrics server if configured
	if err := m.Metrics.Start(); err != nil {
		return fmt.Errorf("failed to start metrics manager: %w", err)
	}

	// Start profiling server if configured
	if err := m.Profiling.Start(); err != nil {
		return fmt.Errorf("failed to start profiling manager: %w", err)
	}

	m.logger.Info("All observability components started")
	return nil
}

// Stop gracefully stops all observability components
func (m *Manager) Stop(ctx context.Context) error {
	var lastErr error

	// Stop profiling server
	if err := m.Profiling.Stop(ctx); err != nil {
		m.logger.WithError(err).Error("Failed to stop profiling manager")
		lastErr = err
	}

	// Stop metrics server
	if err := m.Metrics.Stop(ctx); err != nil {
		m.logger.WithError(err).Error("Failed to stop metrics manager")
		lastErr = err
	}

	// Shutdown tracing provider
	if err := m.Tracing.Shutdown(ctx); err != nil {
		m.logger.WithError(err).Error("Failed to shutdown tracing manager")
		lastErr = err
	}

	if lastErr == nil {
		m.logger.Info("All observability components stopped successfully")
	}

	return lastErr
}

// RegisterWithGin registers all observability middleware and endpoints with Gin
func (m *Manager) RegisterWithGin(r *gin.Engine) {
	// Add logging middleware (should be first)
	if m.config.Logging.RequestLogging {
		r.Use(m.Logging.GetRequestLoggerMiddleware())
	}

	// Add tracing middleware
	if m.config.Tracing.Enabled && m.config.Tracing.HTTPTracing {
		r.Use(m.Tracing.GetHTTPMiddleware())
	}

	// Add metrics middleware
	if m.config.Metrics.Enabled && m.config.Metrics.HTTPMetrics {
		r.Use(m.Metrics.GetMiddleware())
	}

	// Register observability endpoints
	obs := r.Group("/observability")
	{
		// Health check endpoint
		if m.config.HealthCheck.Enabled {
			obs.GET("/health", m.getHealthHandler())
			obs.GET("/health/detailed", m.getDetailedHealthHandler())
		}

		// Metrics endpoint (if not on separate port)
		if m.config.Metrics.Enabled && m.config.Metrics.Port == 0 {
			obs.GET(m.config.Metrics.Path, gin.WrapH(m.Metrics.GetHandler()))
		}

		// Info endpoint
		obs.GET("/info", m.getInfoHandler())
		obs.GET("/config", m.getConfigHandler())
	}

	// Register profiling endpoints (if not on separate port)
	if m.config.Profiling.Enabled && m.config.Profiling.Port == 0 {
		m.Profiling.RegisterWithGin(r)
	}

	m.logger.Info("Observability endpoints registered with Gin")
}

// getHealthHandler returns basic health check handler
func (m *Manager) getHealthHandler() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		ctx := c.Request.Context()

		health := map[string]interface{}{
			"status":    "ok",
			"timestamp": "2025-01-01T00:00:00Z", // Replace with actual time
		}

		// Record health check metrics
		m.Metrics.RecordHealthCheck("service", true)

		// Log health check
		m.Logging.LogHealthCheck(ctx, "service", true, 0, nil)

		c.JSON(http.StatusOK, health)
	})
}

// getDetailedHealthHandler returns detailed health check handler
func (m *Manager) getDetailedHealthHandler() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		ctx := c.Request.Context()

		health := map[string]interface{}{
			"status":    "ok",
			"timestamp": "2025-01-01T00:00:00Z", // Replace with actual time
			"components": map[string]interface{}{
				"metrics":   m.config.Metrics.Enabled,
				"tracing":   m.config.Tracing.Enabled,
				"logging":   true, // Always enabled
				"profiling": m.config.Profiling.Enabled,
			},
			"system": m.Profiling.GetRuntimeStats(),
		}

		// Add trace information if available
		if traceID := m.Tracing.GetTraceID(ctx); traceID != "" {
			health["trace_id"] = traceID
		}

		// Record detailed health check
		m.Metrics.RecordHealthCheck("service_detailed", true)
		m.Logging.LogHealthCheck(ctx, "service_detailed", true, 0, health)

		c.JSON(http.StatusOK, health)
	})
}

// getInfoHandler returns service information handler
func (m *Manager) getInfoHandler() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		info := map[string]interface{}{
			"service": map[string]interface{}{
				"name":        m.config.Tracing.ServiceName,
				"version":     m.config.Tracing.ServiceVersion,
				"environment": m.config.Tracing.Environment,
			},
			"observability": map[string]interface{}{
				"metrics_enabled":   m.config.Metrics.Enabled,
				"tracing_enabled":   m.config.Tracing.Enabled,
				"profiling_enabled": m.config.Profiling.Enabled,
				"health_checks":     m.config.HealthCheck.Enabled,
			},
			"runtime":   m.Profiling.GetRuntimeInfo(),
			"timestamp": "2025-01-01T00:00:00Z", // Replace with actual time
		}

		c.JSON(http.StatusOK, info)
	})
}

// getConfigHandler returns observability configuration handler
func (m *Manager) getConfigHandler() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		// Return sanitized configuration (no sensitive data)
		config := map[string]interface{}{
			"metrics": map[string]interface{}{
				"enabled":       m.config.Metrics.Enabled,
				"path":          m.config.Metrics.Path,
				"namespace":     m.config.Metrics.Namespace,
				"subsystem":     m.config.Metrics.Subsystem,
				"http_metrics":  m.config.Metrics.HTTPMetrics,
				"db_metrics":    m.config.Metrics.DBMetrics,
				"kafka_metrics": m.config.Metrics.KafkaMetrics,
			},
			"tracing": map[string]interface{}{
				"enabled":       m.config.Tracing.Enabled,
				"service_name":  m.config.Tracing.ServiceName,
				"environment":   m.config.Tracing.Environment,
				"sampling_rate": m.config.Tracing.SamplingRate,
				"http_tracing":  m.config.Tracing.HTTPTracing,
				"db_tracing":    m.config.Tracing.DBTracing,
				"kafka_tracing": m.config.Tracing.KafkaTracing,
			},
			"logging": map[string]interface{}{
				"correlation_id":   m.config.Logging.CorrelationID,
				"request_logging":  m.config.Logging.RequestLogging,
				"response_logging": m.config.Logging.ResponseLogging,
				"performance_log":  m.config.Logging.PerformanceLog,
				"log_format":       m.config.Logging.LogFormat,
			},
			"profiling": map[string]interface{}{
				"enabled":           m.config.Profiling.Enabled,
				"path":              m.config.Profiling.Path,
				"cpu_profile":       m.config.Profiling.CPUProfile,
				"mem_profile":       m.config.Profiling.MemProfile,
				"goroutine_profile": m.config.Profiling.GoroutineProfile,
			},
			"timestamp": "2025-01-01T00:00:00Z", // Replace with actual time
		}

		c.JSON(http.StatusOK, config)
	})
}

// GetHTTPClient returns an HTTP client instrumented with tracing
func (m *Manager) GetHTTPClient() *http.Client {
	return m.Tracing.GetHTTPClient()
}

// GetHTTPTransport returns an HTTP transport instrumented with tracing
func (m *Manager) GetHTTPTransport(base http.RoundTripper) http.RoundTripper {
	return m.Tracing.GetHTTPTransport(base)
}

// IsEnabled returns whether any observability feature is enabled
func (m *Manager) IsEnabled() bool {
	return m.config.Metrics.Enabled ||
		m.config.Tracing.Enabled ||
		m.config.Profiling.Enabled ||
		m.config.HealthCheck.Enabled
}

// GetConfig returns the observability configuration
func (m *Manager) GetConfig() config.ObservabilityConfig {
	return m.config
}

// Middleware combines all observability middleware into one
func (m *Manager) Middleware() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		// Apply logging middleware
		if m.config.Logging.RequestLogging {
			m.Logging.GetRequestLoggerMiddleware()(c)
		}

		// Apply tracing middleware if not already applied
		if m.config.Tracing.Enabled && m.config.Tracing.HTTPTracing {
			m.Tracing.GetHTTPMiddleware()(c)
		}

		// Apply metrics middleware if not already applied
		if m.config.Metrics.Enabled && m.config.Metrics.HTTPMetrics {
			m.Metrics.GetMiddleware()(c)
		}

		c.Next()
	})
}

// Health represents a health check result
type Health struct {
	Status     string                 `json:"status"`
	Timestamp  string                 `json:"timestamp"`
	Components map[string]interface{} `json:"components,omitempty"`
	System     interface{}            `json:"system,omitempty"`
	TraceID    string                 `json:"trace_id,omitempty"`
	SpanID     string                 `json:"span_id,omitempty"`
}
