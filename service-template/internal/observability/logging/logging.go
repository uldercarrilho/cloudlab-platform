package logging

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/trace"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// Manager manages enhanced structured logging with correlation IDs and performance tracking
type Manager struct {
	config config.LoggingConfig
	logger *logrus.Logger

	// Performance tracking
	slowQueryThreshold time.Duration
}

// CorrelationIDKey is the context key for correlation IDs
type CorrelationIDKey struct{}

// RequestLoggerKey is the context key for request-specific loggers
type RequestLoggerKey struct{}

// NewManager creates a new logging manager with the given configuration
func NewManager(cfg config.LoggingConfig, baseLogger *logrus.Logger) (*Manager, error) {
	m := &Manager{
		config:             cfg,
		logger:             baseLogger,
		slowQueryThreshold: time.Duration(cfg.SlowQueryMs) * time.Millisecond,
	}

	if err := m.configureLogger(); err != nil {
		return nil, fmt.Errorf("failed to configure logger: %w", err)
	}

	baseLogger.WithFields(logrus.Fields{
		"correlation_id":   cfg.CorrelationID,
		"request_logging":  cfg.RequestLogging,
		"response_logging": cfg.ResponseLogging,
		"performance_log":  cfg.PerformanceLog,
		"log_format":       cfg.LogFormat,
		"log_output":       cfg.LogOutput,
	}).Info("Enhanced structured logging initialized")

	return m, nil
}

// configureLogger sets up the logger based on configuration
func (m *Manager) configureLogger() error {
	// Set log format
	switch m.config.LogFormat {
	case "json":
		m.logger.SetFormatter(&logrus.JSONFormatter{
			TimestampFormat: time.RFC3339Nano,
			FieldMap: logrus.FieldMap{
				logrus.FieldKeyTime:  "timestamp",
				logrus.FieldKeyLevel: "level",
				logrus.FieldKeyMsg:   "message",
				logrus.FieldKeyFunc:  "function",
				logrus.FieldKeyFile:  "file",
			},
		})
	case "text":
		m.logger.SetFormatter(&logrus.TextFormatter{
			TimestampFormat: time.RFC3339,
			FullTimestamp:   true,
		})
	default:
		return fmt.Errorf("unsupported log format: %s", m.config.LogFormat)
	}

	// Set log output
	switch m.config.LogOutput {
	case "stdout":
		m.logger.SetOutput(os.Stdout)
	case "file":
		if m.config.LogFile == "" {
			return fmt.Errorf("log file path required when output is 'file'")
		}
		file, err := os.OpenFile(m.config.LogFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
		if err != nil {
			return fmt.Errorf("failed to open log file: %w", err)
		}
		m.logger.SetOutput(file)
	case "both":
		if m.config.LogFile == "" {
			return fmt.Errorf("log file path required when output is 'both'")
		}
		file, err := os.OpenFile(m.config.LogFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
		if err != nil {
			return fmt.Errorf("failed to open log file: %w", err)
		}
		m.logger.SetOutput(io.MultiWriter(os.Stdout, file))
	default:
		return fmt.Errorf("unsupported log output: %s", m.config.LogOutput)
	}

	return nil
}

// GetLogger returns the base logger
func (m *Manager) GetLogger() *logrus.Logger {
	return m.logger
}

// WithCorrelationID adds correlation ID to context and returns enhanced logger
func (m *Manager) WithCorrelationID(ctx context.Context, correlationID string) (context.Context, *logrus.Entry) {
	if correlationID == "" {
		correlationID = uuid.New().String()
	}

	ctx = context.WithValue(ctx, CorrelationIDKey{}, correlationID)
	entry := m.logger.WithField("correlation_id", correlationID)

	return ctx, entry
}

// GetCorrelationID retrieves correlation ID from context
func (m *Manager) GetCorrelationID(ctx context.Context) string {
	if correlationID, ok := ctx.Value(CorrelationIDKey{}).(string); ok {
		return correlationID
	}
	return ""
}

// FromContext creates a logger entry from context with correlation ID and trace information
func (m *Manager) FromContext(ctx context.Context) *logrus.Entry {
	entry := logrus.NewEntry(m.logger)

	// Add correlation ID if present
	if correlationID := m.GetCorrelationID(ctx); correlationID != "" {
		entry = entry.WithField("correlation_id", correlationID)
	}

	// Add tracing information if available
	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		entry = entry.WithFields(logrus.Fields{
			"trace_id": span.SpanContext().TraceID().String(),
			"span_id":  span.SpanContext().SpanID().String(),
		})
	}

	return entry
}

// GetRequestLoggerMiddleware returns Gin middleware for request logging
func (m *Manager) GetRequestLoggerMiddleware() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		if !m.config.RequestLogging {
			c.Next()
			return
		}

		start := time.Now()
		correlationID := c.GetHeader("X-Correlation-ID")
		if correlationID == "" {
			correlationID = uuid.New().String()
			c.Header("X-Correlation-ID", correlationID)
		}

		// Add correlation ID to context
		ctx, _ := m.WithCorrelationID(c.Request.Context(), correlationID)
		c.Request = c.Request.WithContext(ctx)

		// Create request logger
		requestLogger := m.FromContext(ctx).WithFields(logrus.Fields{
			"method":     c.Request.Method,
			"path":       c.Request.URL.Path,
			"query":      c.Request.URL.RawQuery,
			"user_agent": c.Request.UserAgent(),
			"remote_ip":  c.ClientIP(),
			"request_id": correlationID,
		})

		// Log request
		if m.config.RequestLogging {
			requestLogger.Info("Request started")
		}

		// Store logger in context for handlers
		c.Set("logger", requestLogger)

		// Process request
		c.Next()

		// Calculate duration
		duration := time.Since(start)

		// Get response details
		status := c.Writer.Status()
		responseSize := c.Writer.Size()

		// Log response
		responseLogger := requestLogger.WithFields(logrus.Fields{
			"status":        status,
			"response_size": responseSize,
			"duration_ms":   duration.Milliseconds(),
			"duration":      duration.String(),
		})

		// Log performance if enabled
		if m.config.PerformanceLog {
			responseLogger = responseLogger.WithFields(logrus.Fields{
				"performance": map[string]interface{}{
					"duration_ns": duration.Nanoseconds(),
					"duration_ms": duration.Milliseconds(),
					"status":      status,
					"size":        responseSize,
				},
			})
		}

		// Log response based on status
		switch {
		case status >= 500:
			responseLogger.Error("Request completed with server error")
		case status >= 400:
			responseLogger.Warn("Request completed with client error")
		case status >= 300:
			responseLogger.Info("Request completed with redirect")
		default:
			responseLogger.Info("Request completed successfully")
		}

		// Log slow requests
		if m.config.PerformanceLog && duration > m.slowQueryThreshold {
			responseLogger.WithField("slow_request", true).Warn("Slow request detected")
		}
	})
}

// LogDBOperation logs database operations with performance tracking
func (m *Manager) LogDBOperation(ctx context.Context, database, operation, table string, duration time.Duration, err error) {
	if !m.config.PerformanceLog {
		return
	}

	logger := m.FromContext(ctx).WithFields(logrus.Fields{
		"component":   "database",
		"database":    database,
		"operation":   operation,
		"table":       table,
		"duration":    duration.String(),
		"duration_ms": duration.Milliseconds(),
	})

	if err != nil {
		logger.WithError(err).Error("Database operation failed")
	} else if duration > m.slowQueryThreshold {
		logger.WithField("slow_query", true).Warn("Slow database query detected")
	} else {
		logger.Debug("Database operation completed")
	}
}

// LogKafkaOperation logs Kafka operations with performance tracking
func (m *Manager) LogKafkaOperation(ctx context.Context, operation, topic string, partition int, messageSize int, duration time.Duration, err error) {
	if !m.config.PerformanceLog {
		return
	}

	logger := m.FromContext(ctx).WithFields(logrus.Fields{
		"component":    "kafka",
		"operation":    operation,
		"topic":        topic,
		"partition":    partition,
		"message_size": messageSize,
		"duration":     duration.String(),
		"duration_ms":  duration.Milliseconds(),
	})

	if err != nil {
		logger.WithError(err).Error("Kafka operation failed")
	} else {
		logger.Debug("Kafka operation completed")
	}
}

// LogCacheOperation logs cache operations with performance tracking
func (m *Manager) LogCacheOperation(ctx context.Context, operation, key string, hit bool, duration time.Duration, err error) {
	if !m.config.PerformanceLog {
		return
	}

	logger := m.FromContext(ctx).WithFields(logrus.Fields{
		"component":   "cache",
		"operation":   operation,
		"key":         key,
		"hit":         hit,
		"duration":    duration.String(),
		"duration_ms": duration.Milliseconds(),
	})

	if err != nil {
		logger.WithError(err).Error("Cache operation failed")
	} else {
		logger.Debug("Cache operation completed")
	}
}

// LogHTTPClient logs outgoing HTTP requests with performance tracking
func (m *Manager) LogHTTPClient(ctx context.Context, method, url string, statusCode int, duration time.Duration, err error) {
	if !m.config.PerformanceLog {
		return
	}

	logger := m.FromContext(ctx).WithFields(logrus.Fields{
		"component":   "http_client",
		"method":      method,
		"url":         url,
		"status_code": statusCode,
		"duration":    duration.String(),
		"duration_ms": duration.Milliseconds(),
	})

	if err != nil {
		logger.WithError(err).Error("HTTP client request failed")
	} else if statusCode >= 500 {
		logger.Error("HTTP client request completed with server error")
	} else if statusCode >= 400 {
		logger.Warn("HTTP client request completed with client error")
	} else {
		logger.Debug("HTTP client request completed successfully")
	}
}

// LogBusinessOperation logs custom business operations
func (m *Manager) LogBusinessOperation(ctx context.Context, operation string, duration time.Duration, success bool, metadata map[string]interface{}) {
	if !m.config.PerformanceLog {
		return
	}

	logger := m.FromContext(ctx).WithFields(logrus.Fields{
		"component":   "business",
		"operation":   operation,
		"success":     success,
		"duration":    duration.String(),
		"duration_ms": duration.Milliseconds(),
	})

	// Add metadata if provided
	if metadata != nil {
		logger = logger.WithFields(metadata)
	}

	if success {
		logger.Info("Business operation completed successfully")
	} else {
		logger.Error("Business operation failed")
	}
}

// LogError logs errors with context and correlation information
func (m *Manager) LogError(ctx context.Context, err error, component string, metadata map[string]interface{}) {
	if !m.config.ErrorLogging || err == nil {
		return
	}

	logger := m.FromContext(ctx).WithFields(logrus.Fields{
		"component": component,
		"error":     err.Error(),
	})

	// Add metadata if provided
	if metadata != nil {
		logger = logger.WithFields(metadata)
	}

	logger.Error("Error occurred")
}

// LogHealthCheck logs health check results
func (m *Manager) LogHealthCheck(ctx context.Context, component string, healthy bool, duration time.Duration, details map[string]interface{}) {
	logger := m.FromContext(ctx).WithFields(logrus.Fields{
		"component":   "health_check",
		"target":      component,
		"healthy":     healthy,
		"duration":    duration.String(),
		"duration_ms": duration.Milliseconds(),
	})

	// Add details if provided
	if details != nil {
		logger = logger.WithFields(details)
	}

	if healthy {
		logger.Debug("Health check passed")
	} else {
		logger.Warn("Health check failed")
	}
}

// LogStartup logs application startup events
func (m *Manager) LogStartup(component string, version string, metadata map[string]interface{}) {
	logger := m.logger.WithFields(logrus.Fields{
		"component": component,
		"version":   version,
		"startup":   true,
	})

	// Add metadata if provided
	if metadata != nil {
		logger = logger.WithFields(metadata)
	}

	logger.Info("Component started")
}

// LogShutdown logs application shutdown events
func (m *Manager) LogShutdown(component string, duration time.Duration, metadata map[string]interface{}) {
	logger := m.logger.WithFields(logrus.Fields{
		"component":   component,
		"shutdown":    true,
		"duration":    duration.String(),
		"duration_ms": duration.Milliseconds(),
	})

	// Add metadata if provided
	if metadata != nil {
		logger = logger.WithFields(metadata)
	}

	logger.Info("Component stopped")
}

// AddPermanentFields adds permanent fields to all log entries
func (m *Manager) AddPermanentFields(fields logrus.Fields) {
	// Create a new logger with permanent fields
	newLogger := logrus.New()
	newLogger.Level = m.logger.Level
	newLogger.Out = m.logger.Out
	newLogger.Formatter = m.logger.Formatter

	// Add permanent fields as a hook
	newLogger.AddHook(&PermanentFieldsHook{fields: fields})

	m.logger = newLogger
}

// PermanentFieldsHook adds permanent fields to all log entries
type PermanentFieldsHook struct {
	fields logrus.Fields
}

// Fire adds permanent fields to log entries
func (h *PermanentFieldsHook) Fire(entry *logrus.Entry) error {
	for k, v := range h.fields {
		if _, exists := entry.Data[k]; !exists {
			entry.Data[k] = v
		}
	}
	return nil
}

// Levels returns the log levels this hook applies to
func (h *PermanentFieldsHook) Levels() []logrus.Level {
	return logrus.AllLevels
}

// GetLoggerFromGin retrieves the logger from Gin context
func GetLoggerFromGin(c *gin.Context) *logrus.Entry {
	if logger, exists := c.Get("logger"); exists {
		if entry, ok := logger.(*logrus.Entry); ok {
			return entry
		}
	}
	return logrus.NewEntry(logrus.StandardLogger())
}

// SetCorrelationIDInGin sets correlation ID in Gin context
func SetCorrelationIDInGin(c *gin.Context, correlationID string) {
	if correlationID == "" {
		correlationID = uuid.New().String()
	}
	c.Header("X-Correlation-ID", correlationID)
	c.Set("correlation_id", correlationID)
}

// GetCorrelationIDFromGin retrieves correlation ID from Gin context
func GetCorrelationIDFromGin(c *gin.Context) string {
	if correlationID, exists := c.Get("correlation_id"); exists {
		if id, ok := correlationID.(string); ok {
			return id
		}
	}
	return c.GetHeader("X-Correlation-ID")
}
