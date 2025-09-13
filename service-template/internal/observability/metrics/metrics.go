package metrics

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// Manager manages Prometheus metrics collection and exposition
type Manager struct {
	config   config.MetricsConfig
	registry *prometheus.Registry
	logger   *logrus.Logger

	// HTTP metrics
	httpRequestsTotal    *prometheus.CounterVec
	httpRequestDuration  *prometheus.HistogramVec
	httpRequestsInFlight prometheus.Gauge
	httpResponseSize     *prometheus.HistogramVec

	// Database metrics
	dbConnectionsOpen    *prometheus.GaugeVec
	dbConnectionsInUse   *prometheus.GaugeVec
	dbConnectionsIdle    *prometheus.GaugeVec
	dbQueryDuration      *prometheus.HistogramVec
	dbQueryTotal         *prometheus.CounterVec
	dbTransactionsTotal  *prometheus.CounterVec
	dbConnectionLifetime *prometheus.HistogramVec

	// Kafka metrics
	kafkaMessagesProduced *prometheus.CounterVec
	kafkaMessagesConsumed *prometheus.CounterVec
	kafkaMessageSize      *prometheus.HistogramVec
	kafkaProduceErrors    *prometheus.CounterVec
	kafkaConsumeErrors    *prometheus.CounterVec
	kafkaConsumerLag      *prometheus.GaugeVec

	// System metrics
	systemCpuUsage        prometheus.Gauge
	systemMemoryUsage     *prometheus.GaugeVec
	systemGoroutinesCount prometheus.Gauge
	systemGcDuration      prometheus.Summary

	// Custom business metrics
	customMetrics map[string]prometheus.Collector

	// Health metrics
	healthChecksTotal     *prometheus.CounterVec
	componentHealthStatus *prometheus.GaugeVec
	uptimeSeconds         prometheus.Counter
	buildInfo             *prometheus.GaugeVec

	server *http.Server
}

// NewManager creates a new metrics manager with the given configuration
func NewManager(cfg config.MetricsConfig, logger *logrus.Logger) (*Manager, error) {
	if !cfg.Enabled {
		logger.Info("Metrics collection disabled")
		return &Manager{config: cfg, logger: logger}, nil
	}

	registry := prometheus.NewRegistry()

	// Add Go runtime metrics
	registry.MustRegister(prometheus.NewGoCollector())
	registry.MustRegister(prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))

	m := &Manager{
		config:        cfg,
		registry:      registry,
		logger:        logger,
		customMetrics: make(map[string]prometheus.Collector),
	}

	if err := m.initializeMetrics(); err != nil {
		return nil, fmt.Errorf("failed to initialize metrics: %w", err)
	}

	logger.WithFields(logrus.Fields{
		"namespace": cfg.Namespace,
		"subsystem": cfg.Subsystem,
		"path":      cfg.Path,
		"port":      cfg.Port,
	}).Info("Metrics manager initialized")

	return m, nil
}

// initializeMetrics creates and registers all Prometheus metrics
func (m *Manager) initializeMetrics() error {
	labels := prometheus.Labels{}
	for k, v := range m.config.Labels {
		labels[k] = v
	}

	// HTTP metrics
	if m.config.HTTPMetrics {
		m.httpRequestsTotal = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "http_requests_total",
				Help:        "Total number of HTTP requests",
				ConstLabels: labels,
			},
			[]string{"method", "path", "status"},
		)

		m.httpRequestDuration = prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "http_request_duration_seconds",
				Help:        "Duration of HTTP requests in seconds",
				ConstLabels: labels,
				Buckets:     []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
			},
			[]string{"method", "path", "status"},
		)

		m.httpRequestsInFlight = prometheus.NewGauge(
			prometheus.GaugeOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "http_requests_in_flight",
				Help:        "Current number of HTTP requests in flight",
				ConstLabels: labels,
			},
		)

		m.httpResponseSize = prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "http_response_size_bytes",
				Help:        "Size of HTTP responses in bytes",
				ConstLabels: labels,
				Buckets:     []float64{100, 1000, 10000, 100000, 1000000, 10000000},
			},
			[]string{"method", "path", "status"},
		)

		m.registry.MustRegister(m.httpRequestsTotal)
		m.registry.MustRegister(m.httpRequestDuration)
		m.registry.MustRegister(m.httpRequestsInFlight)
		m.registry.MustRegister(m.httpResponseSize)
	}

	// Database metrics
	if m.config.DBMetrics {
		m.dbConnectionsOpen = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "db_connections_open",
				Help:        "Current number of open database connections",
				ConstLabels: labels,
			},
			[]string{"database", "instance"},
		)

		m.dbConnectionsInUse = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "db_connections_in_use",
				Help:        "Current number of database connections in use",
				ConstLabels: labels,
			},
			[]string{"database", "instance"},
		)

		m.dbConnectionsIdle = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "db_connections_idle",
				Help:        "Current number of idle database connections",
				ConstLabels: labels,
			},
			[]string{"database", "instance"},
		)

		m.dbQueryDuration = prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "db_query_duration_seconds",
				Help:        "Duration of database queries in seconds",
				ConstLabels: labels,
				Buckets:     []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
			},
			[]string{"database", "operation", "table"},
		)

		m.dbQueryTotal = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "db_queries_total",
				Help:        "Total number of database queries",
				ConstLabels: labels,
			},
			[]string{"database", "operation", "table", "status"},
		)

		m.dbTransactionsTotal = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "db_transactions_total",
				Help:        "Total number of database transactions",
				ConstLabels: labels,
			},
			[]string{"database", "status"},
		)

		m.dbConnectionLifetime = prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "db_connection_lifetime_seconds",
				Help:        "Lifetime of database connections in seconds",
				ConstLabels: labels,
				Buckets:     []float64{1, 10, 60, 300, 900, 1800, 3600, 7200, 14400},
			},
			[]string{"database", "instance"},
		)

		m.registry.MustRegister(m.dbConnectionsOpen)
		m.registry.MustRegister(m.dbConnectionsInUse)
		m.registry.MustRegister(m.dbConnectionsIdle)
		m.registry.MustRegister(m.dbQueryDuration)
		m.registry.MustRegister(m.dbQueryTotal)
		m.registry.MustRegister(m.dbTransactionsTotal)
		m.registry.MustRegister(m.dbConnectionLifetime)
	}

	// Kafka metrics
	if m.config.KafkaMetrics {
		m.kafkaMessagesProduced = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "kafka_messages_produced_total",
				Help:        "Total number of messages produced to Kafka",
				ConstLabels: labels,
			},
			[]string{"topic", "partition"},
		)

		m.kafkaMessagesConsumed = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "kafka_messages_consumed_total",
				Help:        "Total number of messages consumed from Kafka",
				ConstLabels: labels,
			},
			[]string{"topic", "partition", "consumer_group"},
		)

		m.kafkaMessageSize = prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "kafka_message_size_bytes",
				Help:        "Size of Kafka messages in bytes",
				ConstLabels: labels,
				Buckets:     []float64{100, 1000, 10000, 100000, 1000000},
			},
			[]string{"topic", "operation"},
		)

		m.kafkaProduceErrors = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "kafka_produce_errors_total",
				Help:        "Total number of Kafka produce errors",
				ConstLabels: labels,
			},
			[]string{"topic", "error_type"},
		)

		m.kafkaConsumeErrors = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "kafka_consume_errors_total",
				Help:        "Total number of Kafka consume errors",
				ConstLabels: labels,
			},
			[]string{"topic", "consumer_group", "error_type"},
		)

		m.kafkaConsumerLag = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace:   m.config.Namespace,
				Subsystem:   m.config.Subsystem,
				Name:        "kafka_consumer_lag",
				Help:        "Current lag of Kafka consumer",
				ConstLabels: labels,
			},
			[]string{"topic", "partition", "consumer_group"},
		)

		m.registry.MustRegister(m.kafkaMessagesProduced)
		m.registry.MustRegister(m.kafkaMessagesConsumed)
		m.registry.MustRegister(m.kafkaMessageSize)
		m.registry.MustRegister(m.kafkaProduceErrors)
		m.registry.MustRegister(m.kafkaConsumeErrors)
		m.registry.MustRegister(m.kafkaConsumerLag)
	}

	// System metrics
	m.systemCpuUsage = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace:   m.config.Namespace,
			Subsystem:   m.config.Subsystem,
			Name:        "system_cpu_usage_percent",
			Help:        "Current CPU usage percentage",
			ConstLabels: labels,
		},
	)

	m.systemMemoryUsage = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   m.config.Namespace,
			Subsystem:   m.config.Subsystem,
			Name:        "system_memory_usage_bytes",
			Help:        "Current memory usage in bytes",
			ConstLabels: labels,
		},
		[]string{"type"}, // heap, stack, sys, etc.
	)

	m.systemGoroutinesCount = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace:   m.config.Namespace,
			Subsystem:   m.config.Subsystem,
			Name:        "system_goroutines_count",
			Help:        "Current number of goroutines",
			ConstLabels: labels,
		},
	)

	m.systemGcDuration = prometheus.NewSummary(
		prometheus.SummaryOpts{
			Namespace:   m.config.Namespace,
			Subsystem:   m.config.Subsystem,
			Name:        "system_gc_duration_seconds",
			Help:        "Duration of garbage collection pauses",
			ConstLabels: labels,
			Objectives:  map[float64]float64{0.5: 0.05, 0.9: 0.01, 0.99: 0.001},
		},
	)

	// Health metrics
	m.healthChecksTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   m.config.Namespace,
			Subsystem:   m.config.Subsystem,
			Name:        "health_checks_total",
			Help:        "Total number of health checks",
			ConstLabels: labels,
		},
		[]string{"component", "status"},
	)

	m.componentHealthStatus = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   m.config.Namespace,
			Subsystem:   m.config.Subsystem,
			Name:        "component_health_status",
			Help:        "Health status of components (1 = healthy, 0 = unhealthy)",
			ConstLabels: labels,
		},
		[]string{"component", "instance"},
	)

	m.uptimeSeconds = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace:   m.config.Namespace,
			Subsystem:   m.config.Subsystem,
			Name:        "uptime_seconds_total",
			Help:        "Total uptime in seconds",
			ConstLabels: labels,
		},
	)

	m.buildInfo = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   m.config.Namespace,
			Subsystem:   m.config.Subsystem,
			Name:        "build_info",
			Help:        "Build information",
			ConstLabels: labels,
		},
		[]string{"version", "commit", "branch", "go_version"},
	)

	m.registry.MustRegister(m.systemCpuUsage)
	m.registry.MustRegister(m.systemMemoryUsage)
	m.registry.MustRegister(m.systemGoroutinesCount)
	m.registry.MustRegister(m.systemGcDuration)
	m.registry.MustRegister(m.healthChecksTotal)
	m.registry.MustRegister(m.componentHealthStatus)
	m.registry.MustRegister(m.uptimeSeconds)
	m.registry.MustRegister(m.buildInfo)

	return nil
}

// Start starts the metrics server if a separate port is configured
func (m *Manager) Start() error {
	if !m.config.Enabled || m.config.Port == 0 {
		return nil
	}

	mux := http.NewServeMux()
	mux.Handle(m.config.Path, promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
	}))

	m.server = &http.Server{
		Addr:    ":" + strconv.Itoa(m.config.Port),
		Handler: mux,
	}

	m.logger.WithField("addr", m.server.Addr).Info("Starting metrics server")

	go func() {
		if err := m.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			m.logger.WithError(err).Error("Metrics server failed")
		}
	}()

	// Start background metrics collection
	go m.collectSystemMetrics()

	return nil
}

// Stop stops the metrics server
func (m *Manager) Stop(ctx context.Context) error {
	if !m.config.Enabled || m.server == nil {
		return nil
	}

	m.logger.Info("Stopping metrics server")
	return m.server.Shutdown(ctx)
}

// GetHandler returns the Prometheus HTTP handler for embedding in the main server
func (m *Manager) GetHandler() http.Handler {
	if !m.config.Enabled {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		})
	}

	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
	})
}

// GetMiddleware returns Gin middleware for HTTP metrics collection
func (m *Manager) GetMiddleware() gin.HandlerFunc {
	if !m.config.Enabled || !m.config.HTTPMetrics {
		return gin.HandlerFunc(func(c *gin.Context) {
			c.Next()
		})
	}

	return gin.HandlerFunc(func(c *gin.Context) {
		start := time.Now()

		// Increment in-flight requests
		m.httpRequestsInFlight.Inc()
		defer m.httpRequestsInFlight.Dec()

		// Process request
		c.Next()

		duration := time.Since(start).Seconds()
		status := strconv.Itoa(c.Writer.Status())
		method := c.Request.Method
		path := c.FullPath()
		if path == "" {
			path = "unknown"
		}

		// Record metrics
		m.httpRequestsTotal.WithLabelValues(method, path, status).Inc()
		m.httpRequestDuration.WithLabelValues(method, path, status).Observe(duration)

		responseSize := float64(c.Writer.Size())
		if responseSize > 0 {
			m.httpResponseSize.WithLabelValues(method, path, status).Observe(responseSize)
		}
	})
}

// collectSystemMetrics collects system-level metrics periodically
func (m *Manager) collectSystemMetrics() {
	if !m.config.Enabled {
		return
	}

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	startTime := time.Now()

	for range ticker.C {
		// Update uptime
		m.uptimeSeconds.Add(30)

		// Update goroutines count
		m.systemGoroutinesCount.Set(float64(runtime.NumGoroutine()))

		// Update memory stats
		var memStats runtime.MemStats
		runtime.ReadMemStats(&memStats)

		m.systemMemoryUsage.WithLabelValues("heap_alloc").Set(float64(memStats.HeapAlloc))
		m.systemMemoryUsage.WithLabelValues("heap_sys").Set(float64(memStats.HeapSys))
		m.systemMemoryUsage.WithLabelValues("heap_idle").Set(float64(memStats.HeapIdle))
		m.systemMemoryUsage.WithLabelValues("heap_inuse").Set(float64(memStats.HeapInuse))
		m.systemMemoryUsage.WithLabelValues("stack_inuse").Set(float64(memStats.StackInuse))
		m.systemMemoryUsage.WithLabelValues("sys").Set(float64(memStats.Sys))

		// Set build info (once)
		if time.Since(startTime) < time.Minute {
			m.buildInfo.WithLabelValues("1.0.0", "unknown", "main", runtime.Version()).Set(1)
		}
	}
}

// RecordDBConnectionStats records database connection pool statistics
func (m *Manager) RecordDBConnectionStats(database, instance string, open, inUse, idle int) {
	if !m.config.Enabled || !m.config.DBMetrics {
		return
	}

	m.dbConnectionsOpen.WithLabelValues(database, instance).Set(float64(open))
	m.dbConnectionsInUse.WithLabelValues(database, instance).Set(float64(inUse))
	m.dbConnectionsIdle.WithLabelValues(database, instance).Set(float64(idle))
}

// RecordDBQuery records a database query
func (m *Manager) RecordDBQuery(database, operation, table string, duration time.Duration, err error) {
	if !m.config.Enabled || !m.config.DBMetrics {
		return
	}

	status := "success"
	if err != nil {
		status = "error"
	}

	m.dbQueryDuration.WithLabelValues(database, operation, table).Observe(duration.Seconds())
	m.dbQueryTotal.WithLabelValues(database, operation, table, status).Inc()
}

// RecordDBTransaction records a database transaction
func (m *Manager) RecordDBTransaction(database string, err error) {
	if !m.config.Enabled || !m.config.DBMetrics {
		return
	}

	status := "committed"
	if err != nil {
		status = "rolled_back"
	}

	m.dbTransactionsTotal.WithLabelValues(database, status).Inc()
}

// RecordKafkaProduced records a Kafka message production
func (m *Manager) RecordKafkaProduced(topic string, partition int, messageSize int, err error) {
	if !m.config.Enabled || !m.config.KafkaMetrics {
		return
	}

	partitionStr := strconv.Itoa(partition)

	if err != nil {
		errorType := "unknown"
		if err != nil {
			errorType = "produce_error"
		}
		m.kafkaProduceErrors.WithLabelValues(topic, errorType).Inc()
	} else {
		m.kafkaMessagesProduced.WithLabelValues(topic, partitionStr).Inc()
		m.kafkaMessageSize.WithLabelValues(topic, "produce").Observe(float64(messageSize))
	}
}

// RecordKafkaConsumed records a Kafka message consumption
func (m *Manager) RecordKafkaConsumed(topic string, partition int, consumerGroup string, messageSize int, err error) {
	if !m.config.Enabled || !m.config.KafkaMetrics {
		return
	}

	partitionStr := strconv.Itoa(partition)

	if err != nil {
		errorType := "unknown"
		if err != nil {
			errorType = "consume_error"
		}
		m.kafkaConsumeErrors.WithLabelValues(topic, consumerGroup, errorType).Inc()
	} else {
		m.kafkaMessagesConsumed.WithLabelValues(topic, partitionStr, consumerGroup).Inc()
		m.kafkaMessageSize.WithLabelValues(topic, "consume").Observe(float64(messageSize))
	}
}

// RecordHealthCheck records a health check result
func (m *Manager) RecordHealthCheck(component string, healthy bool) {
	if !m.config.Enabled {
		return
	}

	status := "healthy"
	statusValue := 1.0
	if !healthy {
		status = "unhealthy"
		statusValue = 0.0
	}

	m.healthChecksTotal.WithLabelValues(component, status).Inc()
	m.componentHealthStatus.WithLabelValues(component, "default").Set(statusValue)
}

// RegisterCustomMetric registers a custom business metric
func (m *Manager) RegisterCustomMetric(name string, metric prometheus.Collector) error {
	if !m.config.Enabled || !m.config.CustomMetrics {
		return nil
	}

	m.customMetrics[name] = metric
	return m.registry.Register(metric)
}

// GetCustomMetric retrieves a custom metric by name
func (m *Manager) GetCustomMetric(name string) (prometheus.Collector, bool) {
	metric, exists := m.customMetrics[name]
	return metric, exists
}
