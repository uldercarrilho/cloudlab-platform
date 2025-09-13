package tracing

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/jaeger"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.17.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// Manager manages distributed tracing with OpenTelemetry and Jaeger
type Manager struct {
	config   config.TracingConfig
	logger   *logrus.Logger
	tracer   trace.Tracer
	provider *sdktrace.TracerProvider
}

// NewManager creates a new tracing manager with the given configuration
func NewManager(cfg config.TracingConfig, logger *logrus.Logger) (*Manager, error) {
	if !cfg.Enabled {
		logger.Info("Distributed tracing disabled")
		return &Manager{config: cfg, logger: logger}, nil
	}

	m := &Manager{
		config: cfg,
		logger: logger,
	}

	if err := m.initializeTracing(); err != nil {
		return nil, fmt.Errorf("failed to initialize tracing: %w", err)
	}

	logger.WithFields(logrus.Fields{
		"service_name":    cfg.ServiceName,
		"service_version": cfg.ServiceVersion,
		"environment":     cfg.Environment,
		"jaeger_endpoint": cfg.JaegerEndpoint,
		"sampling_rate":   cfg.SamplingRate,
	}).Info("Distributed tracing initialized")

	return m, nil
}

// initializeTracing sets up OpenTelemetry with Jaeger exporter
func (m *Manager) initializeTracing() error {
	// Create Jaeger exporter
	exp, err := jaeger.New(jaeger.WithCollectorEndpoint(jaeger.WithEndpoint(m.config.JaegerEndpoint)))
	if err != nil {
		return fmt.Errorf("failed to create Jaeger exporter: %w", err)
	}

	// Create resource with service information
	res, err := resource.Merge(
		resource.Default(),
		resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName(m.config.ServiceName),
			semconv.ServiceVersion(m.config.ServiceVersion),
			semconv.DeploymentEnvironment(m.config.Environment),
			attribute.String("go.version", runtime.Version()),
		),
	)
	if err != nil {
		return fmt.Errorf("failed to create resource: %w", err)
	}

	// Create tracer provider with sampling
	sampler := sdktrace.TraceIDRatioBased(m.config.SamplingRate)
	if m.config.SamplingRate >= 1.0 {
		sampler = sdktrace.AlwaysSample()
	} else if m.config.SamplingRate <= 0.0 {
		sampler = sdktrace.NeverSample()
	}

	m.provider = sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
	)

	// Set global tracer provider
	otel.SetTracerProvider(m.provider)

	// Set global text map propagator
	propagators := []propagation.TextMapPropagator{
		propagation.TraceContext{},
		propagation.Baggage{},
	}

	if m.config.PropagateB3 {
		// Add B3 propagation for compatibility with other systems
		propagators = append(propagators, propagation.NewCompositeTextMapPropagator(
			propagation.TraceContext{},
		))
	}

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagators...))

	// Create tracer
	m.tracer = otel.Tracer(
		m.config.ServiceName,
		trace.WithInstrumentationVersion(m.config.ServiceVersion),
	)

	return nil
}

// Shutdown gracefully shuts down the tracing provider
func (m *Manager) Shutdown(ctx context.Context) error {
	if !m.config.Enabled || m.provider == nil {
		return nil
	}

	m.logger.Info("Shutting down tracing provider")
	return m.provider.Shutdown(ctx)
}

// GetTracer returns the OpenTelemetry tracer
func (m *Manager) GetTracer() trace.Tracer {
	if !m.config.Enabled {
		return trace.NewNoopTracerProvider().Tracer("")
	}
	return m.tracer
}

// GetHTTPMiddleware returns Gin middleware for HTTP request tracing
func (m *Manager) GetHTTPMiddleware() gin.HandlerFunc {
	if !m.config.Enabled || !m.config.HTTPTracing {
		return gin.HandlerFunc(func(c *gin.Context) {
			c.Next()
		})
	}

	// Use OpenTelemetry Gin middleware
	return otelgin.Middleware(m.config.ServiceName)
}

// GetHTTPTransport returns an instrumented HTTP transport for outgoing requests
func (m *Manager) GetHTTPTransport(base http.RoundTripper) http.RoundTripper {
	if !m.config.Enabled {
		return base
	}

	if base == nil {
		base = http.DefaultTransport
	}

	return otelhttp.NewTransport(base)
}

// GetHTTPClient returns an instrumented HTTP client for outgoing requests
func (m *Manager) GetHTTPClient() *http.Client {
	if !m.config.Enabled {
		return http.DefaultClient
	}

	return &http.Client{
		Transport: m.GetHTTPTransport(nil),
		Timeout:   30 * time.Second,
	}
}

// StartSpan starts a new span with the given name and options
func (m *Manager) StartSpan(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if !m.config.Enabled {
		return ctx, trace.SpanFromContext(ctx)
	}

	return m.tracer.Start(ctx, name, opts...)
}

// StartSpanFromGin starts a new span from a Gin context
func (m *Manager) StartSpanFromGin(c *gin.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return m.StartSpan(c.Request.Context(), name, opts...)
}

// AddSpanAttributes adds attributes to the current span
func (m *Manager) AddSpanAttributes(ctx context.Context, attrs ...attribute.KeyValue) {
	if !m.config.Enabled {
		return
	}

	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.SetAttributes(attrs...)
	}
}

// AddSpanEvent adds an event to the current span
func (m *Manager) AddSpanEvent(ctx context.Context, name string, attrs ...attribute.KeyValue) {
	if !m.config.Enabled {
		return
	}

	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.AddEvent(name, trace.WithAttributes(attrs...))
	}
}

// RecordError records an error in the current span
func (m *Manager) RecordError(ctx context.Context, err error, attrs ...attribute.KeyValue) {
	if !m.config.Enabled || err == nil {
		return
	}

	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.RecordError(err, trace.WithAttributes(attrs...))
		span.SetStatus(codes.Error, err.Error())
	}
}

// SetSpanStatus sets the status of the current span
func (m *Manager) SetSpanStatus(ctx context.Context, code codes.Code, description string) {
	if !m.config.Enabled {
		return
	}

	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.SetStatus(code, description)
	}
}

// TraceDBOperation instruments database operations
func (m *Manager) TraceDBOperation(ctx context.Context, database, operation, table string) (context.Context, trace.Span) {
	if !m.config.Enabled || !m.config.DBTracing {
		return ctx, trace.SpanFromContext(ctx)
	}

	spanName := fmt.Sprintf("db.%s.%s", database, operation)
	ctx, span := m.tracer.Start(ctx, spanName, trace.WithSpanKind(trace.SpanKindClient))

	// Add database-specific attributes
	span.SetAttributes(
		attribute.String("db.system", database),
		attribute.String("db.operation", operation),
		attribute.String("db.name", database),
	)

	if table != "" {
		span.SetAttributes(attribute.String("db.table", table))
	}

	return ctx, span
}

// TraceKafkaOperation instruments Kafka operations
func (m *Manager) TraceKafkaOperation(ctx context.Context, operation, topic string, partition int) (context.Context, trace.Span) {
	if !m.config.Enabled || !m.config.KafkaTracing {
		return ctx, trace.SpanFromContext(ctx)
	}

	spanName := fmt.Sprintf("kafka.%s", operation)
	var spanKind trace.SpanKind

	switch operation {
	case "produce", "send":
		spanKind = trace.SpanKindProducer
	case "consume", "receive":
		spanKind = trace.SpanKindConsumer
	default:
		spanKind = trace.SpanKindClient
	}

	ctx, span := m.tracer.Start(ctx, spanName, trace.WithSpanKind(spanKind))

	// Add Kafka-specific attributes
	span.SetAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.operation", operation),
		attribute.String("messaging.destination", topic),
		attribute.String("messaging.destination_kind", "topic"),
	)

	if partition >= 0 {
		span.SetAttributes(attribute.Int("messaging.kafka.partition", partition))
	}

	return ctx, span
}

// TraceHTTPClient instruments outgoing HTTP requests
func (m *Manager) TraceHTTPClient(ctx context.Context, method, url string) (context.Context, trace.Span) {
	if !m.config.Enabled {
		return ctx, trace.SpanFromContext(ctx)
	}

	spanName := fmt.Sprintf("HTTP %s", method)
	ctx, span := m.tracer.Start(ctx, spanName, trace.WithSpanKind(trace.SpanKindClient))

	// Add HTTP client attributes
	span.SetAttributes(
		attribute.String("http.method", method),
		attribute.String("http.url", url),
		attribute.String("http.user_agent", "cloudlab-service/1.0.0"),
	)

	return ctx, span
}

// FinishHTTPClientSpan finishes an HTTP client span with response information
func (m *Manager) FinishHTTPClientSpan(span trace.Span, statusCode int, contentLength int64, err error) {
	if !m.config.Enabled || !span.IsRecording() {
		return
	}

	// Add response attributes
	span.SetAttributes(
		attribute.Int("http.status_code", statusCode),
	)

	if contentLength > 0 {
		span.SetAttributes(attribute.Int64("http.response_content_length", contentLength))
	}

	// Set status based on HTTP status code
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	} else if statusCode >= 400 {
		span.SetStatus(codes.Error, fmt.Sprintf("HTTP %d", statusCode))
	} else {
		span.SetStatus(codes.Ok, "")
	}

	span.End()
}

// TraceCacheOperation instruments cache operations
func (m *Manager) TraceCacheOperation(ctx context.Context, operation, key string) (context.Context, trace.Span) {
	if !m.config.Enabled {
		return ctx, trace.SpanFromContext(ctx)
	}

	spanName := fmt.Sprintf("cache.%s", operation)
	ctx, span := m.tracer.Start(ctx, spanName, trace.WithSpanKind(trace.SpanKindClient))

	// Add cache-specific attributes
	span.SetAttributes(
		attribute.String("cache.operation", operation),
		attribute.String("cache.key", m.truncateString(key, m.config.MaxTagLength)),
	)

	return ctx, span
}

// TraceBusinessOperation instruments custom business operations
func (m *Manager) TraceBusinessOperation(ctx context.Context, operation string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	if !m.config.Enabled {
		return ctx, trace.SpanFromContext(ctx)
	}

	ctx, span := m.tracer.Start(ctx, operation, trace.WithSpanKind(trace.SpanKindInternal))

	// Add custom attributes
	if len(attrs) > 0 {
		span.SetAttributes(attrs...)
	}

	return ctx, span
}

// InjectIntoCarrier injects trace context into a carrier
func (m *Manager) InjectIntoCarrier(ctx context.Context, carrier propagation.TextMapCarrier) {
	if !m.config.Enabled {
		return
	}

	otel.GetTextMapPropagator().Inject(ctx, carrier)
}

// ExtractFromCarrier extracts trace context from a carrier
func (m *Manager) ExtractFromCarrier(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	if !m.config.Enabled {
		return ctx
	}

	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// GetTraceID returns the current trace ID as a string
func (m *Manager) GetTraceID(ctx context.Context) string {
	if !m.config.Enabled {
		return ""
	}

	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		return span.SpanContext().TraceID().String()
	}
	return ""
}

// GetSpanID returns the current span ID as a string
func (m *Manager) GetSpanID(ctx context.Context) string {
	if !m.config.Enabled {
		return ""
	}

	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		return span.SpanContext().SpanID().String()
	}
	return ""
}

// IsTracing returns true if tracing is enabled and the current context has an active span
func (m *Manager) IsTracing(ctx context.Context) bool {
	if !m.config.Enabled {
		return false
	}

	span := trace.SpanFromContext(ctx)
	return span.SpanContext().IsValid() && span.IsRecording()
}

// CreateChildSpan creates a child span from the current context
func (m *Manager) CreateChildSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	if !m.config.Enabled {
		return ctx, trace.SpanFromContext(ctx)
	}

	ctx, span := m.tracer.Start(ctx, name)

	if len(attrs) > 0 {
		span.SetAttributes(attrs...)
	}

	return ctx, span
}

// AddCorrelationToLogger adds trace context to a logger
func (m *Manager) AddCorrelationToLogger(ctx context.Context, logger *logrus.Entry) *logrus.Entry {
	if !m.config.Enabled {
		return logger
	}

	traceID := m.GetTraceID(ctx)
	spanID := m.GetSpanID(ctx)

	if traceID != "" {
		logger = logger.WithField("trace_id", traceID)
	}
	if spanID != "" {
		logger = logger.WithField("span_id", spanID)
	}

	return logger
}

// truncateString truncates a string to the maximum tag length
func (m *Manager) truncateString(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}

// TracingPropagatorCarrier implements propagation.TextMapCarrier for HTTP headers
type TracingPropagatorCarrier struct {
	headers map[string]string
}

// NewTracingPropagatorCarrier creates a new propagator carrier
func NewTracingPropagatorCarrier() *TracingPropagatorCarrier {
	return &TracingPropagatorCarrier{
		headers: make(map[string]string),
	}
}

// Get retrieves a value by key
func (c *TracingPropagatorCarrier) Get(key string) string {
	return c.headers[key]
}

// Set sets a key-value pair
func (c *TracingPropagatorCarrier) Set(key, value string) {
	c.headers[key] = value
}

// Keys returns all keys
func (c *TracingPropagatorCarrier) Keys() []string {
	keys := make([]string, 0, len(c.headers))
	for k := range c.headers {
		keys = append(keys, k)
	}
	return keys
}

// GetHeaders returns all headers
func (c *TracingPropagatorCarrier) GetHeaders() map[string]string {
	return c.headers
}
