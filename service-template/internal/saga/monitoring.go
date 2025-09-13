package saga

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"

	kafkamanager "github.com/uldercarrilho/cloudlab/platform/service-template/internal/kafka"
)

// SagaMonitor provides monitoring and debugging support for sagas
type SagaMonitor struct {
	kafkaManager *kafkamanager.Manager
	stateManager *StateManager
	config       *SagaConfig
	logger       *logrus.Logger

	// Monitoring components
	metricsCollector *MetricsCollector
	eventTracker     *EventTracker
	auditLogger      *AuditLogger
	alertManager     *AlertManager

	// Kafka components
	producer *kafka.Writer

	// Runtime state
	isInitialized bool
	shutdownChan  chan struct{}
	mutex         sync.RWMutex
}

// MetricsCollector collects and aggregates saga metrics
type MetricsCollector struct {
	metrics   *SagaMetrics
	snapshots []*SagaMetricsSnapshot
	mutex     sync.RWMutex
}

// SagaMetricsSnapshot represents a point-in-time snapshot of saga metrics
type SagaMetricsSnapshot struct {
	Timestamp  time.Time     `json:"timestamp"`
	Metrics    *SagaMetrics  `json:"metrics"`
	WindowSize time.Duration `json:"window_size"`
}

// EventTracker tracks saga events for debugging and analysis
type EventTracker struct {
	events    []*TrackedEvent
	maxEvents int
	mutex     sync.RWMutex
}

// TrackedEvent represents a tracked saga event with additional context
type TrackedEvent struct {
	ID          string                 `json:"id"`
	SagaID      string                 `json:"saga_id"`
	StepID      string                 `json:"step_id,omitempty"`
	EventType   SagaEventType          `json:"event_type"`
	Timestamp   time.Time              `json:"timestamp"`
	Duration    time.Duration          `json:"duration,omitempty"`
	ServiceName string                 `json:"service_name,omitempty"`
	Action      string                 `json:"action,omitempty"`
	Success     bool                   `json:"success"`
	Error       string                 `json:"error,omitempty"`
	Data        map[string]interface{} `json:"data,omitempty"`
	Context     map[string]interface{} `json:"context,omitempty"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
}

// AuditLogger handles audit logging for saga operations
type AuditLogger struct {
	auditLogs []*SagaAuditLog
	maxLogs   int
	mutex     sync.RWMutex
}

// AlertManager handles alerts for saga issues
type AlertManager struct {
	alerts    []*SagaAlert
	rules     []*AlertRule
	maxAlerts int
	mutex     sync.RWMutex
}

// SagaAlert represents an alert about saga issues
type SagaAlert struct {
	ID          string                 `json:"id"`
	RuleID      string                 `json:"rule_id"`
	SagaID      string                 `json:"saga_id,omitempty"`
	Severity    AlertSeverity          `json:"severity"`
	Title       string                 `json:"title"`
	Description string                 `json:"description"`
	Timestamp   time.Time              `json:"timestamp"`
	Resolved    bool                   `json:"resolved"`
	ResolvedAt  *time.Time             `json:"resolved_at,omitempty"`
	Data        map[string]interface{} `json:"data,omitempty"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
}

// AlertSeverity defines alert severity levels
type AlertSeverity string

const (
	AlertSeverityInfo     AlertSeverity = "info"
	AlertSeverityWarning  AlertSeverity = "warning"
	AlertSeverityError    AlertSeverity = "error"
	AlertSeverityCritical AlertSeverity = "critical"
)

// AlertRule defines rules for generating alerts
type AlertRule struct {
	ID             string                 `json:"id"`
	Name           string                 `json:"name"`
	Description    string                 `json:"description"`
	Severity       AlertSeverity          `json:"severity"`
	Conditions     []AlertCondition       `json:"conditions"`
	Enabled        bool                   `json:"enabled"`
	CooldownPeriod time.Duration          `json:"cooldown_period"`
	LastTriggered  *time.Time             `json:"last_triggered,omitempty"`
	Metadata       map[string]interface{} `json:"metadata,omitempty"`
}

// AlertCondition defines conditions that trigger alerts
type AlertCondition struct {
	Field      string        `json:"field"`
	Operator   string        `json:"operator"` // gt, lt, eq, contains, etc.
	Value      interface{}   `json:"value"`
	WindowSize time.Duration `json:"window_size,omitempty"`
}

// NewSagaMonitor creates a new saga monitor
func NewSagaMonitor(
	kafkaManager *kafkamanager.Manager,
	stateManager *StateManager,
	config *SagaConfig,
	logger *logrus.Logger,
) (*SagaMonitor, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	monitor := &SagaMonitor{
		kafkaManager: kafkaManager,
		stateManager: stateManager,
		config:       config,
		logger:       logger,
		shutdownChan: make(chan struct{}),
	}

	// Initialize monitoring components
	monitor.metricsCollector = NewMetricsCollector()
	monitor.eventTracker = NewEventTracker(10000) // Track up to 10k events
	monitor.auditLogger = NewAuditLogger(5000)    // Keep up to 5k audit logs
	monitor.alertManager = NewAlertManager(1000)  // Keep up to 1k alerts

	// Initialize Kafka producer if available
	if kafkaManager != nil && kafkaManager.IsEnabled() {
		if err := monitor.initializeKafkaComponents(); err != nil {
			return nil, fmt.Errorf("failed to initialize Kafka components: %w", err)
		}
	}

	// Load default alert rules
	monitor.loadDefaultAlertRules()

	return monitor, nil
}

// initializeKafkaComponents sets up Kafka producer for monitoring events
func (sm *SagaMonitor) initializeKafkaComponents() error {
	var err error

	// Get producer for monitoring events
	sm.producer, err = sm.kafkaManager.GetProducer(sm.config.MonitoringTopic)
	if err != nil {
		return fmt.Errorf("failed to get monitoring producer: %w", err)
	}

	sm.logger.Info("Saga monitoring Kafka components initialized")
	return nil
}

// loadDefaultAlertRules loads built-in alert rules
func (sm *SagaMonitor) loadDefaultAlertRules() {
	// High failure rate alert
	highFailureRule := &AlertRule{
		ID:          "high-saga-failure-rate",
		Name:        "High Saga Failure Rate",
		Description: "Alert when saga failure rate exceeds threshold",
		Severity:    AlertSeverityError,
		Conditions: []AlertCondition{
			{
				Field:      "failure_rate",
				Operator:   "gt",
				Value:      0.1, // 10% failure rate
				WindowSize: 10 * time.Minute,
			},
		},
		Enabled:        true,
		CooldownPeriod: 5 * time.Minute,
	}

	// Long running saga alert
	longRunningRule := &AlertRule{
		ID:          "long-running-saga",
		Name:        "Long Running Saga",
		Description: "Alert when saga runs longer than expected",
		Severity:    AlertSeverityWarning,
		Conditions: []AlertCondition{
			{
				Field:      "avg_duration",
				Operator:   "gt",
				Value:      300, // 5 minutes
				WindowSize: 5 * time.Minute,
			},
		},
		Enabled:        true,
		CooldownPeriod: 10 * time.Minute,
	}

	// Stuck saga alert
	stuckSagaRule := &AlertRule{
		ID:          "stuck-saga",
		Name:        "Stuck Saga Detected",
		Description: "Alert when saga is stuck in running state",
		Severity:    AlertSeverityCritical,
		Conditions: []AlertCondition{
			{
				Field:      "max_step_duration",
				Operator:   "gt",
				Value:      1800, // 30 minutes
				WindowSize: 1 * time.Minute,
			},
		},
		Enabled:        true,
		CooldownPeriod: 15 * time.Minute,
	}

	// High compensation rate alert
	highCompensationRule := &AlertRule{
		ID:          "high-compensation-rate",
		Name:        "High Compensation Rate",
		Description: "Alert when compensation rate is unusually high",
		Severity:    AlertSeverityWarning,
		Conditions: []AlertCondition{
			{
				Field:      "compensation_rate",
				Operator:   "gt",
				Value:      0.05, // 5% compensation rate
				WindowSize: 15 * time.Minute,
			},
		},
		Enabled:        true,
		CooldownPeriod: 10 * time.Minute,
	}

	sm.alertManager.AddAlertRule(highFailureRule)
	sm.alertManager.AddAlertRule(longRunningRule)
	sm.alertManager.AddAlertRule(stuckSagaRule)
	sm.alertManager.AddAlertRule(highCompensationRule)

	sm.logger.WithField("rules_count", 4).Info("Default alert rules loaded")
}

// RecordSagaEvent records a saga event for monitoring
func (sm *SagaMonitor) RecordSagaEvent(ctx context.Context, sagaID string, eventType SagaEventType, description string, data interface{}) error {
	event := &TrackedEvent{
		ID:        uuid.New().String(),
		SagaID:    sagaID,
		EventType: eventType,
		Timestamp: time.Now().UTC(),
		Success:   true,
		Data:      make(map[string]interface{}),
	}

	// Add event data
	if data != nil {
		eventBytes, _ := json.Marshal(data)
		json.Unmarshal(eventBytes, &event.Data)
	}

	// Record event
	sm.eventTracker.AddEvent(event)

	// Create audit log entry
	auditLog := &SagaAuditLog{
		ID:        uuid.New().String(),
		SagaID:    sagaID,
		Action:    string(eventType),
		Details:   map[string]interface{}{"description": description},
		Timestamp: time.Now().UTC(),
	}
	sm.auditLogger.AddAuditLog(auditLog)

	// Publish to Kafka if enabled
	if sm.config.TracingEnabled && sm.producer != nil {
		return sm.publishMonitoringEvent(ctx, event)
	}

	return nil
}

// RecordSagaStepEvent records a saga step event
func (sm *SagaMonitor) RecordSagaStepEvent(ctx context.Context, sagaID, stepID string, eventType SagaEventType, duration time.Duration, success bool, err error) error {
	event := &TrackedEvent{
		ID:        uuid.New().String(),
		SagaID:    sagaID,
		StepID:    stepID,
		EventType: eventType,
		Timestamp: time.Now().UTC(),
		Duration:  duration,
		Success:   success,
	}

	if err != nil {
		event.Error = err.Error()
	}

	sm.eventTracker.AddEvent(event)

	// Update metrics
	sm.metricsCollector.RecordStepEvent(success, duration)

	// Check for alerts
	sm.checkAlertConditions(event)

	// Publish to Kafka if enabled
	if sm.config.TracingEnabled && sm.producer != nil {
		return sm.publishMonitoringEvent(ctx, event)
	}

	return nil
}

// publishMonitoringEvent publishes a monitoring event to Kafka
func (sm *SagaMonitor) publishMonitoringEvent(ctx context.Context, event *TrackedEvent) error {
	eventBytes, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal monitoring event: %w", err)
	}

	message := kafka.Message{
		Key:   []byte(event.SagaID),
		Value: eventBytes,
		Headers: []kafka.Header{
			{Key: "event-type", Value: []byte(event.EventType)},
			{Key: "saga-id", Value: []byte(event.SagaID)},
			{Key: "step-id", Value: []byte(event.StepID)},
		},
	}

	return sm.producer.WriteMessages(ctx, message)
}

// checkAlertConditions checks if any alert conditions are met
func (sm *SagaMonitor) checkAlertConditions(event *TrackedEvent) {
	if !sm.config.MetricsEnabled {
		return
	}

	// Get current metrics
	metrics := sm.metricsCollector.GetCurrentMetrics()

	// Check each alert rule
	for _, rule := range sm.alertManager.GetActiveRules() {
		if sm.evaluateAlertRule(rule, metrics, event) {
			alert := &SagaAlert{
				ID:          uuid.New().String(),
				RuleID:      rule.ID,
				SagaID:      event.SagaID,
				Severity:    rule.Severity,
				Title:       rule.Name,
				Description: fmt.Sprintf("%s - %s", rule.Description, event.Error),
				Timestamp:   time.Now().UTC(),
				Data: map[string]interface{}{
					"event_id":   event.ID,
					"event_type": event.EventType,
					"step_id":    event.StepID,
				},
			}

			sm.alertManager.AddAlert(alert)
			sm.logger.WithFields(logrus.Fields{
				"alert_id": alert.ID,
				"rule_id":  rule.ID,
				"saga_id":  event.SagaID,
				"severity": alert.Severity,
			}).Warning("Saga alert triggered")

			// Update rule last triggered
			now := time.Now().UTC()
			rule.LastTriggered = &now
		}
	}
}

// evaluateAlertRule evaluates if an alert rule should trigger
func (sm *SagaMonitor) evaluateAlertRule(rule *AlertRule, metrics *SagaMetrics, event *TrackedEvent) bool {
	// Check cooldown period
	if rule.LastTriggered != nil {
		if time.Since(*rule.LastTriggered) < rule.CooldownPeriod {
			return false
		}
	}

	// Evaluate all conditions
	for _, condition := range rule.Conditions {
		if !sm.evaluateAlertCondition(condition, metrics, event) {
			return false
		}
	}

	return true
}

// evaluateAlertCondition evaluates a single alert condition
func (sm *SagaMonitor) evaluateAlertCondition(condition AlertCondition, metrics *SagaMetrics, event *TrackedEvent) bool {
	var fieldValue interface{}

	// Get field value from metrics or event
	switch condition.Field {
	case "failure_rate":
		if metrics.TotalSagas > 0 {
			fieldValue = float64(metrics.FailedSagas) / float64(metrics.TotalSagas)
		} else {
			fieldValue = 0.0
		}
	case "compensation_rate":
		if metrics.TotalSagas > 0 {
			fieldValue = float64(metrics.CompensatedSagas) / float64(metrics.TotalSagas)
		} else {
			fieldValue = 0.0
		}
	case "avg_duration":
		fieldValue = metrics.AverageCompletionTime.Seconds()
	case "max_step_duration":
		fieldValue = event.Duration.Seconds()
	default:
		return false
	}

	// Evaluate condition
	return sm.evaluateConditionOperator(condition.Operator, fieldValue, condition.Value)
}

// evaluateConditionOperator evaluates a condition operator
func (sm *SagaMonitor) evaluateConditionOperator(operator string, actual, expected interface{}) bool {
	switch operator {
	case "gt":
		if actualFloat, ok := actual.(float64); ok {
			if expectedFloat, ok := expected.(float64); ok {
				return actualFloat > expectedFloat
			}
		}
	case "lt":
		if actualFloat, ok := actual.(float64); ok {
			if expectedFloat, ok := expected.(float64); ok {
				return actualFloat < expectedFloat
			}
		}
	case "eq":
		return actual == expected
	case "neq":
		return actual != expected
	}
	return false
}

// CollectMetrics collects current saga metrics
func (sm *SagaMonitor) CollectMetrics(ctx context.Context) error {
	if !sm.config.MetricsEnabled || sm.stateManager == nil {
		return nil
	}

	// Get current statistics from state manager
	stats, err := sm.stateManager.GetSagaStatistics(ctx)
	if err != nil {
		return fmt.Errorf("failed to collect saga statistics: %w", err)
	}

	// Update metrics collector
	sm.metricsCollector.UpdateMetrics(stats)

	// Create metrics snapshot
	snapshot := &SagaMetricsSnapshot{
		Timestamp:  time.Now().UTC(),
		Metrics:    stats,
		WindowSize: 5 * time.Minute,
	}

	sm.metricsCollector.AddSnapshot(snapshot)

	sm.logger.Debug("Saga metrics collected")
	return nil
}

// GetDashboardData returns data for saga monitoring dashboard
func (sm *SagaMonitor) GetDashboardData(ctx context.Context) (map[string]interface{}, error) {
	dashboard := map[string]interface{}{
		"timestamp": time.Now().UTC(),
	}

	// Current metrics
	if sm.config.MetricsEnabled {
		dashboard["metrics"] = sm.metricsCollector.GetCurrentMetrics()
		dashboard["snapshots"] = sm.metricsCollector.GetRecentSnapshots(20)
	}

	// Recent events
	dashboard["recent_events"] = sm.eventTracker.GetRecentEvents(50)

	// Active alerts
	dashboard["active_alerts"] = sm.alertManager.GetActiveAlerts()

	// Recent audit logs
	dashboard["recent_audit_logs"] = sm.auditLogger.GetRecentLogs(20)

	// Statistics from state manager
	if sm.stateManager != nil {
		if stats, err := sm.stateManager.GetSagaStatistics(ctx); err == nil {
			dashboard["statistics"] = stats
		}
	}

	return dashboard, nil
}

// GetSagaTrace returns detailed trace information for a saga
func (sm *SagaMonitor) GetSagaTrace(sagaID string) (*SagaTrace, error) {
	events := sm.eventTracker.GetSagaEvents(sagaID)
	auditLogs := sm.auditLogger.GetSagaLogs(sagaID)
	alerts := sm.alertManager.GetSagaAlerts(sagaID)

	trace := &SagaTrace{
		SagaID:      sagaID,
		Events:      events,
		AuditLogs:   auditLogs,
		Alerts:      alerts,
		GeneratedAt: time.Now().UTC(),
	}

	// Calculate trace metrics
	if len(events) > 0 {
		trace.StartTime = events[0].Timestamp
		trace.EndTime = events[len(events)-1].Timestamp
		trace.Duration = trace.EndTime.Sub(trace.StartTime)

		// Count event types
		trace.EventCounts = make(map[SagaEventType]int)
		for _, event := range events {
			trace.EventCounts[event.EventType]++
		}
	}

	return trace, nil
}

// SagaTrace represents detailed trace information for a saga
type SagaTrace struct {
	SagaID      string                `json:"saga_id"`
	StartTime   time.Time             `json:"start_time"`
	EndTime     time.Time             `json:"end_time"`
	Duration    time.Duration         `json:"duration"`
	Events      []*TrackedEvent       `json:"events"`
	AuditLogs   []*SagaAuditLog       `json:"audit_logs"`
	Alerts      []*SagaAlert          `json:"alerts"`
	EventCounts map[SagaEventType]int `json:"event_counts"`
	GeneratedAt time.Time             `json:"generated_at"`
}

// GetHealthStatus returns the health status of the monitoring system
func (sm *SagaMonitor) GetHealthStatus() map[string]interface{} {
	sm.mutex.RLock()
	defer sm.mutex.RUnlock()

	status := map[string]interface{}{
		"initialized":     sm.isInitialized,
		"metrics_enabled": sm.config.MetricsEnabled,
		"tracing_enabled": sm.config.TracingEnabled,
		"audit_enabled":   sm.config.AuditLogEnabled,
		"kafka_enabled":   sm.kafkaManager != nil && sm.kafkaManager.IsEnabled(),
		"timestamp":       time.Now().UTC(),
	}

	// Component health status
	if sm.metricsCollector != nil {
		status["metrics_collector"] = map[string]interface{}{
			"snapshots_count": len(sm.metricsCollector.GetRecentSnapshots(100)),
		}
	}

	if sm.eventTracker != nil {
		status["event_tracker"] = map[string]interface{}{
			"events_count": sm.eventTracker.GetEventCount(),
		}
	}

	if sm.alertManager != nil {
		status["alert_manager"] = map[string]interface{}{
			"active_alerts": len(sm.alertManager.GetActiveAlerts()),
			"total_rules":   len(sm.alertManager.GetActiveRules()),
		}
	}

	if sm.auditLogger != nil {
		status["audit_logger"] = map[string]interface{}{
			"logs_count": sm.auditLogger.GetLogCount(),
		}
	}

	return status
}

// Shutdown gracefully shuts down the saga monitor
func (sm *SagaMonitor) Shutdown(ctx context.Context) error {
	sm.logger.Info("Shutting down Saga Monitor")

	// Signal shutdown
	close(sm.shutdownChan)

	// Note: Producer is managed by the Kafka manager, so we don't close it here

	sm.logger.Info("Saga Monitor shutdown completed")
	return nil
}

// NewMetricsCollector creates a new metrics collector
func NewMetricsCollector() *MetricsCollector {
	return &MetricsCollector{
		metrics: &SagaMetrics{
			SagasByType:    make(map[string]int64),
			FailureReasons: make(map[string]int64),
			LastUpdated:    time.Now().UTC(),
		},
		snapshots: make([]*SagaMetricsSnapshot, 0),
	}
}

// UpdateMetrics updates the current metrics
func (mc *MetricsCollector) UpdateMetrics(metrics *SagaMetrics) {
	mc.mutex.Lock()
	defer mc.mutex.Unlock()
	mc.metrics = metrics
}

// GetCurrentMetrics returns the current metrics
func (mc *MetricsCollector) GetCurrentMetrics() *SagaMetrics {
	mc.mutex.RLock()
	defer mc.mutex.RUnlock()
	return mc.metrics
}

// AddSnapshot adds a metrics snapshot
func (mc *MetricsCollector) AddSnapshot(snapshot *SagaMetricsSnapshot) {
	mc.mutex.Lock()
	defer mc.mutex.Unlock()

	mc.snapshots = append(mc.snapshots, snapshot)

	// Keep only recent snapshots (last 100)
	if len(mc.snapshots) > 100 {
		mc.snapshots = mc.snapshots[len(mc.snapshots)-100:]
	}
}

// GetRecentSnapshots returns recent metrics snapshots
func (mc *MetricsCollector) GetRecentSnapshots(limit int) []*SagaMetricsSnapshot {
	mc.mutex.RLock()
	defer mc.mutex.RUnlock()

	if limit >= len(mc.snapshots) {
		return mc.snapshots
	}

	return mc.snapshots[len(mc.snapshots)-limit:]
}

// RecordStepEvent records a step execution event
func (mc *MetricsCollector) RecordStepEvent(success bool, duration time.Duration) {
	mc.mutex.Lock()
	defer mc.mutex.Unlock()

	// This would update step-level metrics if needed
	// For now, it's a placeholder for future step metrics
}

// NewEventTracker creates a new event tracker
func NewEventTracker(maxEvents int) *EventTracker {
	return &EventTracker{
		events:    make([]*TrackedEvent, 0),
		maxEvents: maxEvents,
	}
}

// AddEvent adds a tracked event
func (et *EventTracker) AddEvent(event *TrackedEvent) {
	et.mutex.Lock()
	defer et.mutex.Unlock()

	et.events = append(et.events, event)

	// Keep only recent events
	if len(et.events) > et.maxEvents {
		et.events = et.events[len(et.events)-et.maxEvents:]
	}
}

// GetRecentEvents returns recent events
func (et *EventTracker) GetRecentEvents(limit int) []*TrackedEvent {
	et.mutex.RLock()
	defer et.mutex.RUnlock()

	if limit >= len(et.events) {
		return et.events
	}

	return et.events[len(et.events)-limit:]
}

// GetSagaEvents returns events for a specific saga
func (et *EventTracker) GetSagaEvents(sagaID string) []*TrackedEvent {
	et.mutex.RLock()
	defer et.mutex.RUnlock()

	var sagaEvents []*TrackedEvent
	for _, event := range et.events {
		if event.SagaID == sagaID {
			sagaEvents = append(sagaEvents, event)
		}
	}

	return sagaEvents
}

// GetEventCount returns the total number of tracked events
func (et *EventTracker) GetEventCount() int {
	et.mutex.RLock()
	defer et.mutex.RUnlock()
	return len(et.events)
}

// NewAuditLogger creates a new audit logger
func NewAuditLogger(maxLogs int) *AuditLogger {
	return &AuditLogger{
		auditLogs: make([]*SagaAuditLog, 0),
		maxLogs:   maxLogs,
	}
}

// AddAuditLog adds an audit log entry
func (al *AuditLogger) AddAuditLog(log *SagaAuditLog) {
	al.mutex.Lock()
	defer al.mutex.Unlock()

	al.auditLogs = append(al.auditLogs, log)

	// Keep only recent logs
	if len(al.auditLogs) > al.maxLogs {
		al.auditLogs = al.auditLogs[len(al.auditLogs)-al.maxLogs:]
	}
}

// GetRecentLogs returns recent audit logs
func (al *AuditLogger) GetRecentLogs(limit int) []*SagaAuditLog {
	al.mutex.RLock()
	defer al.mutex.RUnlock()

	if limit >= len(al.auditLogs) {
		return al.auditLogs
	}

	return al.auditLogs[len(al.auditLogs)-limit:]
}

// GetSagaLogs returns audit logs for a specific saga
func (al *AuditLogger) GetSagaLogs(sagaID string) []*SagaAuditLog {
	al.mutex.RLock()
	defer al.mutex.RUnlock()

	var sagaLogs []*SagaAuditLog
	for _, log := range al.auditLogs {
		if log.SagaID == sagaID {
			sagaLogs = append(sagaLogs, log)
		}
	}

	return sagaLogs
}

// GetLogCount returns the total number of audit logs
func (al *AuditLogger) GetLogCount() int {
	al.mutex.RLock()
	defer al.mutex.RUnlock()
	return len(al.auditLogs)
}

// NewAlertManager creates a new alert manager
func NewAlertManager(maxAlerts int) *AlertManager {
	return &AlertManager{
		alerts:    make([]*SagaAlert, 0),
		rules:     make([]*AlertRule, 0),
		maxAlerts: maxAlerts,
	}
}

// AddAlert adds a new alert
func (am *AlertManager) AddAlert(alert *SagaAlert) {
	am.mutex.Lock()
	defer am.mutex.Unlock()

	am.alerts = append(am.alerts, alert)

	// Keep only recent alerts
	if len(am.alerts) > am.maxAlerts {
		am.alerts = am.alerts[len(am.alerts)-am.maxAlerts:]
	}
}

// AddAlertRule adds a new alert rule
func (am *AlertManager) AddAlertRule(rule *AlertRule) {
	am.mutex.Lock()
	defer am.mutex.Unlock()
	am.rules = append(am.rules, rule)
}

// GetActiveAlerts returns currently active alerts
func (am *AlertManager) GetActiveAlerts() []*SagaAlert {
	am.mutex.RLock()
	defer am.mutex.RUnlock()

	var activeAlerts []*SagaAlert
	for _, alert := range am.alerts {
		if !alert.Resolved {
			activeAlerts = append(activeAlerts, alert)
		}
	}

	return activeAlerts
}

// GetActiveRules returns enabled alert rules
func (am *AlertManager) GetActiveRules() []*AlertRule {
	am.mutex.RLock()
	defer am.mutex.RUnlock()

	var activeRules []*AlertRule
	for _, rule := range am.rules {
		if rule.Enabled {
			activeRules = append(activeRules, rule)
		}
	}

	return activeRules
}

// GetSagaAlerts returns alerts for a specific saga
func (am *AlertManager) GetSagaAlerts(sagaID string) []*SagaAlert {
	am.mutex.RLock()
	defer am.mutex.RUnlock()

	var sagaAlerts []*SagaAlert
	for _, alert := range am.alerts {
		if alert.SagaID == sagaID {
			sagaAlerts = append(sagaAlerts, alert)
		}
	}

	return sagaAlerts
}
