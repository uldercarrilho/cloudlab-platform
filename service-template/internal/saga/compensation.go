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

// CompensationManager handles compensation logic for failed sagas
// Provides templates and patterns for undoing completed operations
type CompensationManager struct {
	kafkaManager *kafkamanager.Manager
	stateManager *StateManager
	config       *SagaConfig
	logger       *logrus.Logger

	// Compensation handlers and templates
	compensationHandlers  map[string]CompensationHandler
	compensationTemplates map[string]*CompensationTemplate

	// Kafka components
	producer *kafka.Writer
	consumer *kafka.Reader

	// Runtime state
	activeCompensations map[string]*CompensationExecution
	mutex               sync.RWMutex
	shutdownChan        chan struct{}
	isInitialized       bool
}

// CompensationHandler defines interface for handling compensation operations
type CompensationHandler interface {
	// CanCompensate checks if this handler can compensate the given operation
	CanCompensate(ctx context.Context, operation *CompensationOperation) bool

	// ExecuteCompensation performs the compensation operation
	ExecuteCompensation(ctx context.Context, operation *CompensationOperation) (*CompensationResult, error)

	// GetSupportedOperations returns the operation types this handler supports
	GetSupportedOperations() []string
}

// CompensationTemplate defines a template for compensation operations
type CompensationTemplate struct {
	ID            string `json:"id" yaml:"id"`
	Name          string `json:"name" yaml:"name"`
	Description   string `json:"description" yaml:"description"`
	OperationType string `json:"operation_type" yaml:"operation_type"`
	ServiceName   string `json:"service_name" yaml:"service_name"`

	// Compensation strategy
	Strategy CompensationStrategy `json:"strategy" yaml:"strategy"`

	// Template configuration
	Timeout     time.Duration `json:"timeout" yaml:"timeout"`
	MaxRetries  int           `json:"max_retries" yaml:"max_retries"`
	RetryPolicy RetryPolicy   `json:"retry_policy" yaml:"retry_policy"`

	// Data transformation rules
	DataMapping map[string]string `json:"data_mapping,omitempty" yaml:"data_mapping,omitempty"`

	// Pre and post conditions
	PreConditions  []CompensationCondition `json:"pre_conditions,omitempty" yaml:"pre_conditions,omitempty"`
	PostConditions []CompensationCondition `json:"post_conditions,omitempty" yaml:"post_conditions,omitempty"`

	Metadata map[string]interface{} `json:"metadata,omitempty" yaml:"metadata,omitempty"`
}

// CompensationStrategy defines different approaches to compensation
type CompensationStrategy string

const (
	// Direct compensation - directly undo the operation
	CompensationStrategyDirect CompensationStrategy = "direct"

	// Semantic compensation - achieve the same effect through different means
	CompensationStrategySemantic CompensationStrategy = "semantic"

	// Best-effort compensation - compensate what can be compensated
	CompensationStrategyBestEffort CompensationStrategy = "best_effort"

	// Manual compensation - requires human intervention
	CompensationStrategyManual CompensationStrategy = "manual"

	// No compensation needed - operation is naturally reversible
	CompensationStrategyNone CompensationStrategy = "none"
)

// CompensationCondition defines conditions for compensation execution
type CompensationCondition struct {
	Field       string      `json:"field" yaml:"field"`
	Operator    string      `json:"operator" yaml:"operator"`
	Value       interface{} `json:"value" yaml:"value"`
	ErrorOnFail bool        `json:"error_on_fail" yaml:"error_on_fail"`
}

// CompensationOperation represents an operation that needs compensation
type CompensationOperation struct {
	ID              string                 `json:"id"`
	SagaID          string                 `json:"saga_id"`
	StepID          string                 `json:"step_id"`
	OperationType   string                 `json:"operation_type"`
	ServiceName     string                 `json:"service_name"`
	Action          string                 `json:"action"`
	OriginalData    map[string]interface{} `json:"original_data"`
	ExecutionResult map[string]interface{} `json:"execution_result,omitempty"`
	Context         map[string]interface{} `json:"context,omitempty"`
	CreatedAt       time.Time              `json:"created_at"`
	Timeout         time.Duration          `json:"timeout"`
	Priority        int                    `json:"priority"` // Higher numbers = higher priority
	Metadata        map[string]interface{} `json:"metadata,omitempty"`
}

// CompensationResult represents the result of a compensation operation
type CompensationResult struct {
	Success       bool                   `json:"success"`
	CompensatedAt time.Time              `json:"compensated_at"`
	Data          map[string]interface{} `json:"data,omitempty"`
	Error         string                 `json:"error,omitempty"`
	Partial       bool                   `json:"partial"` // Indicates partial compensation
	Details       map[string]interface{} `json:"details,omitempty"`
}

// CompensationExecution tracks the execution of a compensation
type CompensationExecution struct {
	ID          string                   `json:"id"`
	SagaID      string                   `json:"saga_id"`
	Operations  []*CompensationOperation `json:"operations"`
	State       CompensationState        `json:"state"`
	StartedAt   time.Time                `json:"started_at"`
	CompletedAt *time.Time               `json:"completed_at,omitempty"`
	Results     []*CompensationResult    `json:"results"`
	Error       string                   `json:"error,omitempty"`
	Metadata    map[string]interface{}   `json:"metadata,omitempty"`
}

// CompensationState represents the state of compensation execution
type CompensationState string

const (
	CompensationStateStarted   CompensationState = "started"
	CompensationStateRunning   CompensationState = "running"
	CompensationStateCompleted CompensationState = "completed"
	CompensationStateFailed    CompensationState = "failed"
	CompensationStatePartial   CompensationState = "partial"
)

// NewCompensationManager creates a new compensation manager
func NewCompensationManager(
	kafkaManager *kafkamanager.Manager,
	stateManager *StateManager,
	config *SagaConfig,
	logger *logrus.Logger,
) (*CompensationManager, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	cm := &CompensationManager{
		kafkaManager:          kafkaManager,
		stateManager:          stateManager,
		config:                config,
		logger:                logger,
		compensationHandlers:  make(map[string]CompensationHandler),
		compensationTemplates: make(map[string]*CompensationTemplate),
		activeCompensations:   make(map[string]*CompensationExecution),
		shutdownChan:          make(chan struct{}),
	}

	// Initialize Kafka components if available
	if kafkaManager != nil && kafkaManager.IsEnabled() {
		if err := cm.initializeKafkaComponents(); err != nil {
			return nil, fmt.Errorf("failed to initialize Kafka components: %w", err)
		}
	}

	// Load default compensation templates
	cm.loadDefaultTemplates()

	return cm, nil
}

// initializeKafkaComponents sets up Kafka producer and consumer for compensation
func (cm *CompensationManager) initializeKafkaComponents() error {
	var err error

	// Get producer for compensation commands
	cm.producer, err = cm.kafkaManager.GetProducer(cm.config.CompensationTopic)
	if err != nil {
		return fmt.Errorf("failed to get compensation producer: %w", err)
	}

	// Get consumer for compensation responses
	cm.consumer, err = cm.kafkaManager.GetConsumer(cm.config.CompensationTopic, "compensation-manager")
	if err != nil {
		return fmt.Errorf("failed to get compensation consumer: %w", err)
	}

	cm.logger.Info("Compensation Kafka components initialized")
	return nil
}

// loadDefaultTemplates loads built-in compensation templates
func (cm *CompensationManager) loadDefaultTemplates() {
	// E-commerce compensation templates

	// Order cancellation template
	orderCancelTemplate := &CompensationTemplate{
		ID:            "order-cancel-compensation",
		Name:          "Order Cancellation Compensation",
		Description:   "Compensates order creation by cancelling the order",
		OperationType: "order_creation",
		ServiceName:   "order-service",
		Strategy:      CompensationStrategyDirect,
		Timeout:       30 * time.Second,
		MaxRetries:    3,
		RetryPolicy: RetryPolicy{
			MaxAttempts:  3,
			BackoffType:  BackoffTypeExponential,
			InitialDelay: 1 * time.Second,
			MaxDelay:     10 * time.Second,
			Multiplier:   2.0,
		},
		DataMapping: map[string]string{
			"order_id": "order_id",
			"reason":   "compensation_reason",
		},
		PostConditions: []CompensationCondition{
			{
				Field:       "order_status",
				Operator:    "eq",
				Value:       "cancelled",
				ErrorOnFail: true,
			},
		},
	}
	cm.compensationTemplates[orderCancelTemplate.ID] = orderCancelTemplate

	// Payment refund template
	paymentRefundTemplate := &CompensationTemplate{
		ID:            "payment-refund-compensation",
		Name:          "Payment Refund Compensation",
		Description:   "Compensates successful payment by processing refund",
		OperationType: "payment_processing",
		ServiceName:   "payment-service",
		Strategy:      CompensationStrategyDirect,
		Timeout:       60 * time.Second,
		MaxRetries:    5,
		RetryPolicy: RetryPolicy{
			MaxAttempts:  5,
			BackoffType:  BackoffTypeExponential,
			InitialDelay: 2 * time.Second,
			MaxDelay:     30 * time.Second,
			Multiplier:   1.5,
		},
		DataMapping: map[string]string{
			"payment_id":     "payment_id",
			"transaction_id": "original_transaction_id",
			"amount":         "refund_amount",
			"reason":         "refund_reason",
		},
		PreConditions: []CompensationCondition{
			{
				Field:       "payment_status",
				Operator:    "eq",
				Value:       "completed",
				ErrorOnFail: true,
			},
			{
				Field:       "refund_eligibility",
				Operator:    "eq",
				Value:       "eligible",
				ErrorOnFail: true,
			},
		},
	}
	cm.compensationTemplates[paymentRefundTemplate.ID] = paymentRefundTemplate

	// Inventory release template
	inventoryReleaseTemplate := &CompensationTemplate{
		ID:            "inventory-release-compensation",
		Name:          "Inventory Release Compensation",
		Description:   "Compensates inventory reservation by releasing reserved items",
		OperationType: "inventory_reservation",
		ServiceName:   "inventory-service",
		Strategy:      CompensationStrategyDirect,
		Timeout:       15 * time.Second,
		MaxRetries:    3,
		RetryPolicy: RetryPolicy{
			MaxAttempts:  3,
			BackoffType:  BackoffTypeLinear,
			InitialDelay: 500 * time.Millisecond,
			MaxDelay:     5 * time.Second,
		},
		DataMapping: map[string]string{
			"reservation_id": "reservation_id",
			"product_id":     "product_id",
			"quantity":       "reserved_quantity",
		},
		PostConditions: []CompensationCondition{
			{
				Field:       "inventory_status",
				Operator:    "eq",
				Value:       "available",
				ErrorOnFail: false, // Best effort
			},
		},
	}
	cm.compensationTemplates[inventoryReleaseTemplate.ID] = inventoryReleaseTemplate

	// User account deactivation template (semantic compensation)
	userDeactivationTemplate := &CompensationTemplate{
		ID:            "user-deactivation-compensation",
		Name:          "User Account Deactivation Compensation",
		Description:   "Compensates user account creation by deactivating account",
		OperationType: "user_creation",
		ServiceName:   "user-service",
		Strategy:      CompensationStrategySemantic,
		Timeout:       20 * time.Second,
		MaxRetries:    3,
		RetryPolicy: RetryPolicy{
			MaxAttempts:  3,
			BackoffType:  BackoffTypeExponential,
			InitialDelay: 1 * time.Second,
			MaxDelay:     8 * time.Second,
			Multiplier:   2.0,
		},
		DataMapping: map[string]string{
			"user_id": "user_id",
			"reason":  "deactivation_reason",
		},
	}
	cm.compensationTemplates[userDeactivationTemplate.ID] = userDeactivationTemplate

	cm.logger.WithField("templates_loaded", len(cm.compensationTemplates)).Info("Default compensation templates loaded")
}

// ExecuteCompensation executes compensation for a saga instance
func (cm *CompensationManager) ExecuteCompensation(ctx context.Context, instance *SagaInstance, failedStepID string) error {
	cm.logger.WithFields(logrus.Fields{
		"saga_id":        instance.ID,
		"failed_step_id": failedStepID,
	}).Info("Starting compensation execution")

	// Create compensation execution
	execution := &CompensationExecution{
		ID:        uuid.New().String(),
		SagaID:    instance.ID,
		State:     CompensationStateStarted,
		StartedAt: time.Now().UTC(),
		Results:   make([]*CompensationResult, 0),
	}

	// Build list of operations to compensate
	operations, err := cm.buildCompensationOperations(instance, failedStepID)
	if err != nil {
		return fmt.Errorf("failed to build compensation operations: %w", err)
	}

	execution.Operations = operations

	// Store active compensation
	cm.mutex.Lock()
	cm.activeCompensations[execution.ID] = execution
	cm.mutex.Unlock()

	// Execute compensation operations in reverse order
	execution.State = CompensationStateRunning

	for i := len(operations) - 1; i >= 0; i-- {
		operation := operations[i]

		result, err := cm.executeCompensationOperation(ctx, operation)
		if err != nil {
			cm.logger.WithError(err).WithFields(logrus.Fields{
				"saga_id":      execution.SagaID,
				"operation_id": operation.ID,
				"step_id":      operation.StepID,
			}).Error("Compensation operation failed")

			execution.Results = append(execution.Results, &CompensationResult{
				Success:       false,
				CompensatedAt: time.Now().UTC(),
				Error:         err.Error(),
			})

			// Decide whether to continue or fail
			if !cm.shouldContinueOnFailure(operation, err) {
				execution.State = CompensationStateFailed
				execution.Error = fmt.Sprintf("Compensation failed at operation %s: %v", operation.ID, err)
				break
			}
		} else {
			execution.Results = append(execution.Results, result)
		}
	}

	// Determine final state
	if execution.State == CompensationStateRunning {
		if cm.hasPartialCompensation(execution.Results) {
			execution.State = CompensationStatePartial
		} else {
			execution.State = CompensationStateCompleted
		}
	}

	now := time.Now().UTC()
	execution.CompletedAt = &now

	// Publish compensation result
	if err := cm.publishCompensationResult(ctx, execution); err != nil {
		cm.logger.WithError(err).Warning("Failed to publish compensation result")
	}

	cm.logger.WithFields(logrus.Fields{
		"saga_id":          execution.SagaID,
		"compensation_id":  execution.ID,
		"final_state":      execution.State,
		"operations_count": len(operations),
		"duration":         time.Since(execution.StartedAt),
	}).Info("Compensation execution completed")

	return nil
}

// buildCompensationOperations builds the list of operations that need compensation
func (cm *CompensationManager) buildCompensationOperations(instance *SagaInstance, failedStepID string) ([]*CompensationOperation, error) {
	operations := make([]*CompensationOperation, 0)

	for _, stepDef := range instance.Definition.Steps {
		// Stop at the failed step
		if stepDef.ID == failedStepID {
			break
		}

		stepInstance := instance.GetStepByID(stepDef.ID)
		if stepInstance == nil || stepInstance.State != SagaStepStateCompleted {
			continue
		}

		// Only create compensation operation if compensation action is defined
		if stepDef.CompensationAction == "" {
			continue
		}

		operation := &CompensationOperation{
			ID:              uuid.New().String(),
			SagaID:          instance.ID,
			StepID:          stepDef.ID,
			OperationType:   stepDef.Action,
			ServiceName:     stepDef.ServiceName,
			Action:          stepDef.CompensationAction,
			OriginalData:    instance.Data,
			ExecutionResult: stepInstance.Result,
			CreatedAt:       time.Now().UTC(),
			Timeout:         stepDef.Timeout,
			Priority:        cm.calculateCompensationPriority(&stepDef),
		}

		operations = append(operations, operation)
	}

	// Sort by priority (higher priority first)
	for i := 0; i < len(operations); i++ {
		for j := i + 1; j < len(operations); j++ {
			if operations[j].Priority > operations[i].Priority {
				operations[i], operations[j] = operations[j], operations[i]
			}
		}
	}

	return operations, nil
}

// executeCompensationOperation executes a single compensation operation
func (cm *CompensationManager) executeCompensationOperation(ctx context.Context, operation *CompensationOperation) (*CompensationResult, error) {
	cm.logger.WithFields(logrus.Fields{
		"saga_id":        operation.SagaID,
		"operation_id":   operation.ID,
		"operation_type": operation.OperationType,
		"service":        operation.ServiceName,
		"action":         operation.Action,
	}).Debug("Executing compensation operation")

	// Find appropriate template
	template := cm.findCompensationTemplate(operation)
	if template == nil {
		return nil, fmt.Errorf("no compensation template found for operation type: %s", operation.OperationType)
	}

	// Check pre-conditions
	if err := cm.checkPreConditions(ctx, template, operation); err != nil {
		return nil, fmt.Errorf("pre-conditions not met: %w", err)
	}

	// Find handler
	handler := cm.findCompensationHandler(operation)
	if handler == nil {
		return nil, fmt.Errorf("no compensation handler found for operation: %s", operation.OperationType)
	}

	// Execute compensation with timeout
	ctx, cancel := context.WithTimeout(ctx, template.Timeout)
	defer cancel()

	result, err := handler.ExecuteCompensation(ctx, operation)
	if err != nil {
		return nil, fmt.Errorf("compensation handler failed: %w", err)
	}

	// Check post-conditions if compensation succeeded
	if result.Success {
		if err := cm.checkPostConditions(ctx, template, operation, result); err != nil {
			result.Success = false
			result.Partial = true
			result.Error = fmt.Sprintf("post-conditions not met: %v", err)
		}
	}

	return result, nil
}

// findCompensationTemplate finds the appropriate template for a compensation operation
func (cm *CompensationManager) findCompensationTemplate(operation *CompensationOperation) *CompensationTemplate {
	// Try exact match first
	for _, template := range cm.compensationTemplates {
		if template.OperationType == operation.OperationType &&
			template.ServiceName == operation.ServiceName {
			return template
		}
	}

	// Try operation type match
	for _, template := range cm.compensationTemplates {
		if template.OperationType == operation.OperationType {
			return template
		}
	}

	return nil
}

// findCompensationHandler finds the appropriate handler for a compensation operation
func (cm *CompensationManager) findCompensationHandler(operation *CompensationOperation) CompensationHandler {
	for _, handler := range cm.compensationHandlers {
		if handler.CanCompensate(context.Background(), operation) {
			return handler
		}
	}
	return nil
}

// checkPreConditions validates pre-conditions for compensation
func (cm *CompensationManager) checkPreConditions(ctx context.Context, template *CompensationTemplate, operation *CompensationOperation) error {
	for _, condition := range template.PreConditions {
		if err := cm.evaluateCompensationCondition(condition, operation); err != nil {
			if condition.ErrorOnFail {
				return fmt.Errorf("pre-condition failed: %w", err)
			}
			cm.logger.WithError(err).Warning("Pre-condition failed but continuing")
		}
	}
	return nil
}

// checkPostConditions validates post-conditions after compensation
func (cm *CompensationManager) checkPostConditions(ctx context.Context, template *CompensationTemplate, operation *CompensationOperation, result *CompensationResult) error {
	for _, condition := range template.PostConditions {
		// For post-conditions, we check against the result data
		if err := cm.evaluatePostCompensationCondition(condition, result); err != nil {
			if condition.ErrorOnFail {
				return fmt.Errorf("post-condition failed: %w", err)
			}
			cm.logger.WithError(err).Warning("Post-condition failed but continuing")
		}
	}
	return nil
}

// evaluateCompensationCondition evaluates a compensation condition against operation data
func (cm *CompensationManager) evaluateCompensationCondition(condition CompensationCondition, operation *CompensationOperation) error {
	var fieldValue interface{}

	// Check in original data first
	if operation.OriginalData != nil {
		fieldValue = operation.OriginalData[condition.Field]
	}

	// Check in execution result if not found
	if fieldValue == nil && operation.ExecutionResult != nil {
		fieldValue = operation.ExecutionResult[condition.Field]
	}

	return cm.evaluateConditionValue(condition.Field, condition.Operator, condition.Value, fieldValue)
}

// evaluatePostCompensationCondition evaluates a post-condition against compensation result
func (cm *CompensationManager) evaluatePostCompensationCondition(condition CompensationCondition, result *CompensationResult) error {
	var fieldValue interface{}

	if result.Data != nil {
		fieldValue = result.Data[condition.Field]
	}

	return cm.evaluateConditionValue(condition.Field, condition.Operator, condition.Value, fieldValue)
}

// evaluateConditionValue evaluates a condition value based on operator
func (cm *CompensationManager) evaluateConditionValue(field, operator string, expectedValue, actualValue interface{}) error {
	switch operator {
	case "eq":
		if actualValue != expectedValue {
			return fmt.Errorf("field %s: expected %v, got %v", field, expectedValue, actualValue)
		}
	case "neq":
		if actualValue == expectedValue {
			return fmt.Errorf("field %s: expected not %v, got %v", field, expectedValue, actualValue)
		}
	case "exists":
		if actualValue == nil {
			return fmt.Errorf("field %s: expected to exist but was nil", field)
		}
	case "not_exists":
		if actualValue != nil {
			return fmt.Errorf("field %s: expected not to exist but was %v", field, actualValue)
		}
	default:
		return fmt.Errorf("unsupported condition operator: %s", operator)
	}
	return nil
}

// calculateCompensationPriority calculates priority for compensation operation
func (cm *CompensationManager) calculateCompensationPriority(step *SagaStep) int {
	// Base priority
	priority := 100

	// Critical operations get higher priority
	if step.ServiceName == "payment-service" {
		priority += 50
	}
	if step.ServiceName == "inventory-service" {
		priority += 30
	}

	// Operations with shorter timeouts get higher priority
	if step.Timeout < 10*time.Second {
		priority += 20
	}

	return priority
}

// shouldContinueOnFailure determines if compensation should continue after a failure
func (cm *CompensationManager) shouldContinueOnFailure(operation *CompensationOperation, err error) bool {
	// Find template to check strategy
	template := cm.findCompensationTemplate(operation)
	if template == nil {
		return false
	}

	// Best effort strategy continues on failures
	return template.Strategy == CompensationStrategyBestEffort
}

// hasPartialCompensation checks if any compensation operations only partially succeeded
func (cm *CompensationManager) hasPartialCompensation(results []*CompensationResult) bool {
	for _, result := range results {
		if result.Partial {
			return true
		}
	}
	return false
}

// publishCompensationResult publishes the result of compensation execution
func (cm *CompensationManager) publishCompensationResult(ctx context.Context, execution *CompensationExecution) error {
	if cm.producer == nil {
		cm.logger.Warning("Kafka producer not available, compensation result not published")
		return nil
	}

	resultEvent := map[string]interface{}{
		"compensation_id":  execution.ID,
		"saga_id":          execution.SagaID,
		"state":            execution.State,
		"started_at":       execution.StartedAt,
		"completed_at":     execution.CompletedAt,
		"operations_count": len(execution.Operations),
		"results_count":    len(execution.Results),
		"error":            execution.Error,
	}

	eventBytes, err := json.Marshal(resultEvent)
	if err != nil {
		return fmt.Errorf("failed to marshal compensation result: %w", err)
	}

	message := kafka.Message{
		Key:   []byte(execution.SagaID),
		Value: eventBytes,
		Headers: []kafka.Header{
			{Key: "event-type", Value: []byte("compensation.result")},
			{Key: "saga-id", Value: []byte(execution.SagaID)},
			{Key: "compensation-id", Value: []byte(execution.ID)},
		},
	}

	return cm.producer.WriteMessages(ctx, message)
}

// RegisterCompensationHandler registers a handler for compensation operations
func (cm *CompensationManager) RegisterCompensationHandler(operationType string, handler CompensationHandler) error {
	cm.compensationHandlers[operationType] = handler
	cm.logger.WithField("operation_type", operationType).Info("Compensation handler registered")
	return nil
}

// RegisterCompensationTemplate registers a custom compensation template
func (cm *CompensationManager) RegisterCompensationTemplate(template *CompensationTemplate) error {
	cm.compensationTemplates[template.ID] = template
	cm.logger.WithField("template_id", template.ID).Info("Compensation template registered")
	return nil
}

// GetActiveCompensations returns all active compensation executions
func (cm *CompensationManager) GetActiveCompensations() map[string]*CompensationExecution {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()

	// Create a copy to avoid data races
	result := make(map[string]*CompensationExecution, len(cm.activeCompensations))
	for k, v := range cm.activeCompensations {
		result[k] = v
	}

	return result
}

// GetCompensationTemplates returns all registered compensation templates
func (cm *CompensationManager) GetCompensationTemplates() map[string]*CompensationTemplate {
	result := make(map[string]*CompensationTemplate, len(cm.compensationTemplates))
	for k, v := range cm.compensationTemplates {
		result[k] = v
	}
	return result
}

// GetHealthStatus returns the health status of the compensation manager
func (cm *CompensationManager) GetHealthStatus() map[string]interface{} {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()

	return map[string]interface{}{
		"initialized":          cm.isInitialized,
		"active_compensations": len(cm.activeCompensations),
		"registered_handlers":  len(cm.compensationHandlers),
		"registered_templates": len(cm.compensationTemplates),
		"kafka_enabled":        cm.kafkaManager != nil && cm.kafkaManager.IsEnabled(),
		"timestamp":            time.Now().UTC(),
	}
}

// Shutdown gracefully shuts down the compensation manager
func (cm *CompensationManager) Shutdown(ctx context.Context) error {
	cm.logger.Info("Shutting down Compensation Manager")

	// Signal shutdown
	close(cm.shutdownChan)

	// Close Kafka consumer if available
	if cm.consumer != nil {
		if err := cm.consumer.Close(); err != nil {
			cm.logger.WithError(err).Warning("Error closing Kafka consumer")
		}
	}

	cm.logger.Info("Compensation Manager shutdown completed")
	return nil
}

// DefaultCompensationHandler provides a basic implementation of CompensationHandler
type DefaultCompensationHandler struct {
	supportedOperations []string
	logger              *logrus.Logger
}

// NewDefaultCompensationHandler creates a new default compensation handler
func NewDefaultCompensationHandler(supportedOperations []string, logger *logrus.Logger) *DefaultCompensationHandler {
	return &DefaultCompensationHandler{
		supportedOperations: supportedOperations,
		logger:              logger,
	}
}

// CanCompensate checks if this handler can compensate the given operation
func (dch *DefaultCompensationHandler) CanCompensate(ctx context.Context, operation *CompensationOperation) bool {
	for _, op := range dch.supportedOperations {
		if op == operation.OperationType {
			return true
		}
	}
	return false
}

// ExecuteCompensation performs the compensation operation
func (dch *DefaultCompensationHandler) ExecuteCompensation(ctx context.Context, operation *CompensationOperation) (*CompensationResult, error) {
	dch.logger.WithFields(logrus.Fields{
		"operation_id":   operation.ID,
		"operation_type": operation.OperationType,
		"service":        operation.ServiceName,
		"action":         operation.Action,
	}).Info("Executing default compensation")

	// This is a placeholder implementation
	// In a real system, this would perform the actual compensation logic

	result := &CompensationResult{
		Success:       true,
		CompensatedAt: time.Now().UTC(),
		Data: map[string]interface{}{
			"operation_id":   operation.ID,
			"compensated_by": "default_handler",
			"status":         "completed",
		},
	}

	return result, nil
}

// GetSupportedOperations returns the operation types this handler supports
func (dch *DefaultCompensationHandler) GetSupportedOperations() []string {
	return dch.supportedOperations
}
