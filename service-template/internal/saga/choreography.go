package saga

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
	kafkamanager "github.com/uldercarrilho/cloudlab/platform/service-template/internal/kafka"
)

// ChoreographyManager manages choreography-based saga execution
// In choreography, services coordinate by listening and producing events
type ChoreographyManager struct {
	kafkaManager *kafkamanager.Manager
	stateManager *StateManager
	config       *SagaConfig
	logger       *logrus.Logger

	// Choreography rules and handlers
	rules         map[string]*ChoreographyRule
	eventHandlers map[domain.EventType][]ChoreographyEventHandler
	sagaHandlers  map[string]SagaHandler

	// Kafka producer and consumer for choreography events
	producer *kafka.Writer
	consumer *kafka.Reader

	// Runtime state
	isInitialized bool
	shutdownChan  chan struct{}
}

// ChoreographyEventHandler handles specific events in choreography
type ChoreographyEventHandler func(ctx context.Context, event *domain.BaseEvent, sagaContext *ChoreographyContext) error

// ChoreographyContext provides context for choreography event handling
type ChoreographyContext struct {
	SagaID      string
	Instance    *SagaInstance
	CurrentStep *SagaStep
	EventData   map[string]interface{}
	Metadata    map[string]interface{}
}

// NewChoreographyManager creates a new choreography manager
func NewChoreographyManager(
	kafkaManager *kafkamanager.Manager,
	stateManager *StateManager,
	config *SagaConfig,
	logger *logrus.Logger,
) (*ChoreographyManager, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	cm := &ChoreographyManager{
		kafkaManager:  kafkaManager,
		stateManager:  stateManager,
		config:        config,
		logger:        logger,
		rules:         make(map[string]*ChoreographyRule),
		eventHandlers: make(map[domain.EventType][]ChoreographyEventHandler),
		sagaHandlers:  make(map[string]SagaHandler),
		shutdownChan:  make(chan struct{}),
	}

	// Initialize Kafka components if available
	if kafkaManager != nil && kafkaManager.IsEnabled() {
		if err := cm.initializeKafkaComponents(); err != nil {
			return nil, fmt.Errorf("failed to initialize Kafka components: %w", err)
		}
	}

	return cm, nil
}

// initializeKafkaComponents sets up Kafka producer and consumer for choreography
func (cm *ChoreographyManager) initializeKafkaComponents() error {
	var err error

	// Get producer for saga events
	cm.producer, err = cm.kafkaManager.GetProducer(cm.config.SagaEventTopic)
	if err != nil {
		return fmt.Errorf("failed to get Kafka producer: %w", err)
	}

	// Get consumer for saga events
	cm.consumer, err = cm.kafkaManager.GetConsumer(cm.config.SagaEventTopic, "saga-choreography")
	if err != nil {
		return fmt.Errorf("failed to get Kafka consumer: %w", err)
	}

	cm.logger.Info("Choreography Kafka components initialized")
	return nil
}

// StartSaga initiates a new saga using choreography pattern
func (cm *ChoreographyManager) StartSaga(ctx context.Context, instance *SagaInstance) error {
	cm.logger.WithFields(logrus.Fields{
		"saga_id":   instance.ID,
		"saga_type": instance.Definition.Name,
	}).Info("Starting saga choreography")

	// Create saga started event
	startEvent, err := cm.createSagaEvent(instance.ID, "", SagaEventTypeStarted, "", "", instance.Data, nil, "")
	if err != nil {
		return fmt.Errorf("failed to create saga start event: %w", err)
	}

	// Publish saga started event
	if err := cm.publishSagaEvent(ctx, startEvent); err != nil {
		return fmt.Errorf("failed to publish saga start event: %w", err)
	}

	// Trigger the first step based on choreography rules
	if err := cm.processFirstStep(ctx, instance); err != nil {
		return fmt.Errorf("failed to process first step: %w", err)
	}

	cm.logger.WithField("saga_id", instance.ID).Info("Saga choreography started successfully")
	return nil
}

// processFirstStep identifies and triggers the first step in the saga
func (cm *ChoreographyManager) processFirstStep(ctx context.Context, instance *SagaInstance) error {
	if len(instance.Definition.Steps) == 0 {
		return fmt.Errorf("saga has no steps defined")
	}

	// Find the first step (step with no dependencies or all dependencies satisfied)
	var firstStep *SagaStep
	for i := range instance.Definition.Steps {
		step := &instance.Definition.Steps[i]
		if len(step.Dependencies) == 0 {
			firstStep = step
			break
		}
	}

	if firstStep == nil {
		return fmt.Errorf("no initial step found (step with no dependencies)")
	}

	// Trigger the first step
	return cm.triggerStep(ctx, instance, firstStep)
}

// triggerStep triggers a specific saga step
func (cm *ChoreographyManager) triggerStep(ctx context.Context, instance *SagaInstance, step *SagaStep) error {
	// Mark step as started
	instance.MarkStepAsStarted(step.ID)

	// Create step started event
	stepEvent, err := cm.createSagaEvent(
		instance.ID,
		step.ID,
		SagaEventTypeStepStarted,
		step.ServiceName,
		step.Action,
		instance.Data,
		nil,
		"",
	)
	if err != nil {
		return fmt.Errorf("failed to create step started event: %w", err)
	}

	// Publish step started event
	if err := cm.publishSagaEvent(ctx, stepEvent); err != nil {
		return fmt.Errorf("failed to publish step started event: %w", err)
	}

	cm.logger.WithFields(logrus.Fields{
		"saga_id": instance.ID,
		"step_id": step.ID,
		"service": step.ServiceName,
		"action":  step.Action,
	}).Info("Step triggered in choreography")

	return nil
}

// ProcessEvent processes an incoming saga event in choreography
func (cm *ChoreographyManager) ProcessEvent(ctx context.Context, event *SagaEvent, instance *SagaInstance) error {
	cm.logger.WithFields(logrus.Fields{
		"saga_id":    event.SagaID,
		"event_type": event.EventType,
		"step_id":    event.StepID,
	}).Debug("Processing choreography event")

	switch event.EventType {
	case SagaEventTypeStepCompleted:
		return cm.handleStepCompleted(ctx, event, instance)
	case SagaEventTypeStepFailed:
		return cm.handleStepFailed(ctx, event, instance)
	default:
		// Apply choreography rules to determine next steps
		return cm.applyChoreographyRules(ctx, event, instance)
	}
}

// handleStepCompleted handles a completed step event
func (cm *ChoreographyManager) handleStepCompleted(ctx context.Context, event *SagaEvent, instance *SagaInstance) error {
	cm.logger.WithFields(logrus.Fields{
		"saga_id": event.SagaID,
		"step_id": event.StepID,
	}).Info("Step completed in choreography")

	// Mark step as completed
	instance.MarkStepAsCompleted(event.StepID, event.Result)

	// Check if saga is complete
	if cm.isSagaComplete(instance) {
		return cm.completeSaga(ctx, instance)
	}

	// Trigger next steps based on dependencies
	return cm.triggerNextSteps(ctx, instance, event.StepID)
}

// handleStepFailed handles a failed step event
func (cm *ChoreographyManager) handleStepFailed(ctx context.Context, event *SagaEvent, instance *SagaInstance) error {
	cm.logger.WithFields(logrus.Fields{
		"saga_id": event.SagaID,
		"step_id": event.StepID,
		"error":   event.Error,
	}).Warning("Step failed in choreography")

	// Find the step definition
	var stepDef *SagaStep
	for i := range instance.Definition.Steps {
		if instance.Definition.Steps[i].ID == event.StepID {
			stepDef = &instance.Definition.Steps[i]
			break
		}
	}

	if stepDef == nil {
		return fmt.Errorf("step definition not found for step ID: %s", event.StepID)
	}

	// Check if step can be retried
	stepInstance := instance.GetStepByID(event.StepID)
	if stepInstance != nil && stepInstance.IsRetryable(stepDef.RetryPolicy) {
		cm.logger.WithFields(logrus.Fields{
			"saga_id":     event.SagaID,
			"step_id":     event.StepID,
			"retry_count": stepInstance.RetryCount,
		}).Info("Scheduling step retry")

		// Schedule retry (implementation would depend on timing mechanism)
		return cm.scheduleStepRetry(ctx, instance, stepDef, stepInstance)
	}

	// Step cannot be retried, initiate compensation
	return cm.initiateCompensation(ctx, instance, event.StepID)
}

// scheduleStepRetry schedules a step for retry
func (cm *ChoreographyManager) scheduleStepRetry(ctx context.Context, instance *SagaInstance, step *SagaStep, stepInstance *SagaStepInstance) error {
	// In a real implementation, this would schedule the retry using a timing mechanism
	// For now, we'll trigger it immediately for demonstration

	cm.logger.WithFields(logrus.Fields{
		"saga_id": instance.ID,
		"step_id": step.ID,
		"attempt": stepInstance.RetryCount + 1,
	}).Info("Retrying failed step")

	return cm.triggerStep(ctx, instance, step)
}

// initiateCompensation starts the compensation process for a failed saga
func (cm *ChoreographyManager) initiateCompensation(ctx context.Context, instance *SagaInstance, failedStepID string) error {
	cm.logger.WithFields(logrus.Fields{
		"saga_id":        instance.ID,
		"failed_step_id": failedStepID,
	}).Info("Initiating saga compensation")

	instance.MarkAsCompensating()

	// Create compensation started event
	compensationEvent, err := cm.createSagaEvent(
		instance.ID,
		"",
		SagaEventTypeCompensationStarted,
		"",
		"",
		map[string]interface{}{"failed_step_id": failedStepID},
		nil,
		"",
	)
	if err != nil {
		return fmt.Errorf("failed to create compensation started event: %w", err)
	}

	// Publish compensation started event
	if err := cm.publishSagaEvent(ctx, compensationEvent); err != nil {
		return fmt.Errorf("failed to publish compensation started event: %w", err)
	}

	// Start compensation process
	return cm.executeCompensation(ctx, instance, failedStepID)
}

// executeCompensation executes compensation for completed steps
func (cm *ChoreographyManager) executeCompensation(ctx context.Context, instance *SagaInstance, failedStepID string) error {
	// Compensate steps in reverse order
	compensationSteps := make([]*SagaStep, 0)

	for i := len(instance.Definition.Steps) - 1; i >= 0; i-- {
		step := &instance.Definition.Steps[i]
		stepInstance := instance.GetStepByID(step.ID)

		// Only compensate completed steps before the failed step
		if step.ID == failedStepID {
			break
		}

		if stepInstance != nil && stepInstance.State == SagaStepStateCompleted && step.CompensationAction != "" {
			compensationSteps = append(compensationSteps, step)
		}
	}

	// Execute compensation steps
	for _, step := range compensationSteps {
		if err := cm.triggerCompensationStep(ctx, instance, step); err != nil {
			return fmt.Errorf("failed to trigger compensation for step %s: %w", step.ID, err)
		}
	}

	// If no compensation needed, mark saga as compensated
	if len(compensationSteps) == 0 {
		instance.MarkAsCompensated()
		return cm.publishSagaCompensated(ctx, instance)
	}

	return nil
}

// triggerCompensationStep triggers compensation for a specific step
func (cm *ChoreographyManager) triggerCompensationStep(ctx context.Context, instance *SagaInstance, step *SagaStep) error {
	if step.CompensationAction == "" {
		return nil // No compensation needed
	}

	cm.logger.WithFields(logrus.Fields{
		"saga_id":             instance.ID,
		"step_id":             step.ID,
		"compensation_action": step.CompensationAction,
	}).Info("Triggering step compensation")

	// Create compensation event
	compensationEventType := domain.EventType("compensation." + string(step.EventType))
	if step.CompensationEventType != nil {
		compensationEventType = *step.CompensationEventType
	}

	stepInstance := instance.GetStepByID(step.ID)
	compensationData := instance.Data
	if stepInstance != nil && stepInstance.Result != nil {
		compensationData = stepInstance.Result
	}

	// Publish compensation event
	return cm.publishCompensationEvent(ctx, instance.ID, step, compensationEventType, compensationData)
}

// applyChoreographyRules applies choreography rules to determine next actions
func (cm *ChoreographyManager) applyChoreographyRules(ctx context.Context, event *SagaEvent, instance *SagaInstance) error {
	// Convert SagaEvent to BaseEvent for rule processing
	baseEvent := &domain.BaseEvent{
		ID:        event.ID,
		Type:      domain.EventType(event.EventType),
		Source:    event.ServiceName,
		Timestamp: event.Timestamp,
	}

	// Set event data
	if err := baseEvent.SetData(event.Data); err != nil {
		return fmt.Errorf("failed to set event data: %w", err)
	}

	// Apply rules
	for _, rule := range cm.rules {
		if rule.TriggerEvent == baseEvent.Type {
			if cm.evaluateRuleConditions(rule.Conditions, event, instance) {
				if err := cm.executeRuleActions(ctx, rule.Actions, event, instance); err != nil {
					cm.logger.WithError(err).WithField("rule_id", rule.ID).Error("Failed to execute rule actions")
					continue
				}
			}
		}
	}

	return nil
}

// evaluateRuleConditions evaluates whether rule conditions are met
func (cm *ChoreographyManager) evaluateRuleConditions(conditions []ChoreographyCondition, event *SagaEvent, instance *SagaInstance) bool {
	for _, condition := range conditions {
		if !cm.evaluateCondition(condition, event, instance) {
			return false
		}
	}
	return true
}

// evaluateCondition evaluates a single choreography condition
func (cm *ChoreographyManager) evaluateCondition(condition ChoreographyCondition, event *SagaEvent, instance *SagaInstance) bool {
	var fieldValue interface{}

	// Get field value from event or instance
	switch condition.Field {
	case "saga_state":
		fieldValue = string(instance.State)
	case "event_type":
		fieldValue = string(event.EventType)
	case "service_name":
		fieldValue = event.ServiceName
	case "step_id":
		fieldValue = event.StepID
	default:
		// Check in event data
		if event.Data != nil {
			fieldValue = event.Data[condition.Field]
		}
	}

	// Evaluate condition based on operator
	switch condition.Operator {
	case "eq":
		return fieldValue == condition.Value
	case "neq":
		return fieldValue != condition.Value
	case "in":
		if values, ok := condition.Value.([]interface{}); ok {
			for _, v := range values {
				if fieldValue == v {
					return true
				}
			}
		}
		return false
	default:
		return false
	}
}

// executeRuleActions executes the actions defined in a choreography rule
func (cm *ChoreographyManager) executeRuleActions(ctx context.Context, actions []ChoreographyAction, event *SagaEvent, instance *SagaInstance) error {
	for _, action := range actions {
		switch action.Type {
		case "publish_event":
			if err := cm.publishActionEvent(ctx, action, event, instance); err != nil {
				return fmt.Errorf("failed to publish action event: %w", err)
			}
		case "trigger_step":
			if err := cm.triggerActionStep(ctx, action, event, instance); err != nil {
				return fmt.Errorf("failed to trigger action step: %w", err)
			}
		case "update_state":
			if err := cm.updateActionState(ctx, action, event, instance); err != nil {
				return fmt.Errorf("failed to update action state: %w", err)
			}
		}
	}
	return nil
}

// publishActionEvent publishes an event as part of a choreography rule action
func (cm *ChoreographyManager) publishActionEvent(ctx context.Context, action ChoreographyAction, event *SagaEvent, instance *SagaInstance) error {
	actionEvent, err := cm.createSagaEvent(
		instance.ID,
		event.StepID,
		SagaEventType(action.EventType),
		action.Target,
		action.Type,
		action.Data,
		nil,
		"",
	)
	if err != nil {
		return fmt.Errorf("failed to create action event: %w", err)
	}

	return cm.publishSagaEvent(ctx, actionEvent)
}

// triggerActionStep triggers a step as part of a choreography rule action
func (cm *ChoreographyManager) triggerActionStep(ctx context.Context, action ChoreographyAction, event *SagaEvent, instance *SagaInstance) error {
	// Find the step to trigger
	var targetStep *SagaStep
	for i := range instance.Definition.Steps {
		if instance.Definition.Steps[i].ID == action.Target {
			targetStep = &instance.Definition.Steps[i]
			break
		}
	}

	if targetStep == nil {
		return fmt.Errorf("target step not found: %s", action.Target)
	}

	return cm.triggerStep(ctx, instance, targetStep)
}

// updateActionState updates state as part of a choreography rule action
func (cm *ChoreographyManager) updateActionState(ctx context.Context, action ChoreographyAction, event *SagaEvent, instance *SagaInstance) error {
	// Update saga or step state based on action data
	if stateValue, ok := action.Data["saga_state"]; ok {
		if state, ok := stateValue.(string); ok {
			instance.State = SagaState(state)
			instance.UpdatedAt = time.Now().UTC()
		}
	}

	if stepID, ok := action.Data["step_id"]; ok {
		if stateValue, ok := action.Data["step_state"]; ok {
			if stepInstance := instance.GetStepByID(stepID.(string)); stepInstance != nil {
				stepInstance.State = SagaStepState(stateValue.(string))
				instance.UpdatedAt = time.Now().UTC()
			}
		}
	}

	return nil
}

// triggerNextSteps identifies and triggers steps that can now run
func (cm *ChoreographyManager) triggerNextSteps(ctx context.Context, instance *SagaInstance, completedStepID string) error {
	// Find steps that depend on the completed step
	for i := range instance.Definition.Steps {
		step := &instance.Definition.Steps[i]
		stepInstance := instance.GetStepByID(step.ID)

		// Skip if step is not pending
		if stepInstance == nil || stepInstance.State != SagaStepStatePending {
			continue
		}

		// Check if all dependencies are satisfied
		if cm.areStepDependenciesSatisfied(instance, step) {
			if err := cm.triggerStep(ctx, instance, step); err != nil {
				cm.logger.WithError(err).WithFields(logrus.Fields{
					"saga_id": instance.ID,
					"step_id": step.ID,
				}).Error("Failed to trigger dependent step")
				continue
			}
		}
	}

	return nil
}

// areStepDependenciesSatisfied checks if all dependencies for a step are satisfied
func (cm *ChoreographyManager) areStepDependenciesSatisfied(instance *SagaInstance, step *SagaStep) bool {
	for _, depID := range step.Dependencies {
		depStep := instance.GetStepByID(depID)
		if depStep == nil || depStep.State != SagaStepStateCompleted {
			return false
		}
	}
	return true
}

// isSagaComplete checks if all steps in the saga are completed
func (cm *ChoreographyManager) isSagaComplete(instance *SagaInstance) bool {
	for _, step := range instance.Steps {
		if step.State != SagaStepStateCompleted && step.State != SagaStepStateSkipped {
			return false
		}
	}
	return true
}

// completeSaga marks the saga as completed and publishes completion event
func (cm *ChoreographyManager) completeSaga(ctx context.Context, instance *SagaInstance) error {
	cm.logger.WithField("saga_id", instance.ID).Info("Saga completed successfully")

	instance.MarkAsCompleted()

	// Create completion event
	completionEvent, err := cm.createSagaEvent(
		instance.ID,
		"",
		SagaEventTypeCompleted,
		"",
		"",
		instance.Data,
		nil,
		"",
	)
	if err != nil {
		return fmt.Errorf("failed to create completion event: %w", err)
	}

	return cm.publishSagaEvent(ctx, completionEvent)
}

// createSagaEvent creates a saga event
func (cm *ChoreographyManager) createSagaEvent(sagaID, stepID string, eventType SagaEventType, serviceName, action string, data, result map[string]interface{}, errorMsg string) (*SagaEvent, error) {
	return &SagaEvent{
		ID:          uuid.New().String(),
		SagaID:      sagaID,
		StepID:      stepID,
		EventType:   eventType,
		ServiceName: serviceName,
		Action:      action,
		Data:        data,
		Result:      result,
		Error:       errorMsg,
		Timestamp:   time.Now().UTC(),
	}, nil
}

// publishSagaEvent publishes a saga event to Kafka
func (cm *ChoreographyManager) publishSagaEvent(ctx context.Context, event *SagaEvent) error {
	if cm.producer == nil {
		cm.logger.Warning("Kafka producer not available, event not published")
		return nil
	}

	eventBytes, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal saga event: %w", err)
	}

	message := kafka.Message{
		Key:   []byte(event.SagaID),
		Value: eventBytes,
		Headers: []kafka.Header{
			{Key: "event-type", Value: []byte(event.EventType)},
			{Key: "saga-id", Value: []byte(event.SagaID)},
		},
	}

	if err := cm.producer.WriteMessages(ctx, message); err != nil {
		return fmt.Errorf("failed to publish saga event: %w", err)
	}

	return nil
}

// publishCompensationEvent publishes a compensation event
func (cm *ChoreographyManager) publishCompensationEvent(ctx context.Context, sagaID string, step *SagaStep, eventType domain.EventType, data map[string]interface{}) error {
	compensationCommand := &CompensationCommand{
		ID:               uuid.New().String(),
		SagaID:           sagaID,
		StepID:           step.ID,
		ServiceName:      step.ServiceName,
		Action:           step.CompensationAction,
		CompensationData: data,
		Timestamp:        time.Now().UTC(),
	}

	if cm.kafkaManager != nil {
		producer, err := cm.kafkaManager.GetProducer(cm.config.CompensationTopic)
		if err != nil {
			return fmt.Errorf("failed to get compensation producer: %w", err)
		}

		commandBytes, err := json.Marshal(compensationCommand)
		if err != nil {
			return fmt.Errorf("failed to marshal compensation command: %w", err)
		}

		message := kafka.Message{
			Key:   []byte(sagaID),
			Value: commandBytes,
			Headers: []kafka.Header{
				{Key: "event-type", Value: []byte(eventType)},
				{Key: "saga-id", Value: []byte(sagaID)},
				{Key: "step-id", Value: []byte(step.ID)},
			},
		}

		return producer.WriteMessages(ctx, message)
	}

	return nil
}

// publishSagaCompensated publishes a saga compensated event
func (cm *ChoreographyManager) publishSagaCompensated(ctx context.Context, instance *SagaInstance) error {
	compensatedEvent, err := cm.createSagaEvent(
		instance.ID,
		"",
		SagaEventTypeCompensationCompleted,
		"",
		"",
		instance.Data,
		nil,
		"",
	)
	if err != nil {
		return fmt.Errorf("failed to create compensated event: %w", err)
	}

	return cm.publishSagaEvent(ctx, compensatedEvent)
}

// RegisterChoreographyRule registers a choreography rule
func (cm *ChoreographyManager) RegisterChoreographyRule(rule *ChoreographyRule) error {
	cm.rules[rule.ID] = rule
	cm.logger.WithField("rule_id", rule.ID).Info("Choreography rule registered")
	return nil
}

// RegisterEventHandler registers an event handler for choreography
func (cm *ChoreographyManager) RegisterEventHandler(eventType domain.EventType, handler ChoreographyEventHandler) {
	if cm.eventHandlers[eventType] == nil {
		cm.eventHandlers[eventType] = make([]ChoreographyEventHandler, 0)
	}
	cm.eventHandlers[eventType] = append(cm.eventHandlers[eventType], handler)

	cm.logger.WithField("event_type", eventType).Info("Choreography event handler registered")
}

// GetHealthStatus returns the health status of the choreography manager
func (cm *ChoreographyManager) GetHealthStatus() map[string]interface{} {
	return map[string]interface{}{
		"initialized":    cm.isInitialized,
		"rules_count":    len(cm.rules),
		"handlers_count": len(cm.eventHandlers),
		"kafka_enabled":  cm.kafkaManager != nil && cm.kafkaManager.IsEnabled(),
		"timestamp":      time.Now().UTC(),
	}
}

// Shutdown gracefully shuts down the choreography manager
func (cm *ChoreographyManager) Shutdown(ctx context.Context) error {
	cm.logger.Info("Shutting down Choreography Manager")

	// Signal shutdown
	close(cm.shutdownChan)

	// Close Kafka consumer if available
	if cm.consumer != nil {
		if err := cm.consumer.Close(); err != nil {
			cm.logger.WithError(err).Warning("Error closing Kafka consumer")
		}
	}

	// Note: Producer is managed by the Kafka manager, so we don't close it here

	cm.logger.Info("Choreography Manager shutdown completed")
	return nil
}
