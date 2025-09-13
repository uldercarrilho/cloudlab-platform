package saga

import (
	"context"
	"time"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
)

// SagaState represents the current state of a saga
type SagaState string

const (
	SagaStateStarted      SagaState = "started"
	SagaStateRunning      SagaState = "running"
	SagaStateCompleted    SagaState = "completed"
	SagaStateFailed       SagaState = "failed"
	SagaStateCompensating SagaState = "compensating"
	SagaStateCompensated  SagaState = "compensated"
)

// SagaStepState represents the current state of a saga step
type SagaStepState string

const (
	SagaStepStatePending      SagaStepState = "pending"
	SagaStepStateRunning      SagaStepState = "running"
	SagaStepStateCompleted    SagaStepState = "completed"
	SagaStepStateFailed       SagaStepState = "failed"
	SagaStepStateCompensating SagaStepState = "compensating"
	SagaStepStateCompensated  SagaStepState = "compensated"
	SagaStepStateSkipped      SagaStepState = "skipped"
)

// SagaEventType represents types of saga events
type SagaEventType string

const (
	SagaEventTypeStarted               SagaEventType = "saga.started"
	SagaEventTypeStepStarted           SagaEventType = "saga.step.started"
	SagaEventTypeStepCompleted         SagaEventType = "saga.step.completed"
	SagaEventTypeStepFailed            SagaEventType = "saga.step.failed"
	SagaEventTypeCompleted             SagaEventType = "saga.completed"
	SagaEventTypeFailed                SagaEventType = "saga.failed"
	SagaEventTypeCompensationStarted   SagaEventType = "saga.compensation.started"
	SagaEventTypeCompensationCompleted SagaEventType = "saga.compensation.completed"
)

// SagaDefinition defines the structure and flow of a saga
type SagaDefinition struct {
	ID          string                 `json:"id" yaml:"id"`
	Name        string                 `json:"name" yaml:"name"`
	Description string                 `json:"description" yaml:"description"`
	Version     string                 `json:"version" yaml:"version"`
	Steps       []SagaStep             `json:"steps" yaml:"steps"`
	Timeout     time.Duration          `json:"timeout" yaml:"timeout"`
	MaxRetries  int                    `json:"max_retries" yaml:"max_retries"`
	Metadata    map[string]interface{} `json:"metadata,omitempty" yaml:"metadata,omitempty"`
}

// SagaStep defines a single step in a saga
type SagaStep struct {
	ID                    string                 `json:"id" yaml:"id"`
	Name                  string                 `json:"name" yaml:"name"`
	ServiceName           string                 `json:"service_name" yaml:"service_name"`
	Action                string                 `json:"action" yaml:"action"`
	CompensationAction    string                 `json:"compensation_action,omitempty" yaml:"compensation_action,omitempty"`
	EventType             domain.EventType       `json:"event_type" yaml:"event_type"`
	CompensationEventType *domain.EventType      `json:"compensation_event_type,omitempty" yaml:"compensation_event_type,omitempty"`
	Dependencies          []string               `json:"dependencies,omitempty" yaml:"dependencies,omitempty"`
	Timeout               time.Duration          `json:"timeout" yaml:"timeout"`
	RetryPolicy           RetryPolicy            `json:"retry_policy" yaml:"retry_policy"`
	Metadata              map[string]interface{} `json:"metadata,omitempty" yaml:"metadata,omitempty"`
}

// RetryPolicy defines retry behavior for saga steps
type RetryPolicy struct {
	MaxAttempts     int           `json:"max_attempts" yaml:"max_attempts"`
	BackoffType     BackoffType   `json:"backoff_type" yaml:"backoff_type"`
	InitialDelay    time.Duration `json:"initial_delay" yaml:"initial_delay"`
	MaxDelay        time.Duration `json:"max_delay" yaml:"max_delay"`
	Multiplier      float64       `json:"multiplier" yaml:"multiplier"`
	RetriableErrors []string      `json:"retriable_errors,omitempty" yaml:"retriable_errors,omitempty"`
}

// BackoffType defines the type of backoff strategy
type BackoffType string

const (
	BackoffTypeLinear      BackoffType = "linear"
	BackoffTypeExponential BackoffType = "exponential"
	BackoffTypeFixed       BackoffType = "fixed"
)

// SagaInstance represents a running instance of a saga
type SagaInstance struct {
	ID          string                 `json:"id"`
	Definition  *SagaDefinition        `json:"definition"`
	State       SagaState              `json:"state"`
	Data        map[string]interface{} `json:"data"`
	Steps       []SagaStepInstance     `json:"steps"`
	CurrentStep int                    `json:"current_step"`
	StartedAt   time.Time              `json:"started_at"`
	UpdatedAt   time.Time              `json:"updated_at"`
	CompletedAt *time.Time             `json:"completed_at,omitempty"`
	FailedAt    *time.Time             `json:"failed_at,omitempty"`
	Error       string                 `json:"error,omitempty"`
	RetryCount  int                    `json:"retry_count"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
}

// SagaStepInstance represents the execution state of a saga step
type SagaStepInstance struct {
	StepID        string                 `json:"step_id"`
	State         SagaStepState          `json:"state"`
	Data          map[string]interface{} `json:"data,omitempty"`
	Result        map[string]interface{} `json:"result,omitempty"`
	Error         string                 `json:"error,omitempty"`
	RetryCount    int                    `json:"retry_count"`
	CreatedAt     time.Time              `json:"created_at"`
	StartedAt     *time.Time             `json:"started_at,omitempty"`
	CompletedAt   *time.Time             `json:"completed_at,omitempty"`
	FailedAt      *time.Time             `json:"failed_at,omitempty"`
	CompensatedAt *time.Time             `json:"compensated_at,omitempty"`
	NextRetryAt   *time.Time             `json:"next_retry_at,omitempty"`
	Metadata      map[string]interface{} `json:"metadata,omitempty"`
}

// SagaEvent represents an event in the saga choreography
type SagaEvent struct {
	ID            string                 `json:"id"`
	SagaID        string                 `json:"saga_id"`
	StepID        string                 `json:"step_id,omitempty"`
	EventType     SagaEventType          `json:"event_type"`
	ServiceName   string                 `json:"service_name"`
	Action        string                 `json:"action"`
	Data          map[string]interface{} `json:"data,omitempty"`
	Result        map[string]interface{} `json:"result,omitempty"`
	Error         string                 `json:"error,omitempty"`
	CorrelationID string                 `json:"correlation_id,omitempty"`
	Timestamp     time.Time              `json:"timestamp"`
	Metadata      map[string]interface{} `json:"metadata,omitempty"`
}

// CompensationCommand represents a command to execute compensation logic
type CompensationCommand struct {
	ID               string                 `json:"id"`
	SagaID           string                 `json:"saga_id"`
	StepID           string                 `json:"step_id"`
	ServiceName      string                 `json:"service_name"`
	Action           string                 `json:"action"`
	OriginalData     map[string]interface{} `json:"original_data,omitempty"`
	CompensationData map[string]interface{} `json:"compensation_data,omitempty"`
	Timestamp        time.Time              `json:"timestamp"`
	Metadata         map[string]interface{} `json:"metadata,omitempty"`
}

// SagaHandler interface for handling saga operations
type SagaHandler interface {
	// ExecuteStep executes a saga step
	ExecuteStep(ctx context.Context, instance *SagaInstance, step *SagaStep, data map[string]interface{}) (map[string]interface{}, error)

	// CompensateStep executes compensation for a saga step
	CompensateStep(ctx context.Context, instance *SagaInstance, step *SagaStep, originalData, result map[string]interface{}) error

	// CanRetry determines if a step can be retried
	CanRetry(ctx context.Context, instance *SagaInstance, step *SagaStep, err error, attemptCount int) bool

	// GetSupportedActions returns the actions this handler supports
	GetSupportedActions() []string
}

// ChoreographyRule defines rules for choreography-based saga execution
type ChoreographyRule struct {
	ID           string                  `json:"id"`
	TriggerEvent domain.EventType        `json:"trigger_event"`
	Conditions   []ChoreographyCondition `json:"conditions,omitempty"`
	Actions      []ChoreographyAction    `json:"actions"`
	Priority     int                     `json:"priority"`
	Metadata     map[string]interface{}  `json:"metadata,omitempty"`
}

// ChoreographyCondition defines a condition for choreography rules
type ChoreographyCondition struct {
	Field    string      `json:"field"`
	Operator string      `json:"operator"` // eq, neq, gt, lt, in, contains, etc.
	Value    interface{} `json:"value"`
}

// ChoreographyAction defines an action to take in choreography
type ChoreographyAction struct {
	Type      string                 `json:"type"` // publish_event, call_service, update_state, etc.
	Target    string                 `json:"target"`
	EventType domain.EventType       `json:"event_type,omitempty"`
	Data      map[string]interface{} `json:"data,omitempty"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

// SagaMetrics holds metrics about saga execution
type SagaMetrics struct {
	TotalSagas            int64            `json:"total_sagas"`
	ActiveSagas           int64            `json:"active_sagas"`
	CompletedSagas        int64            `json:"completed_sagas"`
	FailedSagas           int64            `json:"failed_sagas"`
	CompensatedSagas      int64            `json:"compensated_sagas"`
	AverageCompletionTime time.Duration    `json:"average_completion_time"`
	SagasByType           map[string]int64 `json:"sagas_by_type"`
	FailureReasons        map[string]int64 `json:"failure_reasons"`
	LastUpdated           time.Time        `json:"last_updated"`
}

// SagaAuditLog represents an audit log entry for saga operations
type SagaAuditLog struct {
	ID        string                 `json:"id"`
	SagaID    string                 `json:"saga_id"`
	StepID    string                 `json:"step_id,omitempty"`
	Action    string                 `json:"action"`
	Actor     string                 `json:"actor,omitempty"`
	Details   map[string]interface{} `json:"details,omitempty"`
	Timestamp time.Time              `json:"timestamp"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

// IsRetryable checks if a saga step instance can be retried
func (ssi *SagaStepInstance) IsRetryable(retryPolicy RetryPolicy) bool {
	return ssi.RetryCount < retryPolicy.MaxAttempts &&
		ssi.State == SagaStepStateFailed &&
		(ssi.NextRetryAt == nil || time.Now().After(*ssi.NextRetryAt))
}

// CalculateNextRetryDelay calculates the next retry delay based on the retry policy
func (ssi *SagaStepInstance) CalculateNextRetryDelay(retryPolicy RetryPolicy) time.Duration {
	switch retryPolicy.BackoffType {
	case BackoffTypeFixed:
		return retryPolicy.InitialDelay
	case BackoffTypeLinear:
		delay := time.Duration(ssi.RetryCount+1) * retryPolicy.InitialDelay
		if delay > retryPolicy.MaxDelay {
			return retryPolicy.MaxDelay
		}
		return delay
	case BackoffTypeExponential:
		multiplier := int(1) << uint(ssi.RetryCount) // 2^retryCount
		delay := time.Duration(int64(retryPolicy.InitialDelay) * int64(multiplier))
		if retryPolicy.Multiplier > 1.0 {
			delay = time.Duration(float64(delay) * retryPolicy.Multiplier)
		}
		if delay > retryPolicy.MaxDelay {
			return retryPolicy.MaxDelay
		}
		return delay
	default:
		return retryPolicy.InitialDelay
	}
}

// GetCompletedSteps returns the number of completed steps in the saga instance
func (si *SagaInstance) GetCompletedSteps() int {
	count := 0
	for _, step := range si.Steps {
		if step.State == SagaStepStateCompleted {
			count++
		}
	}
	return count
}

// GetFailedSteps returns the number of failed steps in the saga instance
func (si *SagaInstance) GetFailedSteps() int {
	count := 0
	for _, step := range si.Steps {
		if step.State == SagaStepStateFailed {
			count++
		}
	}
	return count
}

// GetProgress returns the completion progress as a percentage (0.0 to 1.0)
func (si *SagaInstance) GetProgress() float64 {
	if len(si.Steps) == 0 {
		return 0.0
	}

	completed := si.GetCompletedSteps()
	return float64(completed) / float64(len(si.Steps))
}

// GetDuration returns the duration the saga has been running
func (si *SagaInstance) GetDuration() time.Duration {
	if si.CompletedAt != nil {
		return si.CompletedAt.Sub(si.StartedAt)
	}
	if si.FailedAt != nil {
		return si.FailedAt.Sub(si.StartedAt)
	}
	return time.Since(si.StartedAt)
}

// IsCompleted checks if the saga is in a completed state
func (si *SagaInstance) IsCompleted() bool {
	return si.State == SagaStateCompleted ||
		si.State == SagaStateFailed ||
		si.State == SagaStateCompensated
}

// GetStepByID returns a step instance by its step ID
func (si *SagaInstance) GetStepByID(stepID string) *SagaStepInstance {
	for i := range si.Steps {
		if si.Steps[i].StepID == stepID {
			return &si.Steps[i]
		}
	}
	return nil
}

// MarkStepAsStarted marks a step as started
func (si *SagaInstance) MarkStepAsStarted(stepID string) {
	if step := si.GetStepByID(stepID); step != nil {
		step.State = SagaStepStateRunning
		now := time.Now().UTC()
		step.StartedAt = &now
		si.UpdatedAt = now
	}
}

// MarkStepAsCompleted marks a step as completed
func (si *SagaInstance) MarkStepAsCompleted(stepID string, result map[string]interface{}) {
	if step := si.GetStepByID(stepID); step != nil {
		step.State = SagaStepStateCompleted
		step.Result = result
		now := time.Now().UTC()
		step.CompletedAt = &now
		si.UpdatedAt = now
	}
}

// MarkStepAsFailed marks a step as failed
func (si *SagaInstance) MarkStepAsFailed(stepID string, err error, retryPolicy RetryPolicy) {
	if step := si.GetStepByID(stepID); step != nil {
		step.State = SagaStepStateFailed
		step.Error = err.Error()
		step.RetryCount++
		now := time.Now().UTC()
		step.FailedAt = &now

		// Calculate next retry time
		if step.IsRetryable(retryPolicy) {
			nextRetry := now.Add(step.CalculateNextRetryDelay(retryPolicy))
			step.NextRetryAt = &nextRetry
		}

		si.UpdatedAt = now
	}
}

// MarkAsCompleted marks the entire saga as completed
func (si *SagaInstance) MarkAsCompleted() {
	si.State = SagaStateCompleted
	now := time.Now().UTC()
	si.CompletedAt = &now
	si.UpdatedAt = now
}

// MarkAsFailed marks the entire saga as failed
func (si *SagaInstance) MarkAsFailed(err error) {
	si.State = SagaStateFailed
	si.Error = err.Error()
	now := time.Now().UTC()
	si.FailedAt = &now
	si.UpdatedAt = now
}

// MarkAsCompensating marks the saga as starting compensation
func (si *SagaInstance) MarkAsCompensating() {
	si.State = SagaStateCompensating
	si.UpdatedAt = time.Now().UTC()
}

// MarkAsCompensated marks the saga as successfully compensated
func (si *SagaInstance) MarkAsCompensated() {
	si.State = SagaStateCompensated
	si.UpdatedAt = time.Now().UTC()
}
