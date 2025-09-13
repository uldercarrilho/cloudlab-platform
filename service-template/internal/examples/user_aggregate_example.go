package examples

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
)

// UserAggregate represents a user aggregate with event sourcing capabilities
type UserAggregate struct {
	*domain.EventSourcingAggregate

	// User state
	email     string
	username  string
	profile   map[string]interface{}
	status    UserStatus
	createdAt time.Time
	updatedAt time.Time
}

// UserStatus represents the status of a user
type UserStatus string

const (
	UserStatusActive    UserStatus = "active"
	UserStatusInactive  UserStatus = "inactive"
	UserStatusSuspended UserStatus = "suspended"
	UserStatusDeleted   UserStatus = "deleted"
)

// NewUserAggregate creates a new user aggregate
func NewUserAggregate(id string, logger *logrus.Logger) *UserAggregate {
	if id == "" {
		id = uuid.New().String()
	}

	aggregate := &UserAggregate{
		EventSourcingAggregate: domain.NewEventSourcingAggregate(id, "User", logger),
		profile:                make(map[string]interface{}),
		status:                 UserStatusInactive,
		createdAt:              time.Now().UTC(),
		updatedAt:              time.Now().UTC(),
	}

	// Register event handlers
	aggregate.RegisterEventHandler(string(domain.EventTypeUserCreated), aggregate.handleUserCreated)
	aggregate.RegisterEventHandler(string(domain.EventTypeUserUpdated), aggregate.handleUserUpdated)
	aggregate.RegisterEventHandler(string(domain.EventTypeUserDeleted), aggregate.handleUserDeleted)
	aggregate.RegisterEventHandler(string(domain.EventTypeUserActivated), aggregate.handleUserActivated)
	aggregate.RegisterEventHandler(string(domain.EventTypeUserDeactivated), aggregate.handleUserDeactivated)

	return aggregate
}

// CreateUser creates a new user (domain command)
func (u *UserAggregate) CreateUser(email, username string, profile map[string]interface{}) error {
	if u.GetVersion() > 0 {
		return fmt.Errorf("user already exists")
	}

	if email == "" {
		return fmt.Errorf("email is required")
	}

	if username == "" {
		return fmt.Errorf("username is required")
	}

	// Raise user created event
	eventData := domain.UserCreatedEvent{
		UserID:   u.GetID(),
		Email:    email,
		Username: username,
		Profile:  profile,
	}

	return u.RaiseEvent(domain.EventTypeUserCreated, eventData)
}

// UpdateUser updates user information (domain command)
func (u *UserAggregate) UpdateUser(changes map[string]interface{}) error {
	if u.GetVersion() == 0 {
		return fmt.Errorf("user does not exist")
	}

	if u.status == UserStatusDeleted {
		return fmt.Errorf("cannot update deleted user")
	}

	if len(changes) == 0 {
		return fmt.Errorf("no changes provided")
	}

	// Capture previous values for audit
	previousValues := make(map[string]interface{})
	for field := range changes {
		switch field {
		case "email":
			previousValues["email"] = u.email
		case "username":
			previousValues["username"] = u.username
		case "profile":
			previousValues["profile"] = u.profile
		}
	}

	// Raise user updated event
	eventData := domain.UserUpdatedEvent{
		UserID:         u.GetID(),
		Changes:        changes,
		PreviousValues: previousValues,
	}

	return u.RaiseEvent(domain.EventTypeUserUpdated, eventData)
}

// DeleteUser marks user as deleted (domain command)
func (u *UserAggregate) DeleteUser(reason string) error {
	if u.GetVersion() == 0 {
		return fmt.Errorf("user does not exist")
	}

	if u.status == UserStatusDeleted {
		return fmt.Errorf("user is already deleted")
	}

	// Raise user deleted event
	eventData := domain.UserDeletedEvent{
		UserID: u.GetID(),
		Reason: reason,
	}

	return u.RaiseEvent(domain.EventTypeUserDeleted, eventData)
}

// ActivateUser activates the user (domain command)
func (u *UserAggregate) ActivateUser() error {
	if u.GetVersion() == 0 {
		return fmt.Errorf("user does not exist")
	}

	if u.status == UserStatusDeleted {
		return fmt.Errorf("cannot activate deleted user")
	}

	if u.status == UserStatusActive {
		return fmt.Errorf("user is already active")
	}

	// Raise user activated event
	eventData := map[string]interface{}{
		"user_id":         u.GetID(),
		"previous_status": string(u.status),
	}

	return u.RaiseEvent(domain.EventTypeUserActivated, eventData)
}

// DeactivateUser deactivates the user (domain command)
func (u *UserAggregate) DeactivateUser() error {
	if u.GetVersion() == 0 {
		return fmt.Errorf("user does not exist")
	}

	if u.status == UserStatusDeleted {
		return fmt.Errorf("cannot deactivate deleted user")
	}

	if u.status == UserStatusInactive {
		return fmt.Errorf("user is already inactive")
	}

	// Raise user deactivated event
	eventData := map[string]interface{}{
		"user_id":         u.GetID(),
		"previous_status": string(u.status),
	}

	return u.RaiseEvent(domain.EventTypeUserDeactivated, eventData)
}

// Event Handlers

// handleUserCreated handles user created events
func (u *UserAggregate) handleUserCreated(event domain.DomainEvent) error {
	var eventData domain.UserCreatedEvent
	if err := event.GetData(&eventData); err != nil {
		return fmt.Errorf("failed to unmarshal user created event: %w", err)
	}

	u.email = eventData.Email
	u.username = eventData.Username
	if eventData.Profile != nil {
		u.profile = eventData.Profile
	}
	u.status = UserStatusActive
	u.createdAt = event.Timestamp
	u.updatedAt = event.Timestamp

	return nil
}

// handleUserUpdated handles user updated events
func (u *UserAggregate) handleUserUpdated(event domain.DomainEvent) error {
	var eventData domain.UserUpdatedEvent
	if err := event.GetData(&eventData); err != nil {
		return fmt.Errorf("failed to unmarshal user updated event: %w", err)
	}

	// Apply changes
	for field, newValue := range eventData.Changes {
		switch field {
		case "email":
			if email, ok := newValue.(string); ok {
				u.email = email
			}
		case "username":
			if username, ok := newValue.(string); ok {
				u.username = username
			}
		case "profile":
			if profile, ok := newValue.(map[string]interface{}); ok {
				u.profile = profile
			}
		}
	}
	u.updatedAt = event.Timestamp

	return nil
}

// handleUserDeleted handles user deleted events
func (u *UserAggregate) handleUserDeleted(event domain.DomainEvent) error {
	u.status = UserStatusDeleted
	u.updatedAt = event.Timestamp
	return nil
}

// handleUserActivated handles user activated events
func (u *UserAggregate) handleUserActivated(event domain.DomainEvent) error {
	u.status = UserStatusActive
	u.updatedAt = event.Timestamp
	return nil
}

// handleUserDeactivated handles user deactivated events
func (u *UserAggregate) handleUserDeactivated(event domain.DomainEvent) error {
	u.status = UserStatusInactive
	u.updatedAt = event.Timestamp
	return nil
}

// Query Methods (for read operations)

// GetEmail returns the user's email
func (u *UserAggregate) GetEmail() string {
	return u.email
}

// GetUsername returns the user's username
func (u *UserAggregate) GetUsername() string {
	return u.username
}

// GetProfile returns the user's profile
func (u *UserAggregate) GetProfile() map[string]interface{} {
	return u.profile
}

// GetStatus returns the user's status
func (u *UserAggregate) GetStatus() UserStatus {
	return u.status
}

// IsActive checks if the user is active
func (u *UserAggregate) IsActive() bool {
	return u.status == UserStatusActive
}

// IsDeleted checks if the user is deleted
func (u *UserAggregate) IsDeleted() bool {
	return u.status == UserStatusDeleted
}

// Snapshot Support

// GetSnapshot returns the current state for snapshotting
func (u *UserAggregate) GetSnapshot() (interface{}, error) {
	baseSnapshot, err := u.EventSourcingAggregate.GetSnapshot()
	if err != nil {
		return nil, err
	}

	baseMap, ok := baseSnapshot.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("invalid base snapshot format")
	}

	// Add user-specific state
	userSnapshot := make(map[string]interface{})
	for k, v := range baseMap {
		userSnapshot[k] = v
	}

	userSnapshot["email"] = u.email
	userSnapshot["username"] = u.username
	userSnapshot["profile"] = u.profile
	userSnapshot["status"] = string(u.status)
	userSnapshot["user_created_at"] = u.createdAt
	userSnapshot["user_updated_at"] = u.updatedAt

	return userSnapshot, nil
}

// LoadFromSnapshot reconstructs the user aggregate from a snapshot
func (u *UserAggregate) LoadFromSnapshot(snapshot interface{}, version int64) error {
	// Load base aggregate state
	if err := u.EventSourcingAggregate.LoadFromSnapshot(snapshot, version); err != nil {
		return err
	}

	snapshotMap, ok := snapshot.(map[string]interface{})
	if !ok {
		return fmt.Errorf("invalid snapshot format")
	}

	// Load user-specific state
	if email, ok := snapshotMap["email"].(string); ok {
		u.email = email
	}
	if username, ok := snapshotMap["username"].(string); ok {
		u.username = username
	}
	if profile, ok := snapshotMap["profile"].(map[string]interface{}); ok {
		u.profile = profile
	}
	if status, ok := snapshotMap["status"].(string); ok {
		u.status = UserStatus(status)
	}
	if createdAt, ok := snapshotMap["user_created_at"].(string); ok {
		if parsed, err := time.Parse(time.RFC3339, createdAt); err == nil {
			u.createdAt = parsed
		}
	}
	if updatedAt, ok := snapshotMap["user_updated_at"].(string); ok {
		if parsed, err := time.Parse(time.RFC3339, updatedAt); err == nil {
			u.updatedAt = parsed
		}
	}

	return nil
}

// UserAggregateFactory creates user aggregate instances
type UserAggregateFactory struct {
	logger *logrus.Logger
}

// NewUserAggregateFactory creates a new user aggregate factory
func NewUserAggregateFactory(logger *logrus.Logger) *UserAggregateFactory {
	return &UserAggregateFactory{
		logger: logger,
	}
}

// Create creates a new user aggregate instance
func (f *UserAggregateFactory) Create(id string) (domain.AggregateRoot, error) {
	return NewUserAggregate(id, f.logger), nil
}

// EventSourcingExample demonstrates event sourcing patterns
func EventSourcingExample(ctx context.Context, logger *logrus.Logger) error {
	logger.Info("Starting Event Sourcing Example")

	// Create a new user aggregate
	userID := uuid.New().String()
	user := NewUserAggregate(userID, logger)

	// Create user
	err := user.CreateUser("john.doe@example.com", "johndoe", map[string]interface{}{
		"first_name": "John",
		"last_name":  "Doe",
		"age":        30,
	})
	if err != nil {
		return fmt.Errorf("failed to create user: %w", err)
	}

	// Update user
	err = user.UpdateUser(map[string]interface{}{
		"profile": map[string]interface{}{
			"first_name": "John",
			"last_name":  "Smith",
			"age":        31,
			"city":       "New York",
		},
	})
	if err != nil {
		return fmt.Errorf("failed to update user: %w", err)
	}

	// Deactivate user
	err = user.DeactivateUser()
	if err != nil {
		return fmt.Errorf("failed to deactivate user: %w", err)
	}

	// Activate user again
	err = user.ActivateUser()
	if err != nil {
		return fmt.Errorf("failed to activate user: %w", err)
	}

	// Show uncommitted events
	events := user.GetUncommittedEvents()
	logger.WithFields(logrus.Fields{
		"user_id":            userID,
		"uncommitted_events": len(events),
		"current_version":    user.GetVersion(),
		"email":              user.GetEmail(),
		"username":           user.GetUsername(),
		"status":             string(user.GetStatus()),
	}).Info("User aggregate state after operations")

	// Display events
	for i, event := range events {
		eventJSON, _ := json.MarshalIndent(event, "", "  ")
		logger.WithFields(logrus.Fields{
			"event_number": i + 1,
			"event_type":   event.Type,
			"version":      event.Version,
		}).Infof("Event: %s", string(eventJSON))
	}

	// Test snapshot functionality
	snapshot, err := user.GetSnapshot()
	if err != nil {
		return fmt.Errorf("failed to get snapshot: %w", err)
	}

	snapshotJSON, _ := json.MarshalIndent(snapshot, "", "  ")
	logger.Infof("User snapshot: %s", string(snapshotJSON))

	// Test loading from snapshot
	newUser := NewUserAggregate("", logger)
	err = newUser.LoadFromSnapshot(snapshot, user.GetVersion())
	if err != nil {
		return fmt.Errorf("failed to load from snapshot: %w", err)
	}

	logger.WithFields(logrus.Fields{
		"original_id":           user.GetID(),
		"reconstructed_id":      newUser.GetID(),
		"original_email":        user.GetEmail(),
		"reconstructed_email":   newUser.GetEmail(),
		"original_version":      user.GetVersion(),
		"reconstructed_version": newUser.GetVersion(),
	}).Info("Snapshot reconstruction comparison")

	// Test event replay
	replayUser := NewUserAggregate(userID, logger)
	if err := replayUser.LoadFromHistory(events); err != nil {
		return fmt.Errorf("failed to replay events: %w", err)
	}

	logger.WithFields(logrus.Fields{
		"replayed_version": replayUser.GetVersion(),
		"replayed_email":   replayUser.GetEmail(),
		"replayed_status":  string(replayUser.GetStatus()),
	}).Info("Event replay completed")

	logger.Info("Event Sourcing Example completed successfully")
	return nil
}
