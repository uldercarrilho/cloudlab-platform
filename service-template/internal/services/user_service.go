package services

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
)

// MockUserService is a mock implementation of the UserService interface
// This is provided as a template - replace with real implementation
type MockUserService struct {
	logger *logrus.Logger
	users  map[uuid.UUID]*domain.User
}

// NewMockUserService creates a new mock user service
func NewMockUserService(logger *logrus.Logger) *MockUserService {
	service := &MockUserService{
		logger: logger,
		users:  make(map[uuid.UUID]*domain.User),
	}

	// Add some sample data
	service.seedData()

	return service
}

// seedData adds sample users for testing
func (s *MockUserService) seedData() {
	now := time.Now()

	// Sample user 1
	user1ID := uuid.New()
	s.users[user1ID] = &domain.User{
		ID:     user1ID,
		Email:  "john.doe@example.com",
		Name:   "John Doe",
		Status: domain.UserStatusActive,
		Profile: &domain.UserProfile{
			FirstName: "John",
			LastName:  "Doe",
			Avatar:    "https://example.com/avatar1.jpg",
			Preferences: map[string]interface{}{
				"theme": "dark",
				"lang":  "en",
			},
		},
		CreatedAt: now.Add(-24 * time.Hour),
		UpdatedAt: now.Add(-1 * time.Hour),
	}

	// Sample user 2
	user2ID := uuid.New()
	s.users[user2ID] = &domain.User{
		ID:     user2ID,
		Email:  "jane.smith@example.com",
		Name:   "Jane Smith",
		Status: domain.UserStatusActive,
		Profile: &domain.UserProfile{
			FirstName: "Jane",
			LastName:  "Smith",
			Avatar:    "https://example.com/avatar2.jpg",
			Preferences: map[string]interface{}{
				"theme": "light",
				"lang":  "es",
			},
		},
		CreatedAt: now.Add(-48 * time.Hour),
		UpdatedAt: now.Add(-2 * time.Hour),
	}

	// Sample user 3
	user3ID := uuid.New()
	s.users[user3ID] = &domain.User{
		ID:        user3ID,
		Email:     "bob.wilson@example.com",
		Name:      "Bob Wilson",
		Status:    domain.UserStatusPending,
		Profile:   nil,
		CreatedAt: now.Add(-12 * time.Hour),
		UpdatedAt: now.Add(-30 * time.Minute),
	}
}

// GetUser retrieves a user by ID
func (s *MockUserService) GetUser(ctx context.Context, id uuid.UUID) (*domain.User, error) {
	s.logger.WithContext(ctx).WithField("user_id", id).Debug("Getting user")

	user, exists := s.users[id]
	if !exists {
		return nil, fmt.Errorf("user not found")
	}

	return user, nil
}

// GetUsers retrieves users with filtering, ordering, and pagination
func (s *MockUserService) GetUsers(ctx context.Context, filter *domain.UserFilter, orderBy *domain.UserOrderBy, limit, offset int) ([]*domain.User, int, error) {
	s.logger.WithContext(ctx).WithFields(logrus.Fields{
		"limit":  limit,
		"offset": offset,
	}).Debug("Getting users")

	var users []*domain.User

	// Apply filters
	for _, user := range s.users {
		if s.matchesFilter(user, filter) {
			users = append(users, user)
		}
	}

	// Apply ordering
	if orderBy != nil {
		s.sortUsers(users, orderBy)
	}

	totalCount := len(users)

	// Apply pagination
	start := offset
	end := offset + limit

	if start > len(users) {
		return []*domain.User{}, totalCount, nil
	}

	if end > len(users) {
		end = len(users)
	}

	return users[start:end], totalCount, nil
}

// CreateUser creates a new user
func (s *MockUserService) CreateUser(ctx context.Context, input *domain.CreateUserInput) (*domain.User, error) {
	s.logger.WithContext(ctx).WithField("email", input.Email).Debug("Creating user")

	// Check if user already exists (by email)
	for _, user := range s.users {
		if user.Email == input.Email {
			return nil, fmt.Errorf("user with email %s already exists", input.Email)
		}
	}

	now := time.Now()
	// Convert UserProfileInput to UserProfile
	var profile *domain.UserProfile
	if input.Profile != nil {
		profile = &domain.UserProfile{
			FirstName:   getStringValue(input.Profile.FirstName),
			LastName:    getStringValue(input.Profile.LastName),
			Avatar:      getStringValue(input.Profile.Avatar),
			Preferences: input.Profile.Preferences,
		}
	}

	user := &domain.User{
		ID:        uuid.New(),
		Email:     input.Email,
		Name:      input.Name,
		Status:    domain.UserStatusActive,
		Profile:   profile,
		CreatedAt: now,
		UpdatedAt: now,
	}

	s.users[user.ID] = user

	return user, nil
}

// UpdateUser updates an existing user
func (s *MockUserService) UpdateUser(ctx context.Context, input *domain.UpdateUserInput) (*domain.User, error) {
	s.logger.WithContext(ctx).WithField("user_id", input.ID).Debug("Updating user")

	user, exists := s.users[input.ID]
	if !exists {
		return nil, fmt.Errorf("user not found")
	}

	// Update fields if provided
	if input.Name != nil {
		user.Name = *input.Name
	}

	if input.Status != nil {
		user.Status = *input.Status
	}

	if input.Profile != nil {
		if user.Profile == nil {
			user.Profile = &domain.UserProfile{}
		}

		if input.Profile.FirstName != nil {
			user.Profile.FirstName = *input.Profile.FirstName
		}

		if input.Profile.LastName != nil {
			user.Profile.LastName = *input.Profile.LastName
		}

		if input.Profile.Avatar != nil {
			user.Profile.Avatar = *input.Profile.Avatar
		}

		if input.Profile.Preferences != nil {
			user.Profile.Preferences = input.Profile.Preferences
		}
	}

	user.UpdatedAt = time.Now()

	return user, nil
}

// DeleteUser deletes a user
func (s *MockUserService) DeleteUser(ctx context.Context, id uuid.UUID) error {
	s.logger.WithContext(ctx).WithField("user_id", id).Debug("Deleting user")

	_, exists := s.users[id]
	if !exists {
		return fmt.Errorf("user not found")
	}

	delete(s.users, id)

	return nil
}

// matchesFilter checks if a user matches the given filter
func (s *MockUserService) matchesFilter(user *domain.User, filter *domain.UserFilter) bool {
	if filter == nil {
		return true
	}

	if filter.Status != nil && user.Status != *filter.Status {
		return false
	}

	if filter.Email != nil && user.Email != *filter.Email {
		return false
	}

	if filter.Name != nil && user.Name != *filter.Name {
		return false
	}

	return true
}

// sortUsers sorts users according to the orderBy specification
func (s *MockUserService) sortUsers(users []*domain.User, orderBy *domain.UserOrderBy) {
	// Simple bubble sort implementation for demonstration
	// In production, use a proper sorting algorithm
	n := len(users)
	for i := 0; i < n-1; i++ {
		for j := 0; j < n-i-1; j++ {
			if s.shouldSwap(users[j], users[j+1], orderBy) {
				users[j], users[j+1] = users[j+1], users[j]
			}
		}
	}
}

// shouldSwap determines if two users should be swapped based on the orderBy specification
func (s *MockUserService) shouldSwap(a, b *domain.User, orderBy *domain.UserOrderBy) bool {
	var aValue, bValue interface{}

	switch orderBy.Field {
	case domain.UserOrderFieldCreatedAt:
		aValue = a.CreatedAt
		bValue = b.CreatedAt
	case domain.UserOrderFieldUpdatedAt:
		aValue = a.UpdatedAt
		bValue = b.UpdatedAt
	case domain.UserOrderFieldEmail:
		aValue = a.Email
		bValue = b.Email
	case domain.UserOrderFieldName:
		aValue = a.Name
		bValue = b.Name
	default:
		return false
	}

	// Compare values
	var shouldSwap bool
	switch aVal := aValue.(type) {
	case time.Time:
		bVal := bValue.(time.Time)
		shouldSwap = aVal.After(bVal)
	case string:
		bVal := bValue.(string)
		shouldSwap = aVal > bVal
	}

	// Reverse if descending order
	if orderBy.Direction == domain.OrderDirectionDesc {
		shouldSwap = !shouldSwap
	}

	return shouldSwap
}

// getStringValue safely dereferences a string pointer
func getStringValue(ptr *string) string {
	if ptr == nil {
		return ""
	}
	return *ptr
}
