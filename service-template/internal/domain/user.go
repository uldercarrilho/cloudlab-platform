package domain

import (
	"time"

	"github.com/google/uuid"
)

// User represents a user in the system
type User struct {
	ID        uuid.UUID    `json:"id" db:"id"`
	Email     string       `json:"email" db:"email"`
	Name      string       `json:"name" db:"name"`
	Status    UserStatus   `json:"status" db:"status"`
	Profile   *UserProfile `json:"profile,omitempty" db:"profile"`
	CreatedAt time.Time    `json:"createdAt" db:"created_at"`
	UpdatedAt time.Time    `json:"updatedAt" db:"updated_at"`
}

// UserProfile contains additional user information
type UserProfile struct {
	FirstName   string                 `json:"firstName" db:"first_name"`
	LastName    string                 `json:"lastName" db:"last_name"`
	Avatar      string                 `json:"avatar" db:"avatar"`
	Preferences map[string]interface{} `json:"preferences" db:"preferences"`
}

// UserStatus represents the status of a user
type UserStatus string

const (
	UserStatusActive    UserStatus = "ACTIVE"
	UserStatusInactive  UserStatus = "INACTIVE"
	UserStatusSuspended UserStatus = "SUSPENDED"
	UserStatusPending   UserStatus = "PENDING"
)

// UserFilter represents filtering options for user queries
type UserFilter struct {
	Status *UserStatus `json:"status,omitempty"`
	Email  *string     `json:"email,omitempty"`
	Name   *string     `json:"name,omitempty"`
}

// UserOrderBy represents ordering options for user queries
type UserOrderBy struct {
	Field     UserOrderField `json:"field"`
	Direction OrderDirection `json:"direction"`
}

// UserOrderField represents fields that can be used for ordering users
type UserOrderField string

const (
	UserOrderFieldCreatedAt UserOrderField = "CREATED_AT"
	UserOrderFieldUpdatedAt UserOrderField = "UPDATED_AT"
	UserOrderFieldEmail     UserOrderField = "EMAIL"
	UserOrderFieldName      UserOrderField = "NAME"
)

// OrderDirection represents the direction of ordering
type OrderDirection string

const (
	OrderDirectionAsc  OrderDirection = "ASC"
	OrderDirectionDesc OrderDirection = "DESC"
)

// CreateUserInput represents input for creating a user
type CreateUserInput struct {
	Email   string            `json:"email" validate:"required,email"`
	Name    string            `json:"name" validate:"required,min=1,max=255"`
	Profile *UserProfileInput `json:"profile,omitempty"`
}

// UpdateUserInput represents input for updating a user
type UpdateUserInput struct {
	ID      uuid.UUID         `json:"id" validate:"required"`
	Name    *string           `json:"name,omitempty" validate:"omitempty,min=1,max=255"`
	Profile *UserProfileInput `json:"profile,omitempty"`
	Status  *UserStatus       `json:"status,omitempty"`
}

// UserProfileInput represents input for user profile
type UserProfileInput struct {
	FirstName   *string                `json:"firstName,omitempty" validate:"omitempty,min=1,max=100"`
	LastName    *string                `json:"lastName,omitempty" validate:"omitempty,min=1,max=100"`
	Avatar      *string                `json:"avatar,omitempty" validate:"omitempty,url"`
	Preferences map[string]interface{} `json:"preferences,omitempty"`
}

// UserConnection represents a paginated connection of users
type UserConnection struct {
	Edges      []*UserEdge `json:"edges"`
	PageInfo   *PageInfo   `json:"pageInfo"`
	TotalCount int         `json:"totalCount"`
}

// UserEdge represents an edge in the user connection
type UserEdge struct {
	Node   *User  `json:"node"`
	Cursor string `json:"cursor"`
}

// PageInfo represents pagination information
type PageInfo struct {
	HasNextPage     bool    `json:"hasNextPage"`
	HasPreviousPage bool    `json:"hasPreviousPage"`
	StartCursor     *string `json:"startCursor"`
	EndCursor       *string `json:"endCursor"`
}

// HealthStatus represents the health status of the service
type HealthStatus struct {
	Status       string              `json:"status"`
	Timestamp    time.Time           `json:"timestamp"`
	Version      string              `json:"version"`
	Uptime       string              `json:"uptime"`
	Dependencies []*DependencyStatus `json:"dependencies"`
}

// DependencyStatus represents the status of a service dependency
type DependencyStatus struct {
	Name         string    `json:"name"`
	Status       string    `json:"status"`
	ResponseTime *string   `json:"responseTime"`
	LastChecked  time.Time `json:"lastChecked"`
}

// GraphQL Response Types

// CreateUserPayload represents the response for creating a user
type CreateUserPayload struct {
	User   *User    `json:"user"`
	Errors []*Error `json:"errors"`
}

// UpdateUserPayload represents the response for updating a user
type UpdateUserPayload struct {
	User   *User    `json:"user"`
	Errors []*Error `json:"errors"`
}

// DeleteUserPayload represents the response for deleting a user
type DeleteUserPayload struct {
	Success bool     `json:"success"`
	Errors  []*Error `json:"errors"`
}

// UpdateProfilePayload represents the response for updating a user profile
type UpdateProfilePayload struct {
	User   *User    `json:"user"`
	Errors []*Error `json:"errors"`
}

// Error represents a GraphQL error
type Error struct {
	Message string                 `json:"message"`
	Code    string                 `json:"code"`
	Field   string                 `json:"field"`
	Details map[string]interface{} `json:"details"`
}
