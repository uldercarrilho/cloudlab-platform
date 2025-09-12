package repositories

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
)

// UserRepository interface defines operations for user data access
type UserRepository interface {
	Repository
	TransactionalRepository

	// CRUD operations
	Create(ctx context.Context, user *domain.User) error
	GetByID(ctx context.Context, id uuid.UUID) (*domain.User, error)
	GetByEmail(ctx context.Context, email string) (*domain.User, error)
	Update(ctx context.Context, user *domain.User) error
	Delete(ctx context.Context, id uuid.UUID) error

	// Query operations
	List(ctx context.Context, filter *domain.UserFilter, orderBy *domain.UserOrderBy, limit, offset int) ([]*domain.User, error)
	Count(ctx context.Context, filter *domain.UserFilter) (int64, error)

	// Batch operations
	CreateMany(ctx context.Context, users []*domain.User) error
	UpdateStatus(ctx context.Context, ids []uuid.UUID, status domain.UserStatus) error

	// Utility operations
	Exists(ctx context.Context, id uuid.UUID) (bool, error)
	ExistsByEmail(ctx context.Context, email string) (bool, error)
}

// userRepositoryImpl implements UserRepository
type userRepositoryImpl struct {
	*BaseRepository
	logger *logrus.Logger
}

// NewUserRepository creates a new user repository
func NewUserRepository(db *pgxpool.Pool, logger *logrus.Logger) UserRepository {
	return &userRepositoryImpl{
		BaseRepository: NewBaseRepository(db),
		logger:         logger,
	}
}

// Create creates a new user
func (r *userRepositoryImpl) Create(ctx context.Context, user *domain.User) error {
	if r.db == nil {
		return ErrNoDatabaseConnection
	}

	// Convert profile to JSON if present
	var profileJSON []byte
	var err error
	if user.Profile != nil {
		profileJSON, err = json.Marshal(user.Profile)
		if err != nil {
			return fmt.Errorf("marshal user profile: %w", err)
		}
	}

	query := `
		INSERT INTO users (id, email, name, status, profile, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`

	_, err = r.db.Exec(ctx, query,
		user.ID,
		user.Email,
		user.Name,
		user.Status,
		profileJSON,
		user.CreatedAt,
		user.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert user: %w", err)
	}

	r.logger.WithFields(logrus.Fields{
		"user_id": user.ID,
		"email":   user.Email,
	}).Info("User created successfully")

	return nil
}

// GetByID retrieves a user by ID
func (r *userRepositoryImpl) GetByID(ctx context.Context, id uuid.UUID) (*domain.User, error) {
	if r.db == nil {
		return nil, ErrNoDatabaseConnection
	}

	query := `
		SELECT id, email, name, status, profile, created_at, updated_at
		FROM users
		WHERE id = $1
	`

	user := &domain.User{}
	var profileJSON []byte

	err := r.db.QueryRow(ctx, query, id).Scan(
		&user.ID,
		&user.Email,
		&user.Name,
		&user.Status,
		&profileJSON,
		&user.CreatedAt,
		&user.UpdatedAt,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("query user by ID: %w", err)
	}

	// Unmarshal profile if present
	if len(profileJSON) > 0 {
		user.Profile = &domain.UserProfile{}
		if err := json.Unmarshal(profileJSON, user.Profile); err != nil {
			return nil, fmt.Errorf("unmarshal user profile: %w", err)
		}
	}

	return user, nil
}

// GetByEmail retrieves a user by email
func (r *userRepositoryImpl) GetByEmail(ctx context.Context, email string) (*domain.User, error) {
	if r.db == nil {
		return nil, ErrNoDatabaseConnection
	}

	query := `
		SELECT id, email, name, status, profile, created_at, updated_at
		FROM users
		WHERE email = $1
	`

	user := &domain.User{}
	var profileJSON []byte

	err := r.db.QueryRow(ctx, query, email).Scan(
		&user.ID,
		&user.Email,
		&user.Name,
		&user.Status,
		&profileJSON,
		&user.CreatedAt,
		&user.UpdatedAt,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("query user by email: %w", err)
	}

	// Unmarshal profile if present
	if len(profileJSON) > 0 {
		user.Profile = &domain.UserProfile{}
		if err := json.Unmarshal(profileJSON, user.Profile); err != nil {
			return nil, fmt.Errorf("unmarshal user profile: %w", err)
		}
	}

	return user, nil
}

// Update updates a user
func (r *userRepositoryImpl) Update(ctx context.Context, user *domain.User) error {
	if r.db == nil {
		return ErrNoDatabaseConnection
	}

	// Convert profile to JSON if present
	var profileJSON []byte
	var err error
	if user.Profile != nil {
		profileJSON, err = json.Marshal(user.Profile)
		if err != nil {
			return fmt.Errorf("marshal user profile: %w", err)
		}
	}

	query := `
		UPDATE users 
		SET email = $2, name = $3, status = $4, profile = $5, updated_at = $6
		WHERE id = $1
	`

	result, err := r.db.Exec(ctx, query,
		user.ID,
		user.Email,
		user.Name,
		user.Status,
		profileJSON,
		user.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("update user: %w", err)
	}

	if result.RowsAffected() == 0 {
		return ErrNotFound
	}

	r.logger.WithFields(logrus.Fields{
		"user_id": user.ID,
		"email":   user.Email,
	}).Info("User updated successfully")

	return nil
}

// Delete deletes a user
func (r *userRepositoryImpl) Delete(ctx context.Context, id uuid.UUID) error {
	if r.db == nil {
		return ErrNoDatabaseConnection
	}

	query := `DELETE FROM users WHERE id = $1`

	result, err := r.db.Exec(ctx, query, id)
	if err != nil {
		return fmt.Errorf("delete user: %w", err)
	}

	if result.RowsAffected() == 0 {
		return ErrNotFound
	}

	r.logger.WithField("user_id", id).Info("User deleted successfully")
	return nil
}

// List retrieves users with filtering, ordering, and pagination
func (r *userRepositoryImpl) List(ctx context.Context, filter *domain.UserFilter, orderBy *domain.UserOrderBy, limit, offset int) ([]*domain.User, error) {
	if r.db == nil {
		return nil, ErrNoDatabaseConnection
	}

	query := `SELECT id, email, name, status, profile, created_at, updated_at FROM users`
	var args []interface{}
	var conditions []string
	argIndex := 1

	// Apply filters
	if filter != nil {
		if filter.Status != nil {
			conditions = append(conditions, fmt.Sprintf("status = $%d", argIndex))
			args = append(args, *filter.Status)
			argIndex++
		}
		if filter.Email != nil {
			conditions = append(conditions, fmt.Sprintf("email ILIKE $%d", argIndex))
			args = append(args, "%"+*filter.Email+"%")
			argIndex++
		}
		if filter.Name != nil {
			conditions = append(conditions, fmt.Sprintf("name ILIKE $%d", argIndex))
			args = append(args, "%"+*filter.Name+"%")
			argIndex++
		}
	}

	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}

	// Apply ordering
	if orderBy != nil {
		orderField := "created_at" // default
		switch orderBy.Field {
		case domain.UserOrderFieldCreatedAt:
			orderField = "created_at"
		case domain.UserOrderFieldUpdatedAt:
			orderField = "updated_at"
		case domain.UserOrderFieldEmail:
			orderField = "email"
		case domain.UserOrderFieldName:
			orderField = "name"
		}

		orderDirection := "ASC"
		if orderBy.Direction == domain.OrderDirectionDesc {
			orderDirection = "DESC"
		}

		query += fmt.Sprintf(" ORDER BY %s %s", orderField, orderDirection)
	} else {
		query += " ORDER BY created_at ASC"
	}

	// Apply pagination
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT $%d", argIndex)
		args = append(args, limit)
		argIndex++
	}
	if offset > 0 {
		query += fmt.Sprintf(" OFFSET $%d", argIndex)
		args = append(args, offset)
	}

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query users: %w", err)
	}
	defer rows.Close()

	var users []*domain.User
	for rows.Next() {
		user := &domain.User{}
		var profileJSON []byte

		err := rows.Scan(
			&user.ID,
			&user.Email,
			&user.Name,
			&user.Status,
			&profileJSON,
			&user.CreatedAt,
			&user.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("scan user: %w", err)
		}

		// Unmarshal profile if present
		if len(profileJSON) > 0 {
			user.Profile = &domain.UserProfile{}
			if err := json.Unmarshal(profileJSON, user.Profile); err != nil {
				return nil, fmt.Errorf("unmarshal user profile: %w", err)
			}
		}

		users = append(users, user)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate users: %w", err)
	}

	return users, nil
}

// Count counts users matching the filter
func (r *userRepositoryImpl) Count(ctx context.Context, filter *domain.UserFilter) (int64, error) {
	if r.db == nil {
		return 0, ErrNoDatabaseConnection
	}

	query := `SELECT COUNT(*) FROM users`
	var args []interface{}
	var conditions []string
	argIndex := 1

	// Apply filters (same as List)
	if filter != nil {
		if filter.Status != nil {
			conditions = append(conditions, fmt.Sprintf("status = $%d", argIndex))
			args = append(args, *filter.Status)
			argIndex++
		}
		if filter.Email != nil {
			conditions = append(conditions, fmt.Sprintf("email ILIKE $%d", argIndex))
			args = append(args, "%"+*filter.Email+"%")
			argIndex++
		}
		if filter.Name != nil {
			conditions = append(conditions, fmt.Sprintf("name ILIKE $%d", argIndex))
			args = append(args, "%"+*filter.Name+"%")
			argIndex++
		}
	}

	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}

	var count int64
	err := r.db.QueryRow(ctx, query, args...).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count users: %w", err)
	}

	return count, nil
}

// CreateMany creates multiple users in a transaction
func (r *userRepositoryImpl) CreateMany(ctx context.Context, users []*domain.User) error {
	if r.db == nil {
		return ErrNoDatabaseConnection
	}

	return r.WithTransaction(ctx, func(tx pgx.Tx) error {
		query := `
			INSERT INTO users (id, email, name, status, profile, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
		`

		for _, user := range users {
			var profileJSON []byte
			var err error
			if user.Profile != nil {
				profileJSON, err = json.Marshal(user.Profile)
				if err != nil {
					return fmt.Errorf("marshal user profile: %w", err)
				}
			}

			_, err = tx.Exec(ctx, query,
				user.ID,
				user.Email,
				user.Name,
				user.Status,
				profileJSON,
				user.CreatedAt,
				user.UpdatedAt,
			)
			if err != nil {
				return fmt.Errorf("insert user: %w", err)
			}
		}

		return nil
	})
}

// UpdateStatus updates the status of multiple users
func (r *userRepositoryImpl) UpdateStatus(ctx context.Context, ids []uuid.UUID, status domain.UserStatus) error {
	if r.db == nil {
		return ErrNoDatabaseConnection
	}

	if len(ids) == 0 {
		return nil
	}

	// Build query with multiple IDs
	placeholders := make([]string, len(ids))
	args := make([]interface{}, len(ids)+1)

	for i, id := range ids {
		placeholders[i] = fmt.Sprintf("$%d", i+2) // Start at $2 since $1 is status
		args[i+1] = id
	}
	args[0] = status

	query := fmt.Sprintf(`
		UPDATE users 
		SET status = $1, updated_at = NOW()
		WHERE id IN (%s)
	`, strings.Join(placeholders, ","))

	result, err := r.db.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("update user status: %w", err)
	}

	r.logger.WithFields(logrus.Fields{
		"user_count": result.RowsAffected(),
		"status":     status,
	}).Info("Updated user status")

	return nil
}

// Exists checks if a user exists by ID
func (r *userRepositoryImpl) Exists(ctx context.Context, id uuid.UUID) (bool, error) {
	if r.db == nil {
		return false, ErrNoDatabaseConnection
	}

	query := `SELECT EXISTS(SELECT 1 FROM users WHERE id = $1)`

	var exists bool
	err := r.db.QueryRow(ctx, query, id).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check user existence: %w", err)
	}

	return exists, nil
}

// ExistsByEmail checks if a user exists by email
func (r *userRepositoryImpl) ExistsByEmail(ctx context.Context, email string) (bool, error) {
	if r.db == nil {
		return false, ErrNoDatabaseConnection
	}

	query := `SELECT EXISTS(SELECT 1 FROM users WHERE email = $1)`

	var exists bool
	err := r.db.QueryRow(ctx, query, email).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check user existence by email: %w", err)
	}

	return exists, nil
}
