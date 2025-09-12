package repositories

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Querier interface represents a database connection that can execute queries
// This can be a connection pool, single connection, or transaction
type Querier interface {
	Query(ctx context.Context, sql string, args ...interface{}) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...interface{}) pgx.Row
	Exec(ctx context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error)
}

// Repository is the base interface that all repositories should implement
type Repository interface {
	// SetDB sets the database connection for the repository
	SetDB(db *pgxpool.Pool)

	// Health checks if the repository's database connection is healthy
	Health(ctx context.Context) error
}

// TransactionalRepository extends Repository with transaction support
type TransactionalRepository interface {
	Repository

	// WithTransaction executes a function within a database transaction
	WithTransaction(ctx context.Context, fn func(tx pgx.Tx) error) error
}

// BaseRepository provides common database operations
type BaseRepository struct {
	db *pgxpool.Pool
}

// NewBaseRepository creates a new base repository
func NewBaseRepository(db *pgxpool.Pool) *BaseRepository {
	return &BaseRepository{
		db: db,
	}
}

// SetDB sets the database connection
func (r *BaseRepository) SetDB(db *pgxpool.Pool) {
	r.db = db
}

// DB returns the database connection pool
func (r *BaseRepository) DB() *pgxpool.Pool {
	return r.db
}

// Health checks database connectivity
func (r *BaseRepository) Health(ctx context.Context) error {
	if r.db == nil {
		return ErrNoDatabaseConnection
	}

	var result int
	err := r.db.QueryRow(ctx, "SELECT 1").Scan(&result)
	if err != nil {
		return err
	}

	if result != 1 {
		return ErrUnexpectedResult
	}

	return nil
}

// WithTransaction executes a function within a database transaction
func (r *BaseRepository) WithTransaction(ctx context.Context, fn func(tx pgx.Tx) error) error {
	if r.db == nil {
		return ErrNoDatabaseConnection
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(ctx)
			panic(p)
		}
	}()

	if err := fn(tx); err != nil {
		if rbErr := tx.Rollback(ctx); rbErr != nil {
			return rbErr // Return rollback error if it occurs
		}
		return err
	}

	return tx.Commit(ctx)
}

// GetQuerier returns a Querier interface that can be either the pool or a transaction
func (r *BaseRepository) GetQuerier(ctx context.Context, tx pgx.Tx) Querier {
	if tx != nil {
		return tx
	}
	return r.db
}

// PaginationParams holds parameters for paginated queries
type PaginationParams struct {
	Offset int
	Limit  int
}

// ValidatePagination validates and normalizes pagination parameters
func ValidatePagination(params *PaginationParams) *PaginationParams {
	if params == nil {
		params = &PaginationParams{}
	}

	// Set defaults
	if params.Limit <= 0 || params.Limit > 100 {
		params.Limit = 20
	}

	if params.Offset < 0 {
		params.Offset = 0
	}

	return params
}

// SortParams holds parameters for sorting queries
type SortParams struct {
	Field     string
	Direction string // "asc" or "desc"
}

// ValidateSort validates and normalizes sort parameters
func ValidateSort(params *SortParams, allowedFields []string) *SortParams {
	if params == nil {
		return &SortParams{
			Field:     "id",
			Direction: "asc",
		}
	}

	// Validate field
	fieldAllowed := false
	for _, field := range allowedFields {
		if params.Field == field {
			fieldAllowed = true
			break
		}
	}

	if !fieldAllowed {
		params.Field = "id"
	}

	// Validate direction
	if params.Direction != "asc" && params.Direction != "desc" {
		params.Direction = "asc"
	}

	return params
}

// FilterParams holds parameters for filtering queries
type FilterParams map[string]interface{}

// BuildWhereClause builds a WHERE clause from filter parameters
func BuildWhereClause(filters FilterParams, allowedFields []string) (string, []interface{}, error) {
	if len(filters) == 0 {
		return "", nil, nil
	}

	var conditions []string
	var args []interface{}
	argIndex := 1

	for field, value := range filters {
		// Check if field is allowed
		fieldAllowed := false
		for _, allowedField := range allowedFields {
			if field == allowedField {
				fieldAllowed = true
				break
			}
		}

		if !fieldAllowed {
			continue
		}

		// Handle null values
		if value == nil {
			conditions = append(conditions, field+" IS NULL")
			continue
		}

		// Handle string values (support LIKE operations)
		if strValue, ok := value.(string); ok && len(strValue) > 0 {
			if strValue[0] == '%' || strValue[len(strValue)-1] == '%' {
				conditions = append(conditions, field+" LIKE $"+fmt.Sprintf("%d", argIndex))
			} else {
				conditions = append(conditions, field+" = $"+fmt.Sprintf("%d", argIndex))
			}
		} else {
			conditions = append(conditions, field+" = $"+fmt.Sprintf("%d", argIndex))
		}

		args = append(args, value)
		argIndex++
	}

	if len(conditions) == 0 {
		return "", nil, nil
	}

	whereClause := "WHERE " + strings.Join(conditions, " AND ")
	return whereClause, args, nil
}

// Common repository errors
var (
	ErrNoDatabaseConnection = errors.New("no database connection")
	ErrUnexpectedResult     = errors.New("unexpected query result")
	ErrNotFound             = sql.ErrNoRows
)
