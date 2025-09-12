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

	// GetName returns the repository name for identification
	GetName() string

	// GetMetrics returns repository performance metrics
	GetMetrics(ctx context.Context) (*RepositoryMetrics, error)
}

// RepositoryMetrics contains performance metrics for repository operations
type RepositoryMetrics struct {
	TotalQueries    int64  `json:"total_queries"`
	SuccessfulOps   int64  `json:"successful_operations"`
	FailedOps       int64  `json:"failed_operations"`
	AvgResponseTime string `json:"avg_response_time"`
	ActiveConns     int32  `json:"active_connections"`
	IdleConns       int32  `json:"idle_connections"`
}

// TransactionalRepository extends Repository with transaction support
type TransactionalRepository interface {
	Repository

	// WithTransaction executes a function within a database transaction
	WithTransaction(ctx context.Context, fn func(tx pgx.Tx) error) error

	// BeginTx starts a new database transaction
	BeginTx(ctx context.Context) (pgx.Tx, error)
}

// SpecificationRepository extends Repository with specification pattern support
type SpecificationRepository interface {
	Repository

	// FindBySpecification finds entities matching the given specification
	FindBySpecification(ctx context.Context, spec Specification, limit, offset int) (interface{}, error)

	// CountBySpecification counts entities matching the given specification
	CountBySpecification(ctx context.Context, spec Specification) (int64, error)
}

// Specification represents a query specification that can be combined
type Specification interface {
	// ToSQL converts the specification to SQL WHERE clause
	ToSQL() (string, []interface{}, error)

	// And combines this specification with another using AND
	And(other Specification) Specification

	// Or combines this specification with another using OR
	Or(other Specification) Specification

	// Not negates this specification
	Not() Specification
}

// CacheableRepository extends Repository with caching capabilities
type CacheableRepository interface {
	Repository

	// GetCached retrieves data from cache if available, otherwise from database
	GetCached(ctx context.Context, key string, dest interface{}) error

	// SetCache stores data in cache with TTL
	SetCache(ctx context.Context, key string, value interface{}, ttl int) error

	// InvalidateCache removes specific cache entries
	InvalidateCache(ctx context.Context, pattern string) error

	// GetCacheStats returns cache performance statistics
	GetCacheStats(ctx context.Context) (*CacheStats, error)
}

// CacheStats contains cache performance metrics
type CacheStats struct {
	Hits        int64   `json:"hits"`
	Misses      int64   `json:"misses"`
	HitRatio    float64 `json:"hit_ratio"`
	Evictions   int64   `json:"evictions"`
	KeyCount    int64   `json:"key_count"`
	MemoryUsage int64   `json:"memory_usage_bytes"`
}

// BaseRepository provides common database operations
type BaseRepository struct {
	db      *pgxpool.Pool
	name    string
	metrics *RepositoryMetrics
}

// NewBaseRepository creates a new base repository
func NewBaseRepository(db *pgxpool.Pool) *BaseRepository {
	return &BaseRepository{
		db:      db,
		name:    "base",
		metrics: &RepositoryMetrics{},
	}
}

// NewBaseRepositoryWithName creates a new base repository with a specific name
func NewBaseRepositoryWithName(db *pgxpool.Pool, name string) *BaseRepository {
	return &BaseRepository{
		db:      db,
		name:    name,
		metrics: &RepositoryMetrics{},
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

// GetName returns the repository name
func (r *BaseRepository) GetName() string {
	return r.name
}

// GetMetrics returns repository performance metrics
func (r *BaseRepository) GetMetrics(ctx context.Context) (*RepositoryMetrics, error) {
	if r.db == nil {
		return nil, ErrNoDatabaseConnection
	}

	stats := r.db.Stat()
	return &RepositoryMetrics{
		TotalQueries:    r.metrics.TotalQueries,
		SuccessfulOps:   r.metrics.SuccessfulOps,
		FailedOps:       r.metrics.FailedOps,
		AvgResponseTime: r.metrics.AvgResponseTime,
		ActiveConns:     stats.AcquiredConns(),
		IdleConns:       stats.IdleConns(),
	}, nil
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

// BeginTx starts a new database transaction
func (r *BaseRepository) BeginTx(ctx context.Context) (pgx.Tx, error) {
	if r.db == nil {
		return nil, ErrNoDatabaseConnection
	}

	return r.db.Begin(ctx)
}

// WithTransaction executes a function within a database transaction
func (r *BaseRepository) WithTransaction(ctx context.Context, fn func(tx pgx.Tx) error) error {
	if r.db == nil {
		r.metrics.FailedOps++
		return ErrNoDatabaseConnection
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		r.metrics.FailedOps++
		return err
	}

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(ctx)
			r.metrics.FailedOps++
			panic(p)
		}
	}()

	if err := fn(tx); err != nil {
		if rbErr := tx.Rollback(ctx); rbErr != nil {
			r.metrics.FailedOps++
			return rbErr // Return rollback error if it occurs
		}
		r.metrics.FailedOps++
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		r.metrics.FailedOps++
		return err
	}

	r.metrics.SuccessfulOps++
	return nil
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
