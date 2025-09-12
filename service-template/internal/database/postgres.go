package database

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// PostgreSQLManager manages PostgreSQL database connection pool
type PostgreSQLManager struct {
	pool   *pgxpool.Pool
	config *config.PostgreSQLConfig
	logger *logrus.Logger
}

// NewPostgreSQLManager creates a new PostgreSQL connection manager
func NewPostgreSQLManager(cfg *config.PostgreSQLConfig, logger *logrus.Logger) (*PostgreSQLManager, error) {
	if !cfg.Enabled {
		return &PostgreSQLManager{
			config: cfg,
			logger: logger,
		}, nil
	}

	// Build connection string
	dsn, err := buildPostgreSQLDSN(cfg)
	if err != nil {
		return nil, fmt.Errorf("build connection string: %w", err)
	}

	// Parse connection configuration
	poolConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse pool config: %w", err)
	}

	// Configure connection pool settings
	if err := configureConnectionPool(poolConfig, cfg); err != nil {
		return nil, fmt.Errorf("configure connection pool: %w", err)
	}

	// Create connection pool
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("create connection pool: %w", err)
	}

	manager := &PostgreSQLManager{
		pool:   pool,
		config: cfg,
		logger: logger,
	}

	// Test connection if health check is enabled
	if cfg.HealthCheck {
		if err := manager.Ping(ctx); err != nil {
			pool.Close()
			return nil, fmt.Errorf("health check failed: %w", err)
		}
	}

	logger.WithFields(logrus.Fields{
		"host":      cfg.Host,
		"port":      cfg.Port,
		"database":  cfg.Database,
		"max_conns": cfg.MaxConns,
		"min_conns": cfg.MinConns,
	}).Info("PostgreSQL connection pool initialized")

	return manager, nil
}

// buildPostgreSQLDSN constructs a PostgreSQL connection string
func buildPostgreSQLDSN(cfg *config.PostgreSQLConfig) (string, error) {
	// Build connection URL
	u := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.Username, cfg.Password),
		Host:   cfg.Host + ":" + strconv.Itoa(cfg.Port),
		Path:   "/" + cfg.Database,
	}

	// Add query parameters
	query := url.Values{}
	if cfg.SSLMode != "" {
		query.Add("sslmode", cfg.SSLMode)
	}

	// Add connection pool parameters to URL if specified
	if cfg.MaxConns > 0 {
		query.Add("pool_max_conns", strconv.Itoa(cfg.MaxConns))
	}
	if cfg.MinConns > 0 {
		query.Add("pool_min_conns", strconv.Itoa(cfg.MinConns))
	}
	if cfg.MaxConnLife != "" {
		query.Add("pool_max_conn_lifetime", cfg.MaxConnLife)
	}
	if cfg.MaxConnIdle != "" {
		query.Add("pool_max_conn_idle_time", cfg.MaxConnIdle)
	}

	u.RawQuery = query.Encode()
	return u.String(), nil
}

// configureConnectionPool sets up connection pool parameters
func configureConnectionPool(poolConfig *pgxpool.Config, cfg *config.PostgreSQLConfig) error {
	// Set connection limits
	if cfg.MaxConns > 0 {
		poolConfig.MaxConns = int32(cfg.MaxConns)
	}
	if cfg.MinConns >= 0 {
		poolConfig.MinConns = int32(cfg.MinConns)
	}

	// Set connection lifetime
	if cfg.MaxConnLife != "" {
		duration, err := time.ParseDuration(cfg.MaxConnLife)
		if err != nil {
			return fmt.Errorf("parse max_conn_life: %w", err)
		}
		poolConfig.MaxConnLifetime = duration
	}

	// Set connection idle time
	if cfg.MaxConnIdle != "" {
		duration, err := time.ParseDuration(cfg.MaxConnIdle)
		if err != nil {
			return fmt.Errorf("parse max_conn_idle: %w", err)
		}
		poolConfig.MaxConnIdleTime = duration
	}

	return nil
}

// Pool returns the underlying connection pool
func (m *PostgreSQLManager) Pool() *pgxpool.Pool {
	return m.pool
}

// Ping checks database connectivity
func (m *PostgreSQLManager) Ping(ctx context.Context) error {
	if m.pool == nil {
		return fmt.Errorf("connection pool not initialized")
	}

	// Add timeout for health check query
	if m.config.QueryTimeout != "" {
		timeout, err := time.ParseDuration(m.config.QueryTimeout)
		if err != nil {
			timeout = 30 * time.Second
		}

		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	conn, err := m.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Release()

	var result int
	err = conn.QueryRow(ctx, "SELECT 1").Scan(&result)
	if err != nil {
		return fmt.Errorf("health check query: %w", err)
	}

	if result != 1 {
		return fmt.Errorf("unexpected health check result: %d", result)
	}

	return nil
}

// Close closes the database connection pool
func (m *PostgreSQLManager) Close() {
	if m.pool != nil {
		m.pool.Close()
		m.logger.Info("PostgreSQL connection pool closed")
	}
}

// Stats returns connection pool statistics
func (m *PostgreSQLManager) Stats() *pgxpool.Stat {
	if m.pool == nil {
		return nil
	}
	return m.pool.Stat()
}

// IsEnabled returns whether PostgreSQL is enabled
func (m *PostgreSQLManager) IsEnabled() bool {
	return m.config.Enabled
}

// WithContext returns a context with the configured query timeout
func (m *PostgreSQLManager) WithContext(parent context.Context) (context.Context, context.CancelFunc) {
	if m.config.QueryTimeout != "" {
		if timeout, err := time.ParseDuration(m.config.QueryTimeout); err == nil {
			return context.WithTimeout(parent, timeout)
		}
	}
	return context.WithTimeout(parent, 30*time.Second)
}

// Transaction executes a function within a database transaction
func (m *PostgreSQLManager) Transaction(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error {
	if m.pool == nil {
		return fmt.Errorf("connection pool not initialized")
	}

	// Begin transaction
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	// Ensure transaction is handled properly
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(ctx)
			panic(p)
		}
	}()

	// Execute function
	if err := fn(ctx, tx); err != nil {
		if rbErr := tx.Rollback(ctx); rbErr != nil {
			m.logger.WithError(rbErr).Error("Failed to rollback transaction")
		}
		return err
	}

	// Commit transaction
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}
