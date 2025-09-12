package database

import (
	"context"
	"fmt"

	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// Manager coordinates database connections and migrations
type Manager struct {
	PostgreSQL    *PostgreSQLManager
	Redis         *RedisManager
	ClickHouse    *ClickHouseManager
	Elasticsearch *ElasticsearchManager
	Migrations    *MigrationManager
	config        *config.DatabaseConfig
	logger        *logrus.Logger
}

// NewManager creates a new database manager
func NewManager(cfg *config.DatabaseConfig, logger *logrus.Logger) (*Manager, error) {
	manager := &Manager{
		config: cfg,
		logger: logger,
	}

	// Initialize PostgreSQL connection if enabled
	if cfg.PostgreSQL.Enabled {
		postgres, err := NewPostgreSQLManager(&cfg.PostgreSQL, logger)
		if err != nil {
			return nil, fmt.Errorf("initialize PostgreSQL: %w", err)
		}
		manager.PostgreSQL = postgres

		// Initialize migrations if PostgreSQL is enabled and migrations are configured
		if cfg.PostgreSQL.Migrations.Enabled {
			// Build PostgreSQL URL for migrations (standard sql.DB format)
			postgresURL, err := buildStandardPostgreSQLURL(&cfg.PostgreSQL)
			if err != nil {
				return nil, fmt.Errorf("build migration connection URL: %w", err)
			}

			migrations, err := NewMigrationManager(&cfg.PostgreSQL.Migrations, postgresURL, logger)
			if err != nil {
				postgres.Close() // Clean up on error
				return nil, fmt.Errorf("initialize migrations: %w", err)
			}
			manager.Migrations = migrations

			// Auto-apply migrations if configured
			if cfg.PostgreSQL.Migrations.AutoApply {
				logger.Info("Auto-applying database migrations")
				if err := migrations.Up(); err != nil {
					postgres.Close()
					_ = migrations.Close()
					return nil, fmt.Errorf("auto-apply migrations: %w", err)
				}
			}
		}
	}

	// Initialize Redis connection if enabled
	if cfg.Redis.Enabled {
		redis, err := NewRedisManager(&cfg.Redis, logger)
		if err != nil {
			// Clean up existing connections on error
			if manager.PostgreSQL != nil {
				manager.PostgreSQL.Close()
			}
			if manager.Migrations != nil {
				_ = manager.Migrations.Close()
			}
			return nil, fmt.Errorf("initialize Redis: %w", err)
		}
		manager.Redis = redis
	}

	// Initialize ClickHouse connection if enabled
	if cfg.ClickHouse.Enabled {
		clickhouse, err := NewClickHouseManager(&cfg.ClickHouse, logger)
		if err != nil {
			// Clean up existing connections on error
			if manager.PostgreSQL != nil {
				manager.PostgreSQL.Close()
			}
			if manager.Migrations != nil {
				_ = manager.Migrations.Close()
			}
			if manager.Redis != nil {
				_ = manager.Redis.Close()
			}
			return nil, fmt.Errorf("initialize ClickHouse: %w", err)
		}
		manager.ClickHouse = clickhouse
	}

	// Initialize Elasticsearch connection if enabled
	if cfg.Elasticsearch.Enabled {
		elasticsearch, err := NewElasticsearchManager(&cfg.Elasticsearch, logger)
		if err != nil {
			// Clean up existing connections on error
			if manager.PostgreSQL != nil {
				manager.PostgreSQL.Close()
			}
			if manager.Migrations != nil {
				_ = manager.Migrations.Close()
			}
			if manager.Redis != nil {
				_ = manager.Redis.Close()
			}
			if manager.ClickHouse != nil {
				_ = manager.ClickHouse.Close()
			}
			return nil, fmt.Errorf("initialize Elasticsearch: %w", err)
		}
		manager.Elasticsearch = elasticsearch
	}

	return manager, nil
}

// buildStandardPostgreSQLURL builds a standard PostgreSQL URL for database/sql
func buildStandardPostgreSQLURL(cfg *config.PostgreSQLConfig) (string, error) {
	// Build connection string in format expected by database/sql
	return fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s",
		cfg.Username,
		cfg.Password,
		cfg.Host,
		cfg.Port,
		cfg.Database,
		cfg.SSLMode,
	), nil
}

// Health checks the health of all enabled database connections
func (m *Manager) Health(ctx context.Context) error {
	if m.PostgreSQL != nil && m.PostgreSQL.IsEnabled() {
		if err := m.PostgreSQL.Ping(ctx); err != nil {
			return fmt.Errorf("PostgreSQL health check failed: %w", err)
		}
	}

	if m.Redis != nil && m.Redis.IsEnabled() {
		if err := m.Redis.HealthCheck(ctx); err != nil {
			return fmt.Errorf("Redis health check failed: %w", err)
		}
	}

	if m.ClickHouse != nil && m.ClickHouse.IsEnabled() {
		if err := m.ClickHouse.HealthCheck(ctx); err != nil {
			return fmt.Errorf("ClickHouse health check failed: %w", err)
		}
	}

	if m.Elasticsearch != nil && m.Elasticsearch.IsEnabled() {
		if err := m.Elasticsearch.HealthCheck(ctx); err != nil {
			return fmt.Errorf("Elasticsearch health check failed: %w", err)
		}
	}

	return nil
}

// Close closes all database connections
func (m *Manager) Close() error {
	var errs []error

	if m.Migrations != nil {
		if err := m.Migrations.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close migrations: %w", err))
		}
	}

	if m.PostgreSQL != nil {
		m.PostgreSQL.Close()
	}

	if m.Redis != nil {
		if err := m.Redis.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close Redis: %w", err))
		}
	}

	if m.ClickHouse != nil {
		if err := m.ClickHouse.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close ClickHouse: %w", err))
		}
	}

	if m.Elasticsearch != nil {
		if err := m.Elasticsearch.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close Elasticsearch: %w", err))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors closing database connections: %v", errs)
	}

	m.logger.Info("All database connections closed")
	return nil
}

// IsPostgreSQLEnabled returns whether PostgreSQL is enabled
func (m *Manager) IsPostgreSQLEnabled() bool {
	return m.config.PostgreSQL.Enabled
}

// IsMigrationsEnabled returns whether database migrations are enabled
func (m *Manager) IsMigrationsEnabled() bool {
	return m.config.PostgreSQL.Migrations.Enabled
}

// GetPostgreSQLStats returns PostgreSQL connection pool statistics
func (m *Manager) GetPostgreSQLStats() map[string]interface{} {
	if m.PostgreSQL == nil || !m.PostgreSQL.IsEnabled() {
		return map[string]interface{}{"enabled": false}
	}

	stats := m.PostgreSQL.Stats()
	if stats == nil {
		return map[string]interface{}{"enabled": true, "stats": "unavailable"}
	}

	return map[string]interface{}{
		"enabled":                true,
		"acquire_count":          stats.AcquireCount(),
		"acquire_duration":       stats.AcquireDuration(),
		"acquired_conns":         stats.AcquiredConns(),
		"canceled_acquire_count": stats.CanceledAcquireCount(),
		"constructing_conns":     stats.ConstructingConns(),
		"empty_acquire_count":    stats.EmptyAcquireCount(),
		"idle_conns":             stats.IdleConns(),
		"max_conns":              stats.MaxConns(),
		"total_conns":            stats.TotalConns(),
	}
}

// GetMigrationStatus returns the current migration status
func (m *Manager) GetMigrationStatus() (map[string]interface{}, error) {
	if m.Migrations == nil || !m.Migrations.IsEnabled() {
		return map[string]interface{}{"enabled": false}, nil
	}

	version, dirty, err := m.Migrations.Version()
	if err != nil {
		return nil, fmt.Errorf("get migration version: %w", err)
	}

	return map[string]interface{}{
		"enabled": true,
		"version": version,
		"dirty":   dirty,
	}, nil
}

// IsRedisEnabled returns whether Redis is enabled
func (m *Manager) IsRedisEnabled() bool {
	return m.config.Redis.Enabled
}

// GetRedisStats returns Redis connection pool statistics
func (m *Manager) GetRedisStats() map[string]interface{} {
	if m.Redis == nil || !m.Redis.IsEnabled() {
		return map[string]interface{}{"enabled": false}
	}

	return m.Redis.Stats()
}

// IsClickHouseEnabled returns whether ClickHouse is enabled
func (m *Manager) IsClickHouseEnabled() bool {
	return m.config.ClickHouse.Enabled
}

// GetClickHouseStats returns ClickHouse connection statistics
func (m *Manager) GetClickHouseStats() map[string]interface{} {
	if m.ClickHouse == nil || !m.ClickHouse.IsEnabled() {
		return map[string]interface{}{"enabled": false}
	}

	return m.ClickHouse.Stats()
}

// IsElasticsearchEnabled returns whether Elasticsearch is enabled
func (m *Manager) IsElasticsearchEnabled() bool {
	return m.config.Elasticsearch.Enabled
}

// GetElasticsearchStats returns Elasticsearch connection statistics
func (m *Manager) GetElasticsearchStats() map[string]interface{} {
	if m.Elasticsearch == nil || !m.Elasticsearch.IsEnabled() {
		return map[string]interface{}{"enabled": false}
	}

	return m.Elasticsearch.Stats()
}
