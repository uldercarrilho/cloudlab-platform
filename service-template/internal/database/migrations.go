package database

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file" // Required for file source
	_ "github.com/jackc/pgx/v5/stdlib"                   // Required for postgres driver
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// MigrationManager handles database schema migrations
type MigrationManager struct {
	migrate     *migrate.Migrate
	config      *config.DatabaseMigrationsConfig
	logger      *logrus.Logger
	postgresURL string
}

// NewMigrationManager creates a new migration manager
func NewMigrationManager(cfg *config.DatabaseMigrationsConfig, postgresURL string, logger *logrus.Logger) (*MigrationManager, error) {
	if !cfg.Enabled {
		return &MigrationManager{
			config: cfg,
			logger: logger,
		}, nil
	}

	// Validate migration path exists
	if _, err := os.Stat(cfg.Path); os.IsNotExist(err) {
		logger.WithField("path", cfg.Path).Warn("Migration path does not exist, creating directory")
		if err := os.MkdirAll(cfg.Path, 0755); err != nil {
			return nil, fmt.Errorf("create migration directory: %w", err)
		}
	}

	// Convert relative path to absolute path
	absPath, err := filepath.Abs(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("resolve migration path: %w", err)
	}

	sourceURL := fmt.Sprintf("file://%s", absPath)

	// Create database connection for migrations
	db, err := sql.Open("postgres", postgresURL)
	if err != nil {
		return nil, fmt.Errorf("open database for migrations: %w", err)
	}

	// Create postgres driver instance
	driver, err := postgres.WithInstance(db, &postgres.Config{
		MigrationsTable: cfg.Table,
	})
	if err != nil {
		return nil, fmt.Errorf("create postgres driver: %w", err)
	}

	// Create migrate instance
	m, err := migrate.NewWithDatabaseInstance(sourceURL, "postgres", driver)
	if err != nil {
		return nil, fmt.Errorf("create migrate instance: %w", err)
	}

	manager := &MigrationManager{
		migrate:     m,
		config:      cfg,
		logger:      logger,
		postgresURL: postgresURL,
	}

	logger.WithFields(logrus.Fields{
		"path":  cfg.Path,
		"table": cfg.Table,
	}).Info("Migration manager initialized")

	return manager, nil
}

// Up applies all pending migrations
func (m *MigrationManager) Up() error {
	if m.migrate == nil {
		return fmt.Errorf("migration manager not initialized")
	}

	m.logger.Info("Applying pending migrations")

	err := m.migrate.Up()
	if err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("apply migrations: %w", err)
	}

	if err == migrate.ErrNoChange {
		m.logger.Info("No pending migrations to apply")
		return nil
	}

	m.logger.Info("Successfully applied pending migrations")
	return nil
}

// Down rolls back migrations by n steps
func (m *MigrationManager) Down(steps int) error {
	if m.migrate == nil {
		return fmt.Errorf("migration manager not initialized")
	}

	m.logger.WithField("steps", steps).Info("Rolling back migrations")

	err := m.migrate.Steps(-steps)
	if err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("rollback migrations: %w", err)
	}

	if err == migrate.ErrNoChange {
		m.logger.Info("No migrations to roll back")
		return nil
	}

	m.logger.WithField("steps", steps).Info("Successfully rolled back migrations")
	return nil
}

// Goto migrates to a specific version
func (m *MigrationManager) Goto(version uint) error {
	if m.migrate == nil {
		return fmt.Errorf("migration manager not initialized")
	}

	m.logger.WithField("version", version).Info("Migrating to specific version")

	err := m.migrate.Migrate(version)
	if err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("migrate to version %d: %w", version, err)
	}

	if err == migrate.ErrNoChange {
		m.logger.WithField("version", version).Info("Already at target version")
		return nil
	}

	m.logger.WithField("version", version).Info("Successfully migrated to version")
	return nil
}

// Version returns the current migration version
func (m *MigrationManager) Version() (uint, bool, error) {
	if m.migrate == nil {
		return 0, false, fmt.Errorf("migration manager not initialized")
	}

	version, dirty, err := m.migrate.Version()
	if err != nil && err != migrate.ErrNilVersion {
		return 0, false, fmt.Errorf("get migration version: %w", err)
	}

	if err == migrate.ErrNilVersion {
		return 0, false, nil
	}

	return version, dirty, nil
}

// Drop removes all tables and recreates the schema
func (m *MigrationManager) Drop() error {
	if m.migrate == nil {
		return fmt.Errorf("migration manager not initialized")
	}

	m.logger.Warn("Dropping all database tables")

	err := m.migrate.Drop()
	if err != nil {
		return fmt.Errorf("drop database: %w", err)
	}

	m.logger.Info("Successfully dropped all database tables")
	return nil
}

// Force sets the migration version without running migrations
func (m *MigrationManager) Force(version int) error {
	if m.migrate == nil {
		return fmt.Errorf("migration manager not initialized")
	}

	m.logger.WithField("version", version).Warn("Forcing migration version (use with caution)")

	err := m.migrate.Force(version)
	if err != nil {
		return fmt.Errorf("force migration version: %w", err)
	}

	m.logger.WithField("version", version).Info("Successfully forced migration version")
	return nil
}

// Close closes the migration manager
func (m *MigrationManager) Close() error {
	if m.migrate == nil {
		return nil
	}

	sourceErr, databaseErr := m.migrate.Close()
	if sourceErr != nil {
		m.logger.WithError(sourceErr).Error("Error closing migration source")
		return sourceErr
	}
	if databaseErr != nil {
		m.logger.WithError(databaseErr).Error("Error closing migration database")
		return databaseErr
	}

	m.logger.Info("Migration manager closed")
	return nil
}

// IsEnabled returns whether migrations are enabled
func (m *MigrationManager) IsEnabled() bool {
	return m.config.Enabled
}

// ShouldAutoApply returns whether migrations should be auto-applied
func (m *MigrationManager) ShouldAutoApply() bool {
	return m.config.AutoApply
}

// CreateMigration creates a new migration file pair (up and down)
func (m *MigrationManager) CreateMigration(name string) error {
	if m.config == nil {
		return fmt.Errorf("migration manager not configured")
	}

	// Ensure migration directory exists
	if err := os.MkdirAll(m.config.Path, 0755); err != nil {
		return fmt.Errorf("create migration directory: %w", err)
	}

	// Generate timestamp-based version
	version := GenerateMigrationVersion()

	// Create up migration file
	upFile := filepath.Join(m.config.Path, fmt.Sprintf("%s_%s.up.sql", version, name))
	if err := m.createMigrationFile(upFile, fmt.Sprintf("-- Migration: %s (up)", name)); err != nil {
		return fmt.Errorf("create up migration: %w", err)
	}

	// Create down migration file
	downFile := filepath.Join(m.config.Path, fmt.Sprintf("%s_%s.down.sql", version, name))
	if err := m.createMigrationFile(downFile, fmt.Sprintf("-- Migration: %s (down)", name)); err != nil {
		return fmt.Errorf("create down migration: %w", err)
	}

	m.logger.WithFields(logrus.Fields{
		"version": version,
		"name":    name,
		"up":      upFile,
		"down":    downFile,
	}).Info("Created migration files")

	return nil
}

// createMigrationFile creates a migration file with initial content
func (m *MigrationManager) createMigrationFile(filename, content string) error {
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	_, err = file.WriteString(content + "\n")
	return err
}

// GenerateMigrationVersion generates a timestamp-based migration version
func GenerateMigrationVersion() string {
	return fmt.Sprintf("%d", MigrationTimestamp())
}

// MigrationTimestamp generates a migration timestamp in the format used by golang-migrate
func MigrationTimestamp() int64 {
	// Use a format similar to Ruby on Rails/ActiveRecord migrations
	// Format: YYYYMMDDHHmmss (14 digits)
	now := time.Now().UTC()
	timestamp := now.Format("20060102150405")

	// Convert to int64 for migration version
	var result int64
	for _, digit := range timestamp {
		result = result*10 + int64(digit-'0')
	}

	return result
}
