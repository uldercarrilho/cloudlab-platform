package repositories

import (
	"context"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
)

// UnitOfWork interface defines operations for coordinating multiple repository operations
type UnitOfWork interface {
	// BeginTransaction starts a new unit of work
	BeginTransaction(ctx context.Context) error

	// Commit commits all changes in the unit of work
	Commit(ctx context.Context) error

	// Rollback rolls back all changes in the unit of work
	Rollback(ctx context.Context) error

	// RegisterRepository registers a repository to be managed by this unit of work
	RegisterRepository(name string, repo TransactionalRepository) error

	// GetRepository retrieves a registered repository by name
	GetRepository(name string) (TransactionalRepository, error)

	// Execute runs a function within the unit of work transaction
	Execute(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error

	// IsActive returns true if the unit of work has an active transaction
	IsActive() bool

	// GetTransaction returns the current transaction (nil if not active)
	GetTransaction() pgx.Tx
}

// unitOfWorkImpl implements UnitOfWork pattern for coordinating database operations
type unitOfWorkImpl struct {
	db           *pgxpool.Pool
	cache        cache.Cache
	repositories map[string]TransactionalRepository
	transaction  pgx.Tx
	isActive     bool
	logger       *logrus.Logger
	mutex        sync.RWMutex
}

// NewUnitOfWork creates a new unit of work instance
func NewUnitOfWork(dbManager *database.Manager, cacheManager cache.Cache, logger *logrus.Logger) (UnitOfWork, error) {
	if dbManager == nil {
		return nil, fmt.Errorf("database manager cannot be nil")
	}

	if dbManager.PostgreSQL == nil {
		return nil, fmt.Errorf("PostgreSQL connection is required for unit of work")
	}

	return &unitOfWorkImpl{
		db:           dbManager.PostgreSQL.Pool(),
		cache:        cacheManager,
		repositories: make(map[string]TransactionalRepository),
		logger:       logger,
	}, nil
}

// BeginTransaction starts a new unit of work transaction
func (uow *unitOfWorkImpl) BeginTransaction(ctx context.Context) error {
	uow.mutex.Lock()
	defer uow.mutex.Unlock()

	if uow.isActive {
		return fmt.Errorf("unit of work already has an active transaction")
	}

	tx, err := uow.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	uow.transaction = tx
	uow.isActive = true

	uow.logger.WithField("transaction_id", fmt.Sprintf("%p", tx)).Debug("Unit of work transaction started")
	return nil
}

// Commit commits all changes in the unit of work
func (uow *unitOfWorkImpl) Commit(ctx context.Context) error {
	uow.mutex.Lock()
	defer uow.mutex.Unlock()

	if !uow.isActive || uow.transaction == nil {
		return fmt.Errorf("no active transaction to commit")
	}

	defer func() {
		uow.transaction = nil
		uow.isActive = false
	}()

	if err := uow.transaction.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	// Invalidate cache after successful commit
	if uow.cache != nil {
		// Invalidate all cached data related to this unit of work
		// This is a simple approach; more sophisticated implementations
		// would track specific cache keys to invalidate
		if err := uow.cache.DeletePattern(ctx, "*"); err != nil {
			uow.logger.WithError(err).Warning("Failed to invalidate cache after commit")
		}
	}

	uow.logger.Debug("Unit of work transaction committed successfully")
	return nil
}

// Rollback rolls back all changes in the unit of work
func (uow *unitOfWorkImpl) Rollback(ctx context.Context) error {
	uow.mutex.Lock()
	defer uow.mutex.Unlock()

	if !uow.isActive || uow.transaction == nil {
		return fmt.Errorf("no active transaction to rollback")
	}

	defer func() {
		uow.transaction = nil
		uow.isActive = false
	}()

	if err := uow.transaction.Rollback(ctx); err != nil {
		return fmt.Errorf("rollback transaction: %w", err)
	}

	uow.logger.Debug("Unit of work transaction rolled back")
	return nil
}

// RegisterRepository registers a repository to be managed by this unit of work
func (uow *unitOfWorkImpl) RegisterRepository(name string, repo TransactionalRepository) error {
	uow.mutex.Lock()
	defer uow.mutex.Unlock()

	if name == "" {
		return fmt.Errorf("repository name cannot be empty")
	}

	if repo == nil {
		return fmt.Errorf("repository cannot be nil")
	}

	if _, exists := uow.repositories[name]; exists {
		return fmt.Errorf("repository with name '%s' is already registered", name)
	}

	uow.repositories[name] = repo
	uow.logger.WithField("repository", name).Debug("Repository registered with unit of work")
	return nil
}

// GetRepository retrieves a registered repository by name
func (uow *unitOfWorkImpl) GetRepository(name string) (TransactionalRepository, error) {
	uow.mutex.RLock()
	defer uow.mutex.RUnlock()

	repo, exists := uow.repositories[name]
	if !exists {
		return nil, fmt.Errorf("repository '%s' is not registered", name)
	}

	return repo, nil
}

// Execute runs a function within the unit of work transaction
func (uow *unitOfWorkImpl) Execute(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error {
	// Start transaction if not already active
	if !uow.IsActive() {
		if err := uow.BeginTransaction(ctx); err != nil {
			return fmt.Errorf("begin transaction: %w", err)
		}
	}

	// Execute the function
	if err := fn(ctx, uow.transaction); err != nil {
		// Rollback on error
		if rbErr := uow.Rollback(ctx); rbErr != nil {
			uow.logger.WithError(rbErr).Error("Failed to rollback transaction after error")
		}
		return err
	}

	// Commit if successful
	if err := uow.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}

// IsActive returns true if the unit of work has an active transaction
func (uow *unitOfWorkImpl) IsActive() bool {
	uow.mutex.RLock()
	defer uow.mutex.RUnlock()
	return uow.isActive
}

// GetTransaction returns the current transaction (nil if not active)
func (uow *unitOfWorkImpl) GetTransaction() pgx.Tx {
	uow.mutex.RLock()
	defer uow.mutex.RUnlock()
	return uow.transaction
}

// MultiRepositoryUnitOfWork provides a higher-level abstraction for working with multiple repositories
type MultiRepositoryUnitOfWork struct {
	uow           UnitOfWork
	userRepo      UserRepository
	searchRepo    SearchRepository
	analyticsRepo AnalyticsRepository
	logger        *logrus.Logger
}

// NewMultiRepositoryUnitOfWork creates a new multi-repository unit of work
func NewMultiRepositoryUnitOfWork(
	dbManager *database.Manager,
	cacheManager cache.Cache,
	userRepo UserRepository,
	logger *logrus.Logger,
) (*MultiRepositoryUnitOfWork, error) {
	uow, err := NewUnitOfWork(dbManager, cacheManager, logger)
	if err != nil {
		return nil, fmt.Errorf("create unit of work: %w", err)
	}

	// Register repositories
	if userRepo != nil {
		if err := uow.RegisterRepository("user", userRepo); err != nil {
			return nil, fmt.Errorf("register user repository: %w", err)
		}
	}

	return &MultiRepositoryUnitOfWork{
		uow:      uow,
		userRepo: userRepo,
		logger:   logger,
	}, nil
}

// ExecuteUserTransaction runs a transaction that involves user operations
func (muow *MultiRepositoryUnitOfWork) ExecuteUserTransaction(
	ctx context.Context,
	fn func(ctx context.Context, userRepo UserRepository, tx pgx.Tx) error,
) error {
	return muow.uow.Execute(ctx, func(ctx context.Context, tx pgx.Tx) error {
		return fn(ctx, muow.userRepo, tx)
	})
}

// ExecuteMultiRepositoryTransaction runs a transaction involving multiple repositories
func (muow *MultiRepositoryUnitOfWork) ExecuteMultiRepositoryTransaction(
	ctx context.Context,
	fn func(ctx context.Context, repos *MultiRepositoryUnitOfWork, tx pgx.Tx) error,
) error {
	return muow.uow.Execute(ctx, func(ctx context.Context, tx pgx.Tx) error {
		return fn(ctx, muow, tx)
	})
}

// GetUserRepository returns the user repository
func (muow *MultiRepositoryUnitOfWork) GetUserRepository() UserRepository {
	return muow.userRepo
}

// UnitOfWorkManager manages the lifecycle of unit of work instances
type UnitOfWorkManager struct {
	dbManager    *database.Manager
	cacheManager cache.Cache
	logger       *logrus.Logger
}

// NewUnitOfWorkManager creates a new unit of work manager
func NewUnitOfWorkManager(dbManager *database.Manager, cacheManager cache.Cache, logger *logrus.Logger) *UnitOfWorkManager {
	return &UnitOfWorkManager{
		dbManager:    dbManager,
		cacheManager: cacheManager,
		logger:       logger,
	}
}

// CreateUnitOfWork creates a new unit of work instance
func (manager *UnitOfWorkManager) CreateUnitOfWork() (UnitOfWork, error) {
	return NewUnitOfWork(manager.dbManager, manager.cacheManager, manager.logger)
}

// CreateMultiRepositoryUnitOfWork creates a new multi-repository unit of work
func (manager *UnitOfWorkManager) CreateMultiRepositoryUnitOfWork(
	userRepo UserRepository,
) (*MultiRepositoryUnitOfWork, error) {
	return NewMultiRepositoryUnitOfWork(manager.dbManager, manager.cacheManager, userRepo, manager.logger)
}
