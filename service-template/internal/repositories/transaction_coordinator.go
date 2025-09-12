package repositories

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
)

// TransactionCoordinator manages distributed transactions across multiple databases
type TransactionCoordinator interface {
	// BeginDistributedTransaction starts a distributed transaction
	BeginDistributedTransaction(ctx context.Context, participants []string) (*DistributedTransaction, error)

	// CommitDistributedTransaction commits a distributed transaction using 2PC
	CommitDistributedTransaction(ctx context.Context, dtx *DistributedTransaction) error

	// RollbackDistributedTransaction rolls back a distributed transaction
	RollbackDistributedTransaction(ctx context.Context, dtx *DistributedTransaction) error

	// GetActiveTransactions returns all active distributed transactions
	GetActiveTransactions() []*DistributedTransaction

	// CleanupExpiredTransactions cleans up transactions that have exceeded timeout
	CleanupExpiredTransactions(ctx context.Context) error
}

// DistributedTransaction represents a distributed transaction across multiple databases
type DistributedTransaction struct {
	ID           string                        `json:"id"`
	Status       DistributedTransactionStatus  `json:"status"`
	Participants map[string]TransactionContext `json:"participants"`
	StartedAt    time.Time                     `json:"started_at"`
	Timeout      time.Duration                 `json:"timeout"`
	Metadata     map[string]interface{}        `json:"metadata"`
	mutex        sync.RWMutex
}

// DistributedTransactionStatus represents the status of a distributed transaction
type DistributedTransactionStatus string

const (
	TransactionStatusStarted    DistributedTransactionStatus = "started"
	TransactionStatusPrepared   DistributedTransactionStatus = "prepared"
	TransactionStatusCommitted  DistributedTransactionStatus = "committed"
	TransactionStatusAborted    DistributedTransactionStatus = "aborted"
	TransactionStatusRolledBack DistributedTransactionStatus = "rolled_back"
)

// TransactionContext holds transaction information for a specific database participant
type TransactionContext struct {
	DatabaseType string      `json:"database_type"`
	Transaction  interface{} `json:"-"` // Actual transaction object (pgx.Tx, etc.)
	Status       string      `json:"status"`
	PreparedAt   *time.Time  `json:"prepared_at,omitempty"`
	Error        string      `json:"error,omitempty"`
}

// transactionCoordinatorImpl implements TransactionCoordinator
type transactionCoordinatorImpl struct {
	dbManager          *database.Manager
	cache              cache.Cache
	activeTransactions sync.Map // map[string]*DistributedTransaction
	logger             *logrus.Logger
	defaultTimeout     time.Duration
	cleanupInterval    time.Duration
	stopCleanup        chan bool
	cleanupRunning     sync.Once
}

// NewTransactionCoordinator creates a new transaction coordinator
func NewTransactionCoordinator(
	dbManager *database.Manager,
	cache cache.Cache,
	logger *logrus.Logger,
) TransactionCoordinator {
	coordinator := &transactionCoordinatorImpl{
		dbManager:       dbManager,
		cache:           cache,
		logger:          logger,
		defaultTimeout:  30 * time.Second,
		cleanupInterval: 5 * time.Minute,
		stopCleanup:     make(chan bool, 1),
	}

	// Start cleanup goroutine
	coordinator.startCleanupRoutine()

	return coordinator
}

// BeginDistributedTransaction starts a distributed transaction
func (tc *transactionCoordinatorImpl) BeginDistributedTransaction(
	ctx context.Context,
	participants []string,
) (*DistributedTransaction, error) {
	txID := uuid.New().String()

	dtx := &DistributedTransaction{
		ID:           txID,
		Status:       TransactionStatusStarted,
		Participants: make(map[string]TransactionContext),
		StartedAt:    time.Now(),
		Timeout:      tc.defaultTimeout,
		Metadata:     make(map[string]interface{}),
	}

	// Start transactions for each participant
	for _, participant := range participants {
		txCtx, err := tc.beginParticipantTransaction(ctx, participant)
		if err != nil {
			// Rollback any transactions that were started
			tc.rollbackPartialTransaction(ctx, dtx)
			return nil, fmt.Errorf("begin transaction for participant %s: %w", participant, err)
		}
		dtx.Participants[participant] = txCtx
	}

	// Store the transaction
	tc.activeTransactions.Store(txID, dtx)

	tc.logger.WithFields(logrus.Fields{
		"transaction_id": txID,
		"participants":   participants,
	}).Info("Distributed transaction started")

	return dtx, nil
}

// beginParticipantTransaction starts a transaction for a specific database participant
func (tc *transactionCoordinatorImpl) beginParticipantTransaction(
	ctx context.Context,
	participant string,
) (TransactionContext, error) {
	switch participant {
	case "postgresql":
		if tc.dbManager.PostgreSQL == nil {
			return TransactionContext{}, fmt.Errorf("PostgreSQL not available")
		}

		tx, err := tc.dbManager.PostgreSQL.Pool().Begin(ctx)
		if err != nil {
			return TransactionContext{}, fmt.Errorf("begin PostgreSQL transaction: %w", err)
		}

		return TransactionContext{
			DatabaseType: "postgresql",
			Transaction:  tx,
			Status:       "active",
		}, nil

	default:
		return TransactionContext{}, fmt.Errorf("unsupported participant: %s", participant)
	}
}

// CommitDistributedTransaction commits a distributed transaction using 2PC
func (tc *transactionCoordinatorImpl) CommitDistributedTransaction(
	ctx context.Context,
	dtx *DistributedTransaction,
) error {
	dtx.mutex.Lock()
	defer dtx.mutex.Unlock()

	if dtx.Status != TransactionStatusStarted {
		return fmt.Errorf("transaction %s is not in started state (current: %s)", dtx.ID, dtx.Status)
	}

	// Phase 1: Prepare all participants
	if err := tc.prepareAllParticipants(ctx, dtx); err != nil {
		// If prepare fails, rollback
		dtx.Status = TransactionStatusAborted
		tc.rollbackAllParticipants(ctx, dtx)
		return fmt.Errorf("prepare phase failed: %w", err)
	}

	dtx.Status = TransactionStatusPrepared

	// Phase 2: Commit all participants
	if err := tc.commitAllParticipants(ctx, dtx); err != nil {
		// This is a critical error - some participants may be committed
		tc.logger.WithError(err).WithField("transaction_id", dtx.ID).
			Error("Critical error during commit phase - data inconsistency possible")
		dtx.Status = TransactionStatusAborted
		return fmt.Errorf("commit phase failed: %w", err)
	}

	dtx.Status = TransactionStatusCommitted
	tc.activeTransactions.Delete(dtx.ID)

	tc.logger.WithField("transaction_id", dtx.ID).Info("Distributed transaction committed successfully")

	// Invalidate cache after successful commit
	if tc.cache != nil {
		if err := tc.cache.DeletePattern(ctx, fmt.Sprintf("*%s*", dtx.ID)); err != nil {
			tc.logger.WithError(err).Warning("Failed to invalidate cache after distributed commit")
		}
	}

	return nil
}

// prepareAllParticipants executes the prepare phase for all participants
func (tc *transactionCoordinatorImpl) prepareAllParticipants(
	ctx context.Context,
	dtx *DistributedTransaction,
) error {
	for participant, txCtx := range dtx.Participants {
		if err := tc.prepareParticipant(ctx, participant, txCtx); err != nil {
			return fmt.Errorf("prepare participant %s: %w", participant, err)
		}

		// Update participant context
		now := time.Now()
		txCtx.PreparedAt = &now
		txCtx.Status = "prepared"
		dtx.Participants[participant] = txCtx
	}
	return nil
}

// prepareParticipant executes the prepare phase for a specific participant
func (tc *transactionCoordinatorImpl) prepareParticipant(
	ctx context.Context,
	participant string,
	txCtx TransactionContext,
) error {
	switch participant {
	case "postgresql":
		// For PostgreSQL, we use PREPARE TRANSACTION
		tx, ok := txCtx.Transaction.(pgx.Tx)
		if !ok {
			return fmt.Errorf("invalid transaction type for PostgreSQL")
		}

		// Execute PREPARE TRANSACTION
		prepareID := fmt.Sprintf("dtx_%s_%s", txCtx.DatabaseType, participant)
		_, err := tx.Exec(ctx, "PREPARE TRANSACTION $1", prepareID)
		if err != nil {
			return fmt.Errorf("prepare transaction: %w", err)
		}

		return nil

	default:
		return fmt.Errorf("prepare not supported for participant: %s", participant)
	}
}

// commitAllParticipants executes the commit phase for all participants
func (tc *transactionCoordinatorImpl) commitAllParticipants(
	ctx context.Context,
	dtx *DistributedTransaction,
) error {
	var firstError error

	for participant, txCtx := range dtx.Participants {
		if err := tc.commitParticipant(ctx, participant, txCtx); err != nil {
			if firstError == nil {
				firstError = err
			}
			tc.logger.WithError(err).WithFields(logrus.Fields{
				"transaction_id": dtx.ID,
				"participant":    participant,
			}).Error("Failed to commit participant")
		}
	}

	return firstError
}

// commitParticipant executes the commit phase for a specific participant
func (tc *transactionCoordinatorImpl) commitParticipant(
	ctx context.Context,
	participant string,
	txCtx TransactionContext,
) error {
	switch participant {
	case "postgresql":
		// For prepared transactions, we use COMMIT PREPARED
		prepareID := fmt.Sprintf("dtx_%s_%s", txCtx.DatabaseType, participant)

		// Get a new connection for the commit
		conn, err := tc.dbManager.PostgreSQL.Pool().Acquire(ctx)
		if err != nil {
			return fmt.Errorf("acquire connection for commit: %w", err)
		}
		defer conn.Release()

		_, err = conn.Exec(ctx, "COMMIT PREPARED $1", prepareID)
		if err != nil {
			return fmt.Errorf("commit prepared transaction: %w", err)
		}

		return nil

	default:
		return fmt.Errorf("commit not supported for participant: %s", participant)
	}
}

// RollbackDistributedTransaction rolls back a distributed transaction
func (tc *transactionCoordinatorImpl) RollbackDistributedTransaction(
	ctx context.Context,
	dtx *DistributedTransaction,
) error {
	dtx.mutex.Lock()
	defer dtx.mutex.Unlock()

	if dtx.Status == TransactionStatusCommitted {
		return fmt.Errorf("cannot rollback committed transaction %s", dtx.ID)
	}

	tc.rollbackAllParticipants(ctx, dtx)
	dtx.Status = TransactionStatusRolledBack
	tc.activeTransactions.Delete(dtx.ID)

	tc.logger.WithField("transaction_id", dtx.ID).Info("Distributed transaction rolled back")
	return nil
}

// rollbackAllParticipants rolls back all participants
func (tc *transactionCoordinatorImpl) rollbackAllParticipants(
	ctx context.Context,
	dtx *DistributedTransaction,
) {
	for participant, txCtx := range dtx.Participants {
		if err := tc.rollbackParticipant(ctx, participant, txCtx); err != nil {
			tc.logger.WithError(err).WithFields(logrus.Fields{
				"transaction_id": dtx.ID,
				"participant":    participant,
			}).Error("Failed to rollback participant")
		}
	}
}

// rollbackParticipant rolls back a specific participant
func (tc *transactionCoordinatorImpl) rollbackParticipant(
	ctx context.Context,
	participant string,
	txCtx TransactionContext,
) error {
	switch participant {
	case "postgresql":
		if txCtx.PreparedAt != nil {
			// This is a prepared transaction
			prepareID := fmt.Sprintf("dtx_%s_%s", txCtx.DatabaseType, participant)

			conn, err := tc.dbManager.PostgreSQL.Pool().Acquire(ctx)
			if err != nil {
				return fmt.Errorf("acquire connection for rollback: %w", err)
			}
			defer conn.Release()

			_, err = conn.Exec(ctx, "ROLLBACK PREPARED $1", prepareID)
			return err
		} else {
			// This is a regular transaction
			if tx, ok := txCtx.Transaction.(pgx.Tx); ok {
				return tx.Rollback(ctx)
			}
		}

	default:
		return fmt.Errorf("rollback not supported for participant: %s", participant)
	}

	return nil
}

// rollbackPartialTransaction rolls back a partially started distributed transaction
func (tc *transactionCoordinatorImpl) rollbackPartialTransaction(
	ctx context.Context,
	dtx *DistributedTransaction,
) {
	for participant, txCtx := range dtx.Participants {
		if txCtx.Transaction != nil {
			if err := tc.rollbackParticipant(ctx, participant, txCtx); err != nil {
				tc.logger.WithError(err).WithField("participant", participant).
					Error("Failed to rollback partial transaction")
			}
		}
	}
}

// GetActiveTransactions returns all active distributed transactions
func (tc *transactionCoordinatorImpl) GetActiveTransactions() []*DistributedTransaction {
	var transactions []*DistributedTransaction

	tc.activeTransactions.Range(func(key, value interface{}) bool {
		if dtx, ok := value.(*DistributedTransaction); ok {
			transactions = append(transactions, dtx)
		}
		return true
	})

	return transactions
}

// CleanupExpiredTransactions cleans up transactions that have exceeded timeout
func (tc *transactionCoordinatorImpl) CleanupExpiredTransactions(ctx context.Context) error {
	now := time.Now()
	var expiredTxns []*DistributedTransaction

	tc.activeTransactions.Range(func(key, value interface{}) bool {
		if dtx, ok := value.(*DistributedTransaction); ok {
			if now.Sub(dtx.StartedAt) > dtx.Timeout {
				expiredTxns = append(expiredTxns, dtx)
			}
		}
		return true
	})

	for _, dtx := range expiredTxns {
		tc.logger.WithField("transaction_id", dtx.ID).Warning("Cleaning up expired transaction")
		if err := tc.RollbackDistributedTransaction(ctx, dtx); err != nil {
			tc.logger.WithError(err).WithField("transaction_id", dtx.ID).
				Error("Failed to cleanup expired transaction")
		}
	}

	return nil
}

// startCleanupRoutine starts the background cleanup routine
func (tc *transactionCoordinatorImpl) startCleanupRoutine() {
	tc.cleanupRunning.Do(func() {
		go func() {
			ticker := time.NewTicker(tc.cleanupInterval)
			defer ticker.Stop()

			for {
				select {
				case <-ticker.C:
					ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
					if err := tc.CleanupExpiredTransactions(ctx); err != nil {
						tc.logger.WithError(err).Error("Failed to cleanup expired transactions")
					}
					cancel()

				case <-tc.stopCleanup:
					return
				}
			}
		}()
	})
}

// Stop stops the transaction coordinator and cleanup routines
func (tc *transactionCoordinatorImpl) Stop() {
	select {
	case tc.stopCleanup <- true:
	default:
	}
}

// TransactionTimeout sets the default timeout for new transactions
func (tc *transactionCoordinatorImpl) SetDefaultTimeout(timeout time.Duration) {
	tc.defaultTimeout = timeout
}

// GetStatistics returns statistics about the transaction coordinator
func (tc *transactionCoordinatorImpl) GetStatistics() *TransactionCoordinatorStats {
	activeCount := 0
	tc.activeTransactions.Range(func(key, value interface{}) bool {
		activeCount++
		return true
	})

	return &TransactionCoordinatorStats{
		ActiveTransactions: activeCount,
		DefaultTimeout:     tc.defaultTimeout,
		CleanupInterval:    tc.cleanupInterval,
	}
}

// TransactionCoordinatorStats contains statistics about the transaction coordinator
type TransactionCoordinatorStats struct {
	ActiveTransactions int           `json:"active_transactions"`
	DefaultTimeout     time.Duration `json:"default_timeout"`
	CleanupInterval    time.Duration `json:"cleanup_interval"`
}
