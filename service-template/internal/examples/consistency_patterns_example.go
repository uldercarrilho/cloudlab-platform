package examples

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/cache"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/repositories"
)

// ConsistencyPatternsDemo demonstrates all data consistency patterns working together
type ConsistencyPatternsDemo struct {
	dbManager *database.Manager
	cache     cache.Cache
	logger    *logrus.Logger

	// Pattern implementations
	transactionCoordinator repositories.TransactionCoordinator
	eventStore             repositories.EventStore
	cqrsCoordinator        repositories.CQRSCoordinator
	uowManager             *repositories.UnitOfWorkManager

	// Repositories
	userRepo repositories.UserRepository
}

// NewConsistencyPatternsDemo creates a new demo instance
func NewConsistencyPatternsDemo(
	dbManager *database.Manager,
	cache cache.Cache,
	logger *logrus.Logger,
) *ConsistencyPatternsDemo {
	// Initialize pattern implementations
	transactionCoordinator := repositories.NewTransactionCoordinator(dbManager, cache, logger)
	eventStore := repositories.NewEventStore(dbManager, cache, logger)
	cqrsCoordinator := repositories.NewCQRSCoordinator(dbManager, cache, eventStore, logger)
	uowManager := repositories.NewUnitOfWorkManager(dbManager, cache, logger)

	// Initialize repositories
	userRepo := repositories.NewUserRepository(dbManager.PostgreSQL.Pool(), logger)

	// Register CQRS handlers
	userCommandHandler := repositories.NewUserCommandHandler(userRepo, logger)
	userQueryHandler := repositories.NewUserQueryHandler(userRepo, cache, logger)

	cqrsCoordinator.RegisterCommand("CreateUser", userCommandHandler)
	cqrsCoordinator.RegisterCommand("UpdateUser", userCommandHandler)
	cqrsCoordinator.RegisterQuery("GetUser", userQueryHandler)
	cqrsCoordinator.RegisterQuery("SearchUsers", userQueryHandler)

	return &ConsistencyPatternsDemo{
		dbManager:              dbManager,
		cache:                  cache,
		logger:                 logger,
		transactionCoordinator: transactionCoordinator,
		eventStore:             eventStore,
		cqrsCoordinator:        cqrsCoordinator,
		uowManager:             uowManager,
		userRepo:               userRepo,
	}
}

// RunDemo executes a comprehensive demo of all consistency patterns
func (demo *ConsistencyPatternsDemo) RunDemo(ctx context.Context) error {
	demo.logger.Info("Starting comprehensive data consistency patterns demo")

	// Demo 1: Strong Consistency with Critical Operations
	if err := demo.demonstrateStrongConsistency(ctx); err != nil {
		return fmt.Errorf("strong consistency demo failed: %w", err)
	}

	// Demo 2: Event Sourcing for Complete Audit Trail
	if err := demo.demonstrateEventSourcing(ctx); err != nil {
		return fmt.Errorf("event sourcing demo failed: %w", err)
	}

	// Demo 3: CQRS for Scalable Read/Write Separation
	if err := demo.demonstrateCQRS(ctx); err != nil {
		return fmt.Errorf("CQRS demo failed: %w", err)
	}

	// Demo 4: Eventual Consistency for Performance
	if err := demo.demonstrateEventualConsistency(ctx); err != nil {
		return fmt.Errorf("eventual consistency demo failed: %w", err)
	}

	// Demo 5: Pattern Combination for Complex Scenarios
	if err := demo.demonstratePatternCombination(ctx); err != nil {
		return fmt.Errorf("pattern combination demo failed: %w", err)
	}

	demo.logger.Info("All consistency pattern demos completed successfully")
	return nil
}

// demonstrateStrongConsistency shows distributed transaction coordination
func (demo *ConsistencyPatternsDemo) demonstrateStrongConsistency(ctx context.Context) error {
	demo.logger.Info("=== Strong Consistency Demo: Distributed Transaction ===")

	// Scenario: Transfer user data between systems (requires atomicity)
	// Start distributed transaction
	dtx, err := demo.transactionCoordinator.BeginDistributedTransaction(ctx, []string{"postgresql"})
	if err != nil {
		return fmt.Errorf("begin distributed transaction: %w", err)
	}

	demo.logger.WithField("transaction_id", dtx.ID).Info("Started distributed transaction")

	// Simulate critical operations that must all succeed or all fail
	operations := []string{
		"DeactivateSourceUser",
		"CreateTargetUser",
		"TransferUserData",
		"UpdateAuditLog",
	}

	for i, operation := range operations {
		demo.logger.WithField("operation", operation).Info("Executing critical operation")

		// Simulate operation that might fail
		if i == 2 && time.Now().UnixNano()%2 == 0 {
			// Simulate random failure for demonstration
			demo.logger.Warning("Operation failed - rolling back distributed transaction")

			if err := demo.transactionCoordinator.RollbackDistributedTransaction(ctx, dtx); err != nil {
				return fmt.Errorf("rollback distributed transaction: %w", err)
			}

			demo.logger.Info("Distributed transaction rolled back successfully")
			return nil
		}

		// Simulate work
		time.Sleep(100 * time.Millisecond)
	}

	// Commit all operations atomically
	if err := demo.transactionCoordinator.CommitDistributedTransaction(ctx, dtx); err != nil {
		return fmt.Errorf("commit distributed transaction: %w", err)
	}

	demo.logger.Info("Distributed transaction committed successfully - all operations completed atomically")
	return nil
}

// demonstrateEventSourcing shows event sourcing with complete audit trail
func (demo *ConsistencyPatternsDemo) demonstrateEventSourcing(ctx context.Context) error {
	demo.logger.Info("=== Event Sourcing Demo: Complete Audit Trail ===")

	aggregateID := uuid.New().String()

	// Create a series of events representing a user lifecycle
	events := []repositories.DomainEvent{
		{
			ID:            uuid.New().String(),
			Type:          "UserRegistered",
			AggregateID:   aggregateID,
			AggregateType: "User",
			Version:       1,
			Data: map[string]interface{}{
				"email":           "john.doe@example.com",
				"name":            "John Doe",
				"registration_ip": "192.168.1.1",
			},
			Metadata: map[string]interface{}{
				"source":         "registration-service",
				"user_agent":     "Mozilla/5.0 (Web Browser)",
				"correlation_id": uuid.New().String(),
			},
			Timestamp: time.Now(),
		},
		{
			ID:            uuid.New().String(),
			Type:          "UserEmailVerified",
			AggregateID:   aggregateID,
			AggregateType: "User",
			Version:       2,
			Data: map[string]interface{}{
				"verification_token": "token-123",
				"verified_at":        time.Now(),
			},
			Metadata: map[string]interface{}{
				"source": "email-service",
			},
			Timestamp: time.Now().Add(5 * time.Minute),
		},
		{
			ID:            uuid.New().String(),
			Type:          "UserProfileUpdated",
			AggregateID:   aggregateID,
			AggregateType: "User",
			Version:       3,
			Data: map[string]interface{}{
				"changes": map[string]interface{}{
					"name": map[string]interface{}{
						"old": "John Doe",
						"new": "John Smith",
					},
					"phone": map[string]interface{}{
						"old": "",
						"new": "+1-555-0123",
					},
				},
			},
			Metadata: map[string]interface{}{
				"source":     "user-service",
				"ip_address": "192.168.1.2",
			},
			Timestamp: time.Now().Add(1 * time.Hour),
		},
	}

	// Store events individually (since StoreEvents method doesn't exist on interface)
	for _, event := range events {
		if err := demo.eventStore.Store(ctx, event); err != nil {
			return fmt.Errorf("store event %s: %w", event.ID, err)
		}
	}

	demo.logger.WithField("aggregate_id", aggregateID).Info("Stored event sequence")

	// Demonstrate state reconstruction from events
	storedEvents, err := demo.eventStore.Get(ctx, aggregateID, 0)
	if err != nil {
		return fmt.Errorf("get events: %w", err)
	}

	// Reconstruct current state
	user := demo.reconstructUserFromEvents(storedEvents)
	demo.logger.WithFields(logrus.Fields{
		"aggregate_id":   aggregateID,
		"final_state":    fmt.Sprintf("%+v", user),
		"events_applied": len(storedEvents),
	}).Info("Reconstructed user state from events")

	// Note: Snapshots would require extended EventStore interface methods
	// For this demo, we just show the reconstructed state
	demo.logger.WithFields(logrus.Fields{
		"aggregate_id": aggregateID,
		"final_state":  fmt.Sprintf("%+v", user),
		"events_count": len(storedEvents),
	}).Info("Event sourcing demo completed - state reconstructed from events")

	return nil
}

// demonstrateCQRS shows command/query responsibility segregation
func (demo *ConsistencyPatternsDemo) demonstrateCQRS(ctx context.Context) error {
	demo.logger.Info("=== CQRS Demo: Command/Query Responsibility Segregation ===")

	userID := uuid.New().String()

	// Execute Commands (Write Operations)
	createCommand := &repositories.BaseCommand{
		ID:   uuid.New().String(),
		Type: "CreateUser",
		Data: map[string]interface{}{
			"id":    userID,
			"email": "jane.doe@example.com",
			"name":  "Jane Doe",
		},
	}

	demo.logger.WithField("command_type", createCommand.Type).Info("Executing create command")
	createResult, err := demo.cqrsCoordinator.ExecuteCommand(ctx, createCommand)
	if err != nil {
		return fmt.Errorf("execute create command: %w", err)
	}

	demo.logger.WithFields(logrus.Fields{
		"command_id":       createResult.CommandID,
		"success":          createResult.Success,
		"execution_time":   createResult.ExecutionTime,
		"events_generated": len(createResult.Events),
	}).Info("Create command executed successfully")

	// Execute another command
	updateCommand := &repositories.BaseCommand{
		ID:   uuid.New().String(),
		Type: "UpdateUser",
		Data: map[string]interface{}{
			"id":   userID,
			"name": "Jane Smith",
			"profile": map[string]interface{}{
				"theme":         "dark",
				"notifications": true,
			},
		},
	}

	demo.logger.WithField("command_type", updateCommand.Type).Info("Executing update command")
	updateResult, err := demo.cqrsCoordinator.ExecuteCommand(ctx, updateCommand)
	if err != nil {
		return fmt.Errorf("execute update command: %w", err)
	}

	demo.logger.WithField("execution_time", updateResult.ExecutionTime).Info("Update command executed successfully")

	// Execute Queries (Read Operations) - these use optimized read models
	getUserQuery := &repositories.BaseQuery{
		ID:   uuid.New().String(),
		Type: "GetUser",
		Criteria: map[string]interface{}{
			"id": userID,
		},
	}

	demo.logger.WithField("query_type", getUserQuery.Type).Info("Executing user query")
	queryResult, err := demo.cqrsCoordinator.ExecuteQuery(ctx, getUserQuery)
	if err != nil {
		return fmt.Errorf("execute get user query: %w", err)
	}

	demo.logger.WithFields(logrus.Fields{
		"query_id":       queryResult.QueryID,
		"success":        queryResult.Success,
		"execution_time": queryResult.ExecutionTime,
	}).Info("User query executed successfully")

	// Execute search query
	searchQuery := &repositories.BaseQuery{
		ID:   uuid.New().String(),
		Type: "SearchUsers",
		Criteria: map[string]interface{}{
			"email": "jane.doe@example.com",
		},
	}

	demo.logger.WithField("query_type", searchQuery.Type).Info("Executing search query")
	searchResult, err := demo.cqrsCoordinator.ExecuteQuery(ctx, searchQuery)
	if err != nil {
		return fmt.Errorf("execute search query: %w", err)
	}

	demo.logger.WithFields(logrus.Fields{
		"results_count":  searchResult.Count,
		"execution_time": searchResult.ExecutionTime,
	}).Info("Search query executed successfully")

	// Demonstrate read model synchronization
	demo.logger.Info("Triggering read model synchronization")
	if err := demo.cqrsCoordinator.SyncReadModels(ctx); err != nil {
		return fmt.Errorf("sync read models: %w", err)
	}

	// Show CQRS metrics
	metrics := demo.cqrsCoordinator.GetCommandMetrics()
	demo.logger.WithFields(logrus.Fields{
		"total_commands":       metrics.Commands.Total,
		"successful_commands":  metrics.Commands.Successful,
		"avg_command_duration": metrics.Commands.AvgDuration,
		"total_queries":        metrics.Queries.Total,
		"successful_queries":   metrics.Queries.Successful,
		"avg_query_duration":   metrics.Queries.AvgDuration,
	}).Info("CQRS performance metrics")

	return nil
}

// demonstrateEventualConsistency shows cache-based eventual consistency
func (demo *ConsistencyPatternsDemo) demonstrateEventualConsistency(ctx context.Context) error {
	demo.logger.Info("=== Eventual Consistency Demo: Cache-Based Performance ===")

	userID := uuid.New()
	user := &domain.User{
		ID:     userID,
		Email:  "bob@example.com",
		Name:   "Bob Wilson",
		Status: domain.UserStatusActive,
		Profile: &domain.UserProfile{
			FirstName: "Bob",
			LastName:  "Wilson",
			Preferences: map[string]interface{}{
				"language": "en",
				"timezone": "UTC",
			},
		},
	}

	// Write to database (immediately consistent)
	demo.logger.Info("Writing user to database (strongly consistent)")
	if err := demo.userRepo.Create(ctx, user); err != nil {
		return fmt.Errorf("create user: %w", err)
	}

	// Cache the user data for fast reads
	cacheKey := fmt.Sprintf("user:%s", userID.String())
	demo.logger.WithField("cache_key", cacheKey).Info("Caching user data")
	if err := demo.cache.Set(ctx, cacheKey, user, 3600); err != nil { // 1 hour TTL
		demo.logger.WithError(err).Warning("Failed to cache user")
	}

	// Demonstrate fast read from cache (potentially stale)
	demo.logger.Info("Reading user from cache (eventually consistent)")
	var cachedUser domain.User
	if err := demo.cache.Get(ctx, cacheKey, &cachedUser); err == nil {
		demo.logger.WithField("source", "cache").Info("Retrieved user from cache")
	} else {
		// Fallback to database on cache miss
		demo.logger.Info("Cache miss - falling back to database")
		dbUser, err := demo.userRepo.GetByID(ctx, userID)
		if err != nil {
			return fmt.Errorf("get user from database: %w", err)
		}

		// Update cache for future reads
		demo.cache.Set(ctx, cacheKey, dbUser, 3600)
		demo.logger.WithField("source", "database").Info("Retrieved user from database and updated cache")
	}

	// Update user in database
	user.Name = "Robert Wilson"
	demo.logger.Info("Updating user in database")
	if err := demo.userRepo.Update(ctx, user); err != nil {
		return fmt.Errorf("update user: %w", err)
	}

	// Read from cache shows stale data (eventually consistent)
	demo.logger.Info("Reading from cache after database update (shows eventual consistency)")
	var staleUser domain.User
	if err := demo.cache.Get(ctx, cacheKey, &staleUser); err == nil {
		demo.logger.WithFields(logrus.Fields{
			"cached_name": staleUser.Name,
			"actual_name": user.Name,
			"is_stale":    staleUser.Name != user.Name,
		}).Info("Cache contains stale data - demonstrating eventual consistency")
	}

	// Invalidate cache to ensure consistency
	demo.logger.Info("Invalidating cache to restore consistency")
	if err := demo.cache.Delete(ctx, cacheKey); err != nil {
		demo.logger.WithError(err).Warning("Failed to invalidate cache")
	}

	// Next read will fetch fresh data from database
	demo.logger.Info("Next read will fetch fresh data from database")
	freshUser, err := demo.userRepo.GetByID(ctx, userID)
	if err != nil {
		return fmt.Errorf("get fresh user: %w", err)
	}

	demo.logger.WithField("fresh_name", freshUser.Name).Info("Retrieved fresh data from database")

	return nil
}

// demonstratePatternCombination shows how patterns work together
func (demo *ConsistencyPatternsDemo) demonstratePatternCombination(ctx context.Context) error {
	demo.logger.Info("=== Pattern Combination Demo: E-commerce Order Processing ===")

	orderID := uuid.New().String()
	customerID := uuid.New()

	// Create multi-repository unit of work for coordinated operations
	muow, err := demo.uowManager.CreateMultiRepositoryUnitOfWork(demo.userRepo)
	if err != nil {
		return fmt.Errorf("create unit of work: %w", err)
	}

	demo.logger.WithField("order_id", orderID).Info("Processing order with combined patterns")

	// Use Unit of Work for ACID operations within single database
	err = muow.ExecuteMultiRepositoryTransaction(ctx, func(ctx context.Context, repos *repositories.MultiRepositoryUnitOfWork, tx pgx.Tx) error {
		// 1. Create customer if doesn't exist (Strong consistency)
		customer := &domain.User{
			ID:     customerID,
			Email:  "customer@example.com",
			Name:   "Customer Name",
			Status: domain.UserStatusActive,
		}

		if err := demo.userRepo.Create(ctx, customer); err != nil {
			return fmt.Errorf("create customer: %w", err)
		}

		demo.logger.WithField("customer_id", customerID.String()).Info("Created customer within transaction")
		return nil
	})

	if err != nil {
		return fmt.Errorf("customer creation transaction: %w", err)
	}

	// 2. Use Event Sourcing for order lifecycle events
	orderEvents := []repositories.DomainEvent{
		{
			ID:            uuid.New().String(),
			Type:          "OrderCreated",
			AggregateID:   orderID,
			AggregateType: "Order",
			Version:       1,
			Data: map[string]interface{}{
				"customer_id": customerID,
				"items": []map[string]interface{}{
					{"product_id": "prod-123", "quantity": 2, "price": 29.99},
					{"product_id": "prod-456", "quantity": 1, "price": 49.99},
				},
				"total": 109.97,
			},
			Metadata: map[string]interface{}{
				"source": "order-service",
				"ip":     "192.168.1.100",
			},
			Timestamp: time.Now(),
		},
		{
			ID:            uuid.New().String(),
			Type:          "PaymentProcessed",
			AggregateID:   orderID,
			AggregateType: "Order",
			Version:       2,
			Data: map[string]interface{}{
				"payment_method": "credit_card",
				"amount":         109.97,
				"transaction_id": "txn-" + uuid.New().String(),
			},
			Metadata: map[string]interface{}{
				"source": "payment-service",
			},
			Timestamp: time.Now().Add(30 * time.Second),
		},
		{
			ID:            uuid.New().String(),
			Type:          "InventoryReserved",
			AggregateID:   orderID,
			AggregateType: "Order",
			Version:       3,
			Data: map[string]interface{}{
				"reservations": []map[string]interface{}{
					{"product_id": "prod-123", "quantity": 2, "warehouse": "warehouse-1"},
					{"product_id": "prod-456", "quantity": 1, "warehouse": "warehouse-2"},
				},
			},
			Metadata: map[string]interface{}{
				"source": "inventory-service",
			},
			Timestamp: time.Now().Add(1 * time.Minute),
		},
	}

	// Store events individually (since StoreEvents method doesn't exist on interface)
	for _, event := range orderEvents {
		if err := demo.eventStore.Store(ctx, event); err != nil {
			return fmt.Errorf("store order event %s: %w", event.ID, err)
		}
	}

	demo.logger.WithFields(logrus.Fields{
		"order_id":    orderID,
		"event_count": len(orderEvents),
	}).Info("Stored order lifecycle events")

	// 3. Use CQRS for order status queries (read models updated asynchronously)
	orderQuery := &repositories.BaseQuery{
		ID:   uuid.New().String(),
		Type: "GetOrderStatus",
		Criteria: map[string]interface{}{
			"order_id": orderID,
		},
	}

	queryResult, err := demo.cqrsCoordinator.ExecuteQuery(ctx, orderQuery)
	if err != nil {
		return fmt.Errorf("query order status: %w", err)
	}

	demo.logger.WithFields(logrus.Fields{
		"order_id":             orderID,
		"query_time":           queryResult.ExecutionTime,
		"eventual_consistency": "Read model may not reflect latest events immediately",
	}).Info("Queried order status from read model")

	// 4. Use Distributed Transaction for critical order completion
	dtx, err := demo.transactionCoordinator.BeginDistributedTransaction(ctx, []string{"postgresql"})
	if err != nil {
		return fmt.Errorf("begin order completion transaction: %w", err)
	}

	demo.logger.WithField("transaction_id", dtx.ID).Info("Started distributed transaction for order completion")

	// Simulate order completion steps that must all succeed
	completionSteps := []string{
		"FinalizePayment",
		"ShipOrder",
		"UpdateCustomerAccount",
		"GenerateInvoice",
	}

	for _, step := range completionSteps {
		demo.logger.WithField("step", step).Info("Executing order completion step")
		time.Sleep(100 * time.Millisecond) // Simulate work
	}

	if err := demo.transactionCoordinator.CommitDistributedTransaction(ctx, dtx); err != nil {
		return fmt.Errorf("commit order completion: %w", err)
	}

	demo.logger.WithField("order_id", orderID).Info("Order processing completed using combined consistency patterns")

	// 5. Cache order summary for fast customer queries (eventual consistency)
	orderSummary := map[string]interface{}{
		"order_id":    orderID,
		"customer_id": customerID,
		"status":      "completed",
		"total":       109.97,
		"items":       2,
	}

	cacheKey := fmt.Sprintf("order_summary:%s", orderID)
	if err := demo.cache.Set(ctx, cacheKey, orderSummary, 3600); err != nil {
		demo.logger.WithError(err).Warning("Failed to cache order summary")
	} else {
		demo.logger.WithField("cache_key", cacheKey).Info("Cached order summary for fast customer queries")
	}

	demo.logger.Info("Demonstrated successful combination of all consistency patterns")
	return nil
}

// reconstructUserFromEvents rebuilds user state from event stream
func (demo *ConsistencyPatternsDemo) reconstructUserFromEvents(events []repositories.DomainEvent) *domain.User {
	user := &domain.User{}

	for _, event := range events {
		switch event.Type {
		case "UserRegistered":
			if data, ok := event.Data.(map[string]interface{}); ok {
				if email, ok := data["email"].(string); ok {
					user.Email = email
				}
				if name, ok := data["name"].(string); ok {
					user.Name = name
				}
			}

		case "UserEmailVerified":
			// Mark email as verified in user state
			if user.Profile == nil {
				user.Profile = &domain.UserProfile{
					Preferences: make(map[string]interface{}),
				}
			}
			user.Profile.Preferences["email_verified"] = true

		case "UserProfileUpdated":
			if data, ok := event.Data.(map[string]interface{}); ok {
				if changes, ok := data["changes"].(map[string]interface{}); ok {
					for field, change := range changes {
						if changeMap, ok := change.(map[string]interface{}); ok {
							if newValue, exists := changeMap["new"]; exists {
								switch field {
								case "name":
									if name, ok := newValue.(string); ok {
										user.Name = name
									}
								case "phone":
									if phone, ok := newValue.(string); ok {
										if user.Profile == nil {
											user.Profile = &domain.UserProfile{
												Preferences: make(map[string]interface{}),
											}
										}
										user.Profile.Preferences["phone"] = phone
									}
								}
							}
						}
					}
				}
			}
		}
	}

	return user
}

// GetStatistics returns demo statistics and health information
func (demo *ConsistencyPatternsDemo) GetStatistics(ctx context.Context) (*DemoStatistics, error) {
	stats := &DemoStatistics{}

	// Transaction coordinator stats (simplified - just active transactions count)
	activeTransactions := demo.transactionCoordinator.GetActiveTransactions()
	stats.ActiveTransactions = len(activeTransactions)

	// Event store stats (simplified - would need extended interface)
	stats.TotalEvents = 0      // Would require extended EventStore interface
	stats.UniqueAggregates = 0 // Would require extended EventStore interface

	// CQRS stats
	cqrsStats := demo.cqrsCoordinator.GetCommandMetrics()
	stats.TotalCommands = cqrsStats.Commands.Total
	stats.TotalQueries = cqrsStats.Queries.Total
	stats.AvgCommandDuration = cqrsStats.Commands.AvgDuration
	stats.AvgQueryDuration = cqrsStats.Queries.AvgDuration

	return stats, nil
}

// DemoStatistics contains statistics from the consistency patterns demo
type DemoStatistics struct {
	ActiveTransactions int           `json:"active_transactions"`
	TotalEvents        int64         `json:"total_events"`
	UniqueAggregates   int64         `json:"unique_aggregates"`
	TotalCommands      int64         `json:"total_commands"`
	TotalQueries       int64         `json:"total_queries"`
	AvgCommandDuration time.Duration `json:"avg_command_duration"`
	AvgQueryDuration   time.Duration `json:"avg_query_duration"`
}
