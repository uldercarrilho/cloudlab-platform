package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
	healthv1 "github.com/uldercarrilho/cloudlab/platform/service-template/internal/genproto/health/v1"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/graphqlserver"
	grpcimpl "github.com/uldercarrilho/cloudlab/platform/service-template/internal/grpc"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/grpcserver"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/handlers"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/middleware"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/observability"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/repositories"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/routes"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/services"
)

func main() {
	log.SetFormatter(&log.TextFormatter{FullTimestamp: true})

	cfgMgr, err := config.NewManager()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}
	cfg := cfgMgr.Current()

	// set log level from configuration
	switch cfg.Log.Level {
	case "debug":
		log.SetLevel(log.DebugLevel)
	case "warn":
		log.SetLevel(log.WarnLevel)
	case "error":
		log.SetLevel(log.ErrorLevel)
	default:
		log.SetLevel(log.InfoLevel)
	}

	// hot-reload: react to runtime log level changes when config file updates
	cfgMgr.OnChange(func(newCfg *config.Config) {
		switch newCfg.Log.Level {
		case "debug":
			log.SetLevel(log.DebugLevel)
		case "warn":
			log.SetLevel(log.WarnLevel)
		case "error":
			log.SetLevel(log.ErrorLevel)
		default:
			log.SetLevel(log.InfoLevel)
		}
	})

	// Initialize database manager
	dbManager, err := database.NewManager(&cfg.Database, log.StandardLogger())
	if err != nil {
		log.Fatalf("failed to initialize database: %v", err)
	}
	defer func() {
		if err := dbManager.Close(); err != nil {
			log.Errorf("failed to close database: %v", err)
		}
	}()

	// Initialize repositories if database is enabled
	var userRepository repositories.UserRepository
	if dbManager.IsPostgreSQLEnabled() {
		userRepository = repositories.NewUserRepository(dbManager.PostgreSQL.Pool(), log.StandardLogger())
		log.Info("PostgreSQL user repository initialized")
	}

	// Initialize observability manager
	obsManager, err := observability.NewManager(cfg.Observability, log.StandardLogger())
	if err != nil {
		log.Fatalf("failed to initialize observability: %v", err)
	}

	// Start observability components
	if err := obsManager.Start(); err != nil {
		log.Fatalf("failed to start observability: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := obsManager.Stop(ctx); err != nil {
			log.Errorf("failed to stop observability: %v", err)
		}
	}()

	// Initialize health dependencies
	startTime := time.Now()
	handlers.SetHealthDependencies(&handlers.HealthDependencies{
		DatabaseManager: dbManager,
		StartTime:       startTime,
	})

	if cfg.Server.Debug {
		gin.SetMode(gin.DebugMode)
	} else {
		gin.SetMode(gin.ReleaseMode)
	}

	r := gin.New()

	// Apply global middleware (observability middleware first)
	r.Use(
		middleware.RequestID(),
		middleware.Logger(),
		middleware.RecoveryWithLogger(),
		middleware.ContentTypeMiddleware(),
	)

	// Register observability middleware and endpoints
	obsManager.RegisterWithGin(r)

	// Apply API-specific middleware if enabled
	if cfg.API.Serialization.Enabled {
		r.Use(middleware.JSONResponseMiddleware())
	}
	if cfg.API.Validation.Enabled {
		r.Use(middleware.ValidationMiddleware())
	}

	// Setup REST API routes
	routes.SetupRESTRoutes(r)

	// Setup GraphQL server if enabled
	var graphqlServer *graphqlserver.Server
	if cfg.GraphQL.Enabled {
		// Create services - use database-backed service if available, otherwise use mock
		var userService *services.MockUserService
		if userRepository != nil {
			// TODO: Replace with database-backed user service when implemented
			// userService = services.NewUserService(userRepository, log.StandardLogger())
			userService = services.NewMockUserService(log.StandardLogger())
			log.Info("Using mock user service (database-backed service not yet implemented)")
		} else {
			userService = services.NewMockUserService(log.StandardLogger())
			log.Info("Using mock user service (database disabled)")
		}

		// Create GraphQL server
		var err error
		graphqlServer, err = graphqlserver.NewServer(cfg, log.StandardLogger(), userService)
		if err != nil {
			log.Fatalf("failed to create GraphQL server: %v", err)
		}

		// Setup GraphQL routes
		graphqlServer.SetupRoutes(r)
		log.Infof("GraphQL server enabled on path %s", cfg.GraphQL.Path)
		if cfg.GraphQL.Playground.Enabled {
			log.Infof("GraphQL playground enabled on path %s", cfg.GraphQL.Playground.Path)
		}
	}

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Server.Port),
		Handler:           r,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	log.Infof("server started on port %d", cfg.Server.Port)

	// Start gRPC server if enabled
	var stopGRPC func(context.Context) error
	if cfg.GRPC.Enabled {
		// Create and register gRPC services
		healthService := grpcimpl.NewHealthService()

		shutdown, err := grpcserver.Start(cfg.GRPC, func(s *grpc.Server) {
			// Register the HealthService
			healthv1.RegisterHealthServiceServer(s, healthService)
		})
		if err != nil {
			log.Fatalf("failed to start gRPC server: %v", err)
		}
		stopGRPC = shutdown
		log.Infof("gRPC server started on port %d", cfg.GRPC.Port)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("shutting down server...")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Errorf("server shutdown error: %v", err)
	}
	if stopGRPC != nil {
		if err := stopGRPC(ctx); err != nil {
			log.Errorf("gRPC server shutdown error: %v", err)
		}
	}
	if graphqlServer != nil {
		if err := graphqlServer.Shutdown(ctx); err != nil {
			log.Errorf("GraphQL server shutdown error: %v", err)
		}
	}
	log.Info("server exited cleanly")
}
