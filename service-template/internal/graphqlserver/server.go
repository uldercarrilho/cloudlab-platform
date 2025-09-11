package graphqlserver

import (
	"context"
	"fmt"
	"net/http"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/lru"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/99designs/gqlgen/graphql/playground"
	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
	"github.com/vektah/gqlparser/v2/ast"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
	graphqlgen "github.com/uldercarrilho/cloudlab/platform/service-template/internal/graphql"
)

// Server represents a GraphQL server
type Server struct {
	config     *config.Config
	logger     *logrus.Logger
	handler    *handler.Server
	playground http.HandlerFunc
	resolver   *graphqlgen.Resolver
}

// NewServer creates a new GraphQL server
func NewServer(cfg *config.Config, logger *logrus.Logger, userService graphqlgen.UserService) (*Server, error) {
	if !cfg.GraphQL.Enabled {
		return nil, fmt.Errorf("GraphQL is not enabled")
	}

	// Create resolver with dependencies
	resolver := graphqlgen.NewResolver(userService, logger)

	// Create the GraphQL schema with the resolver
	c := graphqlgen.Config{Resolvers: resolver}
	schema := graphqlgen.NewExecutableSchema(c)

	// Create the GraphQL handler
	h := handler.NewDefaultServer(schema)

	// Configure handler options
	configureHandler(h, cfg)

	// Create playground handler if enabled
	var playgroundHandler http.HandlerFunc
	if cfg.GraphQL.Playground.Enabled {
		playgroundHandler = playground.Handler("GraphQL Playground", cfg.GraphQL.Path)
	}

	return &Server{
		config:     cfg,
		logger:     logger,
		handler:    h,
		playground: playgroundHandler,
		resolver:   resolver,
	}, nil
}

// configureHandler configures the GraphQL handler with middleware and options
func configureHandler(h *handler.Server, cfg *config.Config) {
	// Set query cache
	h.SetQueryCache(lru.New[*ast.QueryDocument](1000))

	// Configure transports
	h.AddTransport(transport.Options{})
	h.AddTransport(transport.GET{})
	h.AddTransport(transport.POST{})

	// Add extensions
	if cfg.GraphQL.Introspection {
		h.Use(extension.Introspection{})
	}

	// Add complexity analysis if enabled
	if cfg.GraphQL.Complexity.Enabled {
		h.Use(extension.FixedComplexityLimit(cfg.GraphQL.Complexity.MaxCost))
	}

	// Add custom middleware
	h.Use(extension.AutomaticPersistedQuery{
		Cache: lru.New[string](100),
	})

	// Add error handling (simplified for now)
	// h.SetErrorPresenter(func(ctx context.Context, err error) *gqlgen.Error {
	// 	logrus.WithContext(ctx).WithError(err).Error("GraphQL error")
	// 	return gqlgen.DefaultErrorPresenter(ctx, err)
	// })

	// Add recovery
	h.SetRecoverFunc(func(ctx context.Context, err interface{}) error {
		logrus.WithContext(ctx).WithField("panic", err).Error("GraphQL panic recovered")
		return fmt.Errorf("internal server error")
	})
}

// SetupRoutes sets up GraphQL routes on the Gin router
func (s *Server) SetupRoutes(r *gin.Engine) {
	// GraphQL endpoint
	r.POST(s.config.GraphQL.Path, s.graphqlHandler())

	// GraphQL playground
	if s.config.GraphQL.Playground.Enabled {
		r.GET(s.config.GraphQL.Playground.Path, s.playgroundHandler())
	}

	// GraphQL subscriptions (WebSocket)
	if s.config.GraphQL.Subscriptions.Enabled {
		r.GET(s.config.GraphQL.Subscriptions.Path, s.subscriptionHandler())
	}
}

// graphqlHandler returns the GraphQL HTTP handler
func (s *Server) graphqlHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		// Add request context
		ctx := c.Request.Context()

		// Add request ID to context
		if requestID := c.GetString("request_id"); requestID != "" {
			ctx = context.WithValue(ctx, "request_id", requestID)
		}

		// Add user context if available
		if userID := c.GetString("user_id"); userID != "" {
			ctx = context.WithValue(ctx, "user_id", userID)
		}

		// Create new request with context
		req := c.Request.WithContext(ctx)

		// Serve GraphQL
		s.handler.ServeHTTP(c.Writer, req)
	}
}

// playgroundHandler returns the GraphQL playground handler
func (s *Server) playgroundHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		if s.playground != nil {
			s.playground.ServeHTTP(c.Writer, c.Request)
		} else {
			c.JSON(http.StatusNotFound, gin.H{"error": "GraphQL playground not enabled"})
		}
	}
}

// subscriptionHandler returns the GraphQL subscription handler
func (s *Server) subscriptionHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		// For now, return not implemented
		// WebSocket subscriptions would be implemented here
		c.JSON(http.StatusNotImplemented, gin.H{
			"error": "GraphQL subscriptions not yet implemented",
		})
	}
}

// Shutdown gracefully shuts down the GraphQL server
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("Shutting down GraphQL server")

	// GraphQL handler doesn't need explicit shutdown
	// but we can add cleanup logic here if needed

	return nil
}

// Health returns the health status of the GraphQL server
func (s *Server) Health() map[string]interface{} {
	return map[string]interface{}{
		"enabled":       s.config.GraphQL.Enabled,
		"path":          s.config.GraphQL.Path,
		"playground":    s.config.GraphQL.Playground.Enabled,
		"introspection": s.config.GraphQL.Introspection,
		"complexity":    s.config.GraphQL.Complexity.Enabled,
		"subscriptions": s.config.GraphQL.Subscriptions.Enabled,
	}
}
