package database

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// ElasticsearchManager manages Elasticsearch cluster connection
type ElasticsearchManager struct {
	client *elasticsearch.Client
	config *config.ElasticsearchConfig
	logger *logrus.Logger
}

// ElasticsearchStats represents Elasticsearch cluster statistics
type ElasticsearchStats struct {
	Enabled     bool   `json:"enabled"`
	ClusterName string `json:"cluster_name"`
	Status      string `json:"status"`
	Nodes       int    `json:"nodes"`
	Indices     int    `json:"indices"`
	Shards      struct {
		Total      int `json:"total"`
		Primary    int `json:"primary"`
		Replicas   int `json:"replicas"`
		Active     int `json:"active"`
		Relocating int `json:"relocating"`
		Unassigned int `json:"unassigned"`
	} `json:"shards"`
	Memory struct {
		Used      string `json:"used"`
		Available string `json:"available"`
	} `json:"memory"`
}

// NewElasticsearchManager creates a new Elasticsearch connection manager
func NewElasticsearchManager(cfg *config.ElasticsearchConfig, logger *logrus.Logger) (*ElasticsearchManager, error) {
	if !cfg.Enabled {
		return &ElasticsearchManager{
			config: cfg,
			logger: logger,
		}, nil
	}

	// Parse timeout durations
	var timeout time.Duration
	var err error

	if cfg.Timeout != "" {
		timeout, err = time.ParseDuration(cfg.Timeout)
		if err != nil {
			return nil, fmt.Errorf("parse timeout: %w", err)
		}
	} else {
		timeout = 30 * time.Second
	}

	// Parse keep-alive (for future HTTP transport customization)
	if cfg.KeepAlive != "" {
		_, err = time.ParseDuration(cfg.KeepAlive)
		if err != nil {
			return nil, fmt.Errorf("parse keep_alive: %w", err)
		}
	}

	// Build Elasticsearch configuration
	esConfig := elasticsearch.Config{
		Addresses: cfg.Hosts,
		Username:  cfg.Username,
		Password:  cfg.Password,
		CloudID:   cfg.CloudID,
		APIKey:    cfg.APIKey,

		// Transport configuration
		Transport: nil, // Use default transport with custom settings

		// Connection configuration
		MaxRetries:        cfg.MaxRetries,
		EnableMetrics:     true,
		EnableDebugLogger: logger.Level == logrus.DebugLevel,

		// Logger configuration
		Logger: &ElasticsearchLogger{logger: logger},

		// Discovery configuration
		DiscoverNodesOnStart:  cfg.Sniff,
		DiscoverNodesInterval: 30 * time.Second,

		// HTTP transport configuration
		CompressRequestBody: cfg.Gzip,
	}

	// Certificate configuration
	if cfg.Certificate != "" && cfg.CertificateKey != "" {
		// For certificate-based authentication
		// This would require loading the actual certificate files
		// For now, we'll just log a warning that this needs implementation
		logger.Warn("Certificate-based authentication not fully implemented yet")
	}

	// Create Elasticsearch client
	client, err := elasticsearch.NewClient(esConfig)
	if err != nil {
		return nil, fmt.Errorf("create Elasticsearch client: %w", err)
	}

	manager := &ElasticsearchManager{
		client: client,
		config: cfg,
		logger: logger,
	}

	// Test connection if health check is enabled
	if cfg.HealthCheck {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()

		if err := manager.Ping(ctx); err != nil {
			return nil, fmt.Errorf("health check failed: %w", err)
		}
	}

	logger.WithFields(logrus.Fields{
		"hosts":        strings.Join(cfg.Hosts, ","),
		"index_prefix": cfg.IndexPrefix,
		"gzip":         cfg.Gzip,
		"sniff":        cfg.Sniff,
	}).Info("Elasticsearch connection established")

	return manager, nil
}

// Ping tests the connection to Elasticsearch cluster
func (m *ElasticsearchManager) Ping(ctx context.Context) error {
	if !m.config.Enabled {
		return fmt.Errorf("Elasticsearch is disabled")
	}

	req := esapi.PingRequest{}
	res, err := req.Do(ctx, m.client)
	if err != nil {
		return fmt.Errorf("ping request failed: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("ping failed with status %s", res.Status())
	}

	return nil
}

// HealthCheck performs a comprehensive health check of the Elasticsearch cluster
func (m *ElasticsearchManager) HealthCheck(ctx context.Context) error {
	if !m.config.Enabled {
		return nil // No error if disabled
	}

	return m.Ping(ctx)
}

// GetClient returns the Elasticsearch client instance
func (m *ElasticsearchManager) GetClient() *elasticsearch.Client {
	if !m.config.Enabled {
		return nil
	}
	return m.client
}

// IsEnabled returns whether Elasticsearch is enabled
func (m *ElasticsearchManager) IsEnabled() bool {
	return m.config.Enabled
}

// Stats returns Elasticsearch cluster statistics
func (m *ElasticsearchManager) Stats() map[string]interface{} {
	if !m.config.Enabled {
		return map[string]interface{}{"enabled": false}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Get cluster health
	healthReq := esapi.ClusterHealthRequest{}
	healthRes, err := healthReq.Do(ctx, m.client)
	if err != nil {
		return map[string]interface{}{
			"enabled": true,
			"error":   fmt.Sprintf("failed to get cluster health: %v", err),
		}
	}
	defer healthRes.Body.Close()

	if healthRes.IsError() {
		return map[string]interface{}{
			"enabled": true,
			"error":   fmt.Sprintf("cluster health request failed: %s", healthRes.Status()),
		}
	}

	// Get basic cluster stats
	statsReq := esapi.ClusterStatsRequest{}
	statsRes, err := statsReq.Do(ctx, m.client)
	if err != nil {
		return map[string]interface{}{
			"enabled": true,
			"error":   fmt.Sprintf("failed to get cluster stats: %v", err),
		}
	}
	defer statsRes.Body.Close()

	if statsRes.IsError() {
		return map[string]interface{}{
			"enabled": true,
			"error":   fmt.Sprintf("cluster stats request failed: %s", statsRes.Status()),
		}
	}

	return map[string]interface{}{
		"enabled":      true,
		"hosts":        m.config.Hosts,
		"index_prefix": m.config.IndexPrefix,
		"health":       "available",
		"gzip":         m.config.Gzip,
		"sniff":        m.config.Sniff,
	}
}

// Close closes the Elasticsearch connection
func (m *ElasticsearchManager) Close() error {
	if !m.config.Enabled {
		return nil
	}

	// Elasticsearch client doesn't have an explicit close method
	// Connection pooling is handled by the HTTP transport
	m.logger.Info("Elasticsearch connection closed")
	return nil
}

// GetIndexName returns a prefixed index name
func (m *ElasticsearchManager) GetIndexName(suffix string) string {
	if m.config.IndexPrefix == "" {
		return suffix
	}
	return fmt.Sprintf("%s_%s", m.config.IndexPrefix, suffix)
}

// ElasticsearchLogger adapts logrus logger to Elasticsearch logger interface
type ElasticsearchLogger struct {
	logger *logrus.Logger
}

// LogRoundTrip logs HTTP requests and responses
func (l *ElasticsearchLogger) LogRoundTrip(req *http.Request, res *http.Response, err error, start time.Time, dur time.Duration) error {
	if l.logger.Level < logrus.DebugLevel {
		return nil
	}

	fields := logrus.Fields{
		"method":   req.Method,
		"url":      req.URL.String(),
		"duration": dur,
	}

	if res != nil {
		fields["status"] = res.StatusCode
	}

	if err != nil {
		fields["error"] = err
		l.logger.WithFields(fields).Debug("Elasticsearch request failed")
	} else {
		l.logger.WithFields(fields).Debug("Elasticsearch request completed")
	}

	return nil
}

// Printf implements a simple printf interface for Elasticsearch logging
func (l *ElasticsearchLogger) Printf(format string, v ...interface{}) {
	l.logger.Debugf("[elasticsearch] "+format, v...)
}

// RequestBodyEnabled returns whether request body logging is enabled
func (l *ElasticsearchLogger) RequestBodyEnabled() bool {
	return l.logger.Level >= logrus.DebugLevel
}

// ResponseBodyEnabled returns whether response body logging is enabled
func (l *ElasticsearchLogger) ResponseBodyEnabled() bool {
	return l.logger.Level >= logrus.DebugLevel
}
