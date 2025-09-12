package database

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// ClickHouseManager manages ClickHouse database connection via HTTP interface
type ClickHouseManager struct {
	client  *http.Client
	config  *config.ClickHouseConfig
	logger  *logrus.Logger
	baseURL string
}

// ClickHouseResult represents a ClickHouse query result
type ClickHouseResult struct {
	Data []map[string]interface{} `json:"data"`
	Meta []struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"meta"`
	Rows       int `json:"rows"`
	Statistics struct {
		Elapsed   float64 `json:"elapsed"`
		RowsRead  int     `json:"rows_read"`
		BytesRead int     `json:"bytes_read"`
	} `json:"statistics"`
}

// NewClickHouseManager creates a new ClickHouse connection manager using HTTP interface
func NewClickHouseManager(cfg *config.ClickHouseConfig, logger *logrus.Logger) (*ClickHouseManager, error) {
	if !cfg.Enabled {
		return &ClickHouseManager{
			config: cfg,
			logger: logger,
		}, nil
	}

	// Parse timeout durations
	var readTimeout time.Duration
	var err error

	if cfg.ReadTimeout != "" {
		readTimeout, err = time.ParseDuration(cfg.ReadTimeout)
		if err != nil {
			return nil, fmt.Errorf("parse read_timeout: %w", err)
		}
	} else {
		readTimeout = 30 * time.Second
	}

	// Create HTTP client with proper timeouts
	client := &http.Client{
		Timeout: readTimeout,
		Transport: &http.Transport{
			DialContext:         (&http.Transport{}).DialContext,
			MaxIdleConns:        cfg.MaxIdleConns,
			MaxIdleConnsPerHost: cfg.MaxIdleConns,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	// Build base URL
	scheme := "http"
	if cfg.Secure {
		scheme = "https"
	}
	baseURL := fmt.Sprintf("%s://%s:%d", scheme, cfg.Host, cfg.Port)

	manager := &ClickHouseManager{
		client:  client,
		config:  cfg,
		logger:  logger,
		baseURL: baseURL,
	}

	// Test connection if health check is enabled
	if cfg.HealthCheck {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		if err := manager.Ping(ctx); err != nil {
			return nil, fmt.Errorf("health check failed: %w", err)
		}
	}

	logger.WithFields(logrus.Fields{
		"host":           cfg.Host,
		"port":           cfg.Port,
		"database":       cfg.Database,
		"username":       cfg.Username,
		"base_url":       baseURL,
		"max_idle_conns": cfg.MaxIdleConns,
		"secure":         cfg.Secure,
	}).Info("ClickHouse HTTP client initialized")

	return manager, nil
}

// buildRequestURL constructs a ClickHouse HTTP request URL with authentication and database
func (m *ClickHouseManager) buildRequestURL(query string, format string) (string, error) {
	if format == "" {
		format = "JSON"
	}

	u, err := url.Parse(m.baseURL)
	if err != nil {
		return "", fmt.Errorf("parse base URL: %w", err)
	}

	params := url.Values{}
	params.Set("query", query)
	params.Set("database", m.config.Database)
	params.Set("output_format_json_quote_64bit_integers", "0")

	if format != "" {
		params.Set("default_format", format)
	}

	if m.config.Username != "" {
		params.Set("user", m.config.Username)
	}
	if m.config.Password != "" {
		params.Set("password", m.config.Password)
	}

	u.RawQuery = params.Encode()
	return u.String(), nil
}

// Ping checks database connectivity using ClickHouse HTTP ping endpoint
func (m *ClickHouseManager) Ping(ctx context.Context) error {
	if !m.config.Enabled {
		return fmt.Errorf("ClickHouse is disabled")
	}

	// Add timeout for health check
	if m.config.QueryTimeout != "" {
		timeout, err := time.ParseDuration(m.config.QueryTimeout)
		if err == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
	}

	// Use ClickHouse ping endpoint
	pingURL := fmt.Sprintf("%s/ping", m.baseURL)

	req, err := http.NewRequestWithContext(ctx, "GET", pingURL, nil)
	if err != nil {
		return fmt.Errorf("create ping request: %w", err)
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return fmt.Errorf("ping request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("ping failed with status %d: %s", resp.StatusCode, string(body))
	}

	// Additional health check: verify database connectivity with simple query
	return m.Execute(ctx, "SELECT 1 as ping")
}

// Close closes the HTTP client (cleanup any resources)
func (m *ClickHouseManager) Close() error {
	// HTTP client doesn't need explicit closing, but we can cleanup transport
	if transport, ok := m.client.Transport.(*http.Transport); ok {
		transport.CloseIdleConnections()
	}

	m.logger.Info("ClickHouse HTTP client closed")
	return nil
}

// Stats returns connection statistics for ClickHouse HTTP client
func (m *ClickHouseManager) Stats() map[string]interface{} {
	if !m.config.Enabled {
		return map[string]interface{}{"enabled": false}
	}

	return map[string]interface{}{
		"enabled":        true,
		"base_url":       m.baseURL,
		"database":       m.config.Database,
		"username":       m.config.Username,
		"secure":         m.config.Secure,
		"max_idle_conns": m.config.MaxIdleConns,
		"dial_timeout":   m.config.DialTimeout,
		"read_timeout":   m.config.ReadTimeout,
		"write_timeout":  m.config.WriteTimeout,
		"query_timeout":  m.config.QueryTimeout,
	}
}

// IsEnabled returns whether ClickHouse is enabled
func (m *ClickHouseManager) IsEnabled() bool {
	return m.config.Enabled
}

// HealthCheck performs a comprehensive health check
func (m *ClickHouseManager) HealthCheck(ctx context.Context) error {
	if !m.IsEnabled() {
		return fmt.Errorf("ClickHouse is disabled")
	}
	return m.Ping(ctx)
}

// WithContext returns a context with the configured query timeout
func (m *ClickHouseManager) WithContext(parent context.Context) (context.Context, context.CancelFunc) {
	if m.config.QueryTimeout != "" {
		if timeout, err := time.ParseDuration(m.config.QueryTimeout); err == nil {
			return context.WithTimeout(parent, timeout)
		}
	}
	return context.WithTimeout(parent, 60*time.Second)
}

// Execute executes a ClickHouse query without expecting results (DDL, INSERT, etc.)
func (m *ClickHouseManager) Execute(ctx context.Context, query string) error {
	if !m.config.Enabled {
		return fmt.Errorf("ClickHouse is disabled")
	}

	// Add query timeout
	ctx, cancel := m.WithContext(ctx)
	defer cancel()

	// Build request URL
	reqURL, err := m.buildRequestURL(query, "")
	if err != nil {
		return fmt.Errorf("build request URL: %w", err)
	}

	// Create request
	req, err := http.NewRequestWithContext(ctx, "POST", reqURL, nil)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")

	// Execute request
	resp, err := m.client.Do(req)
	if err != nil {
		return fmt.Errorf("execute query: %w", err)
	}
	defer resp.Body.Close()

	// Check response status
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("query failed with status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}

// Query executes a ClickHouse SELECT query and returns the result as JSON
func (m *ClickHouseManager) Query(ctx context.Context, query string) (*ClickHouseResult, error) {
	if !m.config.Enabled {
		return nil, fmt.Errorf("ClickHouse is disabled")
	}

	// Add query timeout
	ctx, cancel := m.WithContext(ctx)
	defer cancel()

	// Build request URL with JSON format
	reqURL, err := m.buildRequestURL(query, "JSON")
	if err != nil {
		return nil, fmt.Errorf("build request URL: %w", err)
	}

	// Create request
	req, err := http.NewRequestWithContext(ctx, "POST", reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")

	// Execute request
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("execute query: %w", err)
	}
	defer resp.Body.Close()

	// Check response status
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("query failed with status %d: %s", resp.StatusCode, string(body))
	}

	// Read and parse response
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	var result ClickHouseResult
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("parse JSON response: %w", err)
	}

	return &result, nil
}

// Insert executes a ClickHouse INSERT query with data
func (m *ClickHouseManager) Insert(ctx context.Context, table string, columns []string, data [][]interface{}) error {
	if !m.config.Enabled {
		return fmt.Errorf("ClickHouse is disabled")
	}

	// Add query timeout
	ctx, cancel := m.WithContext(ctx)
	defer cancel()

	// Build INSERT query
	columnsStr := strings.Join(columns, ", ")
	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES", table, columnsStr)

	// Build values
	var valueStrs []string
	for _, row := range data {
		var values []string
		for _, value := range row {
			switch v := value.(type) {
			case string:
				values = append(values, fmt.Sprintf("'%s'", strings.ReplaceAll(v, "'", "\\'")))
			case nil:
				values = append(values, "NULL")
			default:
				values = append(values, fmt.Sprintf("%v", v))
			}
		}
		valueStrs = append(valueStrs, fmt.Sprintf("(%s)", strings.Join(values, ", ")))
	}

	fullQuery := fmt.Sprintf("%s %s", query, strings.Join(valueStrs, ", "))

	// Build request URL
	reqURL, err := m.buildRequestURL(fullQuery, "")
	if err != nil {
		return fmt.Errorf("build request URL: %w", err)
	}

	// Create request
	req, err := http.NewRequestWithContext(ctx, "POST", reqURL, nil)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")

	// Execute request
	resp, err := m.client.Do(req)
	if err != nil {
		return fmt.Errorf("execute insert: %w", err)
	}
	defer resp.Body.Close()

	// Check response status
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("insert failed with status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}

// BatchInsert performs batch insert operation for analytics data using CSV format
func (m *ClickHouseManager) BatchInsert(ctx context.Context, table string, columns []string, data [][]interface{}) error {
	if !m.config.Enabled {
		return fmt.Errorf("ClickHouse is disabled")
	}

	// Add query timeout
	ctx, cancel := m.WithContext(ctx)
	defer cancel()

	// Build CSV data
	var csvLines []string
	for _, row := range data {
		var values []string
		for _, value := range row {
			if value == nil {
				values = append(values, "\\N")
			} else {
				values = append(values, fmt.Sprintf("%v", value))
			}
		}
		csvLines = append(csvLines, strings.Join(values, "\t"))
	}
	csvData := strings.Join(csvLines, "\n")

	// Build INSERT query for CSV format
	columnsStr := strings.Join(columns, ", ")
	query := fmt.Sprintf("INSERT INTO %s (%s) FORMAT TabSeparated", table, columnsStr)

	// Build request URL
	u, err := url.Parse(m.baseURL)
	if err != nil {
		return fmt.Errorf("parse base URL: %w", err)
	}

	params := url.Values{}
	params.Set("query", query)
	params.Set("database", m.config.Database)

	if m.config.Username != "" {
		params.Set("user", m.config.Username)
	}
	if m.config.Password != "" {
		params.Set("password", m.config.Password)
	}

	u.RawQuery = params.Encode()

	// Create request with CSV data
	req, err := http.NewRequestWithContext(ctx, "POST", u.String(), bytes.NewBufferString(csvData))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "text/tab-separated-values; charset=utf-8")

	// Execute request
	resp, err := m.client.Do(req)
	if err != nil {
		return fmt.Errorf("execute batch insert: %w", err)
	}
	defer resp.Body.Close()

	// Check response status
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("batch insert failed with status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}
