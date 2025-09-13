package kafka

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/compress"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// Manager manages Kafka connections, producers, and consumers
type Manager struct {
	config  *config.KafkaConfig
	dialer  *kafka.Dialer
	writers map[string]*kafka.Writer // topic -> writer
	readers map[string]*kafka.Reader // consumer group + topic -> reader
	stats   *Stats
	mu      sync.RWMutex
	closed  bool
}

// Stats holds connection statistics and health information
type Stats struct {
	Connected         bool                   `json:"connected"`
	ProducerCount     int                    `json:"producer_count"`
	ConsumerCount     int                    `json:"consumer_count"`
	TopicsManaged     []string               `json:"topics_managed"`
	MessagesProduced  int64                  `json:"messages_produced"`
	MessagesConsumed  int64                  `json:"messages_consumed"`
	Errors            int64                  `json:"errors"`
	LastError         string                 `json:"last_error,omitempty"`
	LastConnectedAt   *time.Time             `json:"last_connected_at,omitempty"`
	ConnectionRetries int64                  `json:"connection_retries"`
	WriterStats       map[string]interface{} `json:"writer_stats,omitempty"`
}

// ProducerResult represents the result of a produce operation
type ProducerResult struct {
	Topic     string
	Partition int
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []kafka.Header
	Time      time.Time
}

// ConsumerMessage wraps kafka.Message with additional metadata
type ConsumerMessage struct {
	*kafka.Message
	ProcessingStartTime time.Time
	RetryCount          int
}

// NewManager creates a new Kafka connection manager
func NewManager(cfg *config.KafkaConfig) (*Manager, error) {
	if !cfg.Enabled {
		return &Manager{
			config:  cfg,
			writers: make(map[string]*kafka.Writer),
			readers: make(map[string]*kafka.Reader),
			stats: &Stats{
				Connected:     false,
				ProducerCount: 0,
				ConsumerCount: 0,
				WriterStats:   make(map[string]interface{}),
			},
			closed: true, // Mark as closed when disabled
		}, nil
	}

	// Create dialer with configuration
	dialer, err := createKafkaDialer(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka dialer: %w", err)
	}

	manager := &Manager{
		config:  cfg,
		dialer:  dialer,
		writers: make(map[string]*kafka.Writer),
		readers: make(map[string]*kafka.Reader),
		stats: &Stats{
			Connected:     false,
			ProducerCount: 0,
			ConsumerCount: 0,
			WriterStats:   make(map[string]interface{}),
		},
	}

	// Test connection
	if err := manager.testConnection(); err != nil {
		return nil, fmt.Errorf("failed to connect to Kafka: %w", err)
	}

	// Create topics if auto-create is enabled
	if cfg.Topics.AutoCreate {
		if err := manager.createTopics(cfg.Topics.Definitions); err != nil {
			log.Printf("Warning: failed to create topics: %v", err)
		}
	}

	now := time.Now()
	manager.stats.Connected = true
	manager.stats.LastConnectedAt = &now

	return manager, nil
}

// createKafkaDialer creates a configured Kafka dialer based on security settings
func createKafkaDialer(cfg *config.KafkaConfig) (*kafka.Dialer, error) {
	dialer := &kafka.Dialer{
		Timeout:   10 * time.Second,
		DualStack: true,
	}

	// Parse timeout configuration
	if cfg.Timeout != "" {
		if timeout, err := time.ParseDuration(cfg.Timeout); err == nil {
			dialer.Timeout = timeout
		}
	}

	// Configure TLS if enabled
	if cfg.TLS.Enabled {
		tlsConfig := &tls.Config{
			InsecureSkipVerify: cfg.TLS.SkipVerify,
		}

		if cfg.TLS.Certificate != "" && cfg.TLS.CertificateKey != "" {
			cert, err := tls.LoadX509KeyPair(cfg.TLS.Certificate, cfg.TLS.CertificateKey)
			if err != nil {
				return nil, fmt.Errorf("failed to load TLS certificate: %w", err)
			}
			tlsConfig.Certificates = []tls.Certificate{cert}
		}

		dialer.TLS = tlsConfig
	}

	// Configure SASL if specified
	if cfg.SASLMechanism != "" {
		var mechanism sasl.Mechanism
		var err error

		switch cfg.SASLMechanism {
		case "PLAIN":
			mechanism = plain.Mechanism{
				Username: cfg.SASLUsername,
				Password: cfg.SASLPassword,
			}
		case "SCRAM-SHA-256":
			mechanism, err = scram.Mechanism(scram.SHA256, cfg.SASLUsername, cfg.SASLPassword)
		case "SCRAM-SHA-512":
			mechanism, err = scram.Mechanism(scram.SHA512, cfg.SASLUsername, cfg.SASLPassword)
		default:
			return nil, fmt.Errorf("unsupported SASL mechanism: %s", cfg.SASLMechanism)
		}

		if err != nil {
			return nil, fmt.Errorf("failed to configure SASL: %w", err)
		}

		dialer.SASLMechanism = mechanism
	}

	return dialer, nil
}

// testConnection performs a basic connectivity test
func (km *Manager) testConnection() error {
	if !km.config.Enabled {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := km.dialer.DialContext(ctx, "tcp", km.config.BootstrapServers[0])
	if err != nil {
		km.stats.ConnectionRetries++
		km.stats.Errors++
		km.stats.LastError = err.Error()
		return err
	}
	defer conn.Close()

	// Test basic broker functionality
	_, err = conn.Brokers()
	if err != nil {
		km.stats.Errors++
		km.stats.LastError = err.Error()
		return fmt.Errorf("failed to fetch brokers: %w", err)
	}

	return nil
}

// GetProducer creates or retrieves a producer for the specified topic
func (km *Manager) GetProducer(topic string) (*kafka.Writer, error) {
	if !km.config.Enabled {
		return nil, fmt.Errorf("Kafka is disabled")
	}

	km.mu.Lock()
	defer km.mu.Unlock()

	if km.closed {
		return nil, fmt.Errorf("Kafka manager is closed")
	}

	if writer, exists := km.writers[topic]; exists {
		return writer, nil
	}

	writer := km.createWriter(topic)
	km.writers[topic] = writer
	km.stats.ProducerCount++

	// Add topic to managed topics list
	found := false
	for _, managedTopic := range km.stats.TopicsManaged {
		if managedTopic == topic {
			found = true
			break
		}
	}
	if !found {
		km.stats.TopicsManaged = append(km.stats.TopicsManaged, topic)
	}

	return writer, nil
}

// GetConsumer creates or retrieves a consumer for the specified topic and group
func (km *Manager) GetConsumer(topic, groupID string) (*kafka.Reader, error) {
	if !km.config.Enabled {
		return nil, fmt.Errorf("Kafka is disabled")
	}

	km.mu.Lock()
	defer km.mu.Unlock()

	if km.closed {
		return nil, fmt.Errorf("Kafka manager is closed")
	}

	key := fmt.Sprintf("%s:%s", groupID, topic)
	if reader, exists := km.readers[key]; exists {
		return reader, nil
	}

	reader := km.createReader(topic, groupID)
	km.readers[key] = reader
	km.stats.ConsumerCount++

	// Add topic to managed topics list
	found := false
	for _, managedTopic := range km.stats.TopicsManaged {
		if managedTopic == topic {
			found = true
			break
		}
	}
	if !found {
		km.stats.TopicsManaged = append(km.stats.TopicsManaged, topic)
	}

	return reader, nil
}

// createWriter creates a new Kafka writer with configuration
func (km *Manager) createWriter(topic string) *kafka.Writer {
	cfg := km.config

	// Parse durations with defaults
	batchTimeout := 10 * time.Millisecond
	if cfg.Producer.BatchTimeout != "" {
		if parsed, err := time.ParseDuration(cfg.Producer.BatchTimeout); err == nil {
			batchTimeout = parsed
		}
	}

	writeTimeout := 10 * time.Second
	if cfg.Producer.WriteTimeout != "" {
		if parsed, err := time.ParseDuration(cfg.Producer.WriteTimeout); err == nil {
			writeTimeout = parsed
		}
	}

	readTimeout := 10 * time.Second
	if cfg.Producer.ReadTimeout != "" {
		if parsed, err := time.ParseDuration(cfg.Producer.ReadTimeout); err == nil {
			readTimeout = parsed
		}
	}

	// Configure compression
	var compression kafka.Compression
	switch cfg.Producer.CompressionType {
	case "gzip":
		compression = compress.Gzip
	case "snappy":
		compression = compress.Snappy
	case "lz4":
		compression = compress.Lz4
	case "zstd":
		compression = compress.Zstd
	default:
		compression = compress.None
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.BootstrapServers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{}, // Good default balancer
		MaxAttempts:  cfg.Producer.MaxRetries,
		BatchSize:    cfg.Producer.BatchSize,
		BatchTimeout: batchTimeout,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		RequiredAcks: kafka.RequiredAcks(cfg.Producer.RequiredAcks),
		Async:        false, // Synchronous writes for reliability
		Compression:  compression,
		Logger:       kafka.LoggerFunc(log.Printf),
		ErrorLogger:  kafka.LoggerFunc(log.Printf),
		Transport:    &kafka.Transport{Dial: km.dialer.DialFunc},
	}

	return writer
}

// createReader creates a new Kafka reader with configuration
func (km *Manager) createReader(topic, groupID string) *kafka.Reader {
	cfg := km.config

	// Parse durations with defaults
	maxWait := 1 * time.Second
	if cfg.Consumer.FetchMaxWait != "" {
		if parsed, err := time.ParseDuration(cfg.Consumer.FetchMaxWait); err == nil {
			maxWait = parsed
		}
	}

	commitInterval := 1 * time.Second
	if cfg.Consumer.AutoCommitInterval != "" {
		if parsed, err := time.ParseDuration(cfg.Consumer.AutoCommitInterval); err == nil {
			commitInterval = parsed
		}
	}

	// Note: sessionTimeout and heartbeatInterval are not directly configurable
	// in the kafka-go ReaderConfig, but are handled internally by the library

	partitionWatchInterval := 5 * time.Second
	if cfg.Consumer.PartitionWatchInterval != "" {
		if parsed, err := time.ParseDuration(cfg.Consumer.PartitionWatchInterval); err == nil {
			partitionWatchInterval = parsed
		}
	}

	// Use provided group ID or fallback to config default
	consumerGroupID := groupID
	if consumerGroupID == "" {
		consumerGroupID = cfg.Consumer.GroupID
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:                cfg.BootstrapServers,
		GroupID:                consumerGroupID,
		Topic:                  topic,
		MinBytes:               cfg.Consumer.FetchMinBytes,
		MaxBytes:               cfg.Consumer.FetchMaxBytes,
		MaxWait:                maxWait,
		ReadLagInterval:        -1, // Disable lag monitoring by default
		GroupBalancers:         []kafka.GroupBalancer{&kafka.RangeGroupBalancer{}},
		Dialer:                 km.dialer,
		Logger:                 kafka.LoggerFunc(log.Printf),
		ErrorLogger:            kafka.LoggerFunc(log.Printf),
		CommitInterval:         commitInterval,
		PartitionWatchInterval: partitionWatchInterval,
		WatchPartitionChanges:  true,
		QueueCapacity:          100,               // Reasonable buffer size
		StartOffset:            kafka.FirstOffset, // Will be overridden by auto_offset_reset
	})

	// Set start offset based on configuration
	switch cfg.Consumer.AutoOffsetReset {
	case "earliest":
		reader.SetOffset(kafka.FirstOffset)
	case "latest":
		reader.SetOffset(kafka.LastOffset)
	}

	return reader
}

// createTopics creates the specified topics if they don't exist
func (km *Manager) createTopics(topics []config.KafkaTopicDefinition) error {
	if len(topics) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := km.dialer.DialContext(ctx, "tcp", km.config.BootstrapServers[0])
	if err != nil {
		return fmt.Errorf("failed to connect for topic creation: %w", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("failed to get controller: %w", err)
	}

	controllerConn, err := km.dialer.DialContext(ctx, "tcp",
		fmt.Sprintf("%s:%d", controller.Host, controller.Port))
	if err != nil {
		return fmt.Errorf("failed to connect to controller: %w", err)
	}
	defer controllerConn.Close()

	var topicConfigs []kafka.TopicConfig
	for _, topic := range topics {
		topicConfig := kafka.TopicConfig{
			Topic:             topic.Name,
			NumPartitions:     topic.Partitions,
			ReplicationFactor: topic.ReplicationFactor,
			ConfigEntries:     make([]kafka.ConfigEntry, 0, len(topic.Configs)),
		}

		// Add topic-specific configurations
		for key, value := range topic.Configs {
			topicConfig.ConfigEntries = append(topicConfig.ConfigEntries, kafka.ConfigEntry{
				ConfigName:  key,
				ConfigValue: value,
			})
		}

		topicConfigs = append(topicConfigs, topicConfig)
	}

	if err := controllerConn.CreateTopics(topicConfigs...); err != nil {
		return fmt.Errorf("failed to create topics: %w", err)
	}

	log.Printf("Successfully created %d topics", len(topicConfigs))
	return nil
}

// HealthCheck returns the current health status of the Kafka connection
func (km *Manager) HealthCheck() map[string]interface{} {
	km.mu.RLock()
	defer km.mu.RUnlock()

	health := map[string]interface{}{
		"status":    "healthy",
		"connected": km.stats.Connected,
		"enabled":   km.config.Enabled,
	}

	if !km.config.Enabled {
		health["status"] = "disabled"
		return health
	}

	if km.closed {
		health["status"] = "closed"
		health["connected"] = false
		return health
	}

	// Perform quick health check
	if km.stats.Connected {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		conn, err := km.dialer.DialContext(ctx, "tcp", km.config.BootstrapServers[0])
		if err != nil {
			health["status"] = "unhealthy"
			health["connected"] = false
			health["last_error"] = err.Error()
		} else {
			conn.Close()
			health["producers"] = km.stats.ProducerCount
			health["consumers"] = km.stats.ConsumerCount
			health["topics_managed"] = len(km.stats.TopicsManaged)
			health["messages_produced"] = km.stats.MessagesProduced
			health["messages_consumed"] = km.stats.MessagesConsumed
			health["errors"] = km.stats.Errors
			if km.stats.LastConnectedAt != nil {
				health["last_connected_at"] = km.stats.LastConnectedAt
			}
		}
	} else {
		health["status"] = "disconnected"
	}

	return health
}

// GetStats returns current connection statistics
func (km *Manager) GetStats() *Stats {
	km.mu.RLock()
	defer km.mu.RUnlock()

	// Create a copy to avoid data races
	statsCopy := *km.stats
	statsCopy.TopicsManaged = make([]string, len(km.stats.TopicsManaged))
	copy(statsCopy.TopicsManaged, km.stats.TopicsManaged)

	// Collect writer statistics
	statsCopy.WriterStats = make(map[string]interface{})
	for topic, writer := range km.writers {
		if writer != nil {
			statsCopy.WriterStats[topic] = map[string]interface{}{
				"topic": writer.Topic,
				// Add more writer-specific stats as needed
			}
		}
	}

	return &statsCopy
}

// Close gracefully shuts down all producers and consumers
func (km *Manager) Close() error {
	if !km.config.Enabled {
		return nil
	}

	km.mu.Lock()
	defer km.mu.Unlock()

	if km.closed {
		return nil
	}

	var errors []error

	// Close all writers
	for topic, writer := range km.writers {
		if err := writer.Close(); err != nil {
			errors = append(errors, fmt.Errorf("failed to close writer for topic %s: %w", topic, err))
		}
	}

	// Close all readers
	for key, reader := range km.readers {
		if err := reader.Close(); err != nil {
			errors = append(errors, fmt.Errorf("failed to close reader %s: %w", key, err))
		}
	}

	km.closed = true
	km.stats.Connected = false

	if len(errors) > 0 {
		return fmt.Errorf("errors during close: %v", errors)
	}

	return nil
}

// IsEnabled returns whether Kafka is enabled in configuration
func (km *Manager) IsEnabled() bool {
	return km.config.Enabled
}

// GetConfig returns a copy of the Kafka configuration
func (km *Manager) GetConfig() config.KafkaConfig {
	return *km.config
}

// UpdateProducerStats increments message production counter (called by producer wrapper)
func (km *Manager) UpdateProducerStats() {
	km.mu.Lock()
	defer km.mu.Unlock()
	km.stats.MessagesProduced++
}

// UpdateConsumerStats increments message consumption counter (called by consumer wrapper)
func (km *Manager) UpdateConsumerStats() {
	km.mu.Lock()
	defer km.mu.Unlock()
	km.stats.MessagesConsumed++
}

// UpdateErrorStats increments error counter and records last error
func (km *Manager) UpdateErrorStats(err error) {
	km.mu.Lock()
	defer km.mu.Unlock()
	km.stats.Errors++
	km.stats.LastError = err.Error()
}
