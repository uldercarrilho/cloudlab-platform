package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// Consumer wraps kafka.Reader with additional functionality
type Consumer struct {
	reader         *kafka.Reader
	manager        *Manager
	config         *ConsumerConfig
	dlqProducer    *Producer
	messageHandler MessageHandler
	stopChan       chan struct{}
	wg             sync.WaitGroup
	running        bool
	mu             sync.RWMutex
}

// ConsumerConfig holds consumer-specific configuration
type ConsumerConfig struct {
	Topic                 string
	GroupID               string
	EnableDeadLetterQueue bool
	DeadLetterTopic       string
	MaxRetries            int
	RetryBackoff          time.Duration
	MaxProcessingTime     time.Duration
	EnableMetrics         bool
	EnableLogging         bool
	WorkerCount           int // Number of concurrent message processors
	AutoCommit            bool
	CommitInterval        time.Duration
}

// MessageHandler defines the interface for processing messages
type MessageHandler interface {
	HandleMessage(ctx context.Context, message *ConsumedMessage) error
}

// MessageHandlerFunc allows using functions as MessageHandler
type MessageHandlerFunc func(ctx context.Context, message *ConsumedMessage) error

// HandleMessage implements MessageHandler interface
func (f MessageHandlerFunc) HandleMessage(ctx context.Context, message *ConsumedMessage) error {
	return f(ctx, message)
}

// ConsumedMessage wraps kafka.Message with additional metadata
type ConsumedMessage struct {
	*kafka.Message
	ProcessingStartTime time.Time
	RetryCount          int
	Headers             map[string]string
	Metadata            map[string]interface{}
}

// ConsumerStats holds statistics about message consumption
type ConsumerStats struct {
	MessagesProcessed     int64         `json:"messages_processed"`
	MessagesSucceeded     int64         `json:"messages_succeeded"`
	MessagesFailed        int64         `json:"messages_failed"`
	MessagesRetried       int64         `json:"messages_retried"`
	MessagesSentToDLQ     int64         `json:"messages_sent_to_dlq"`
	LastProcessedAt       time.Time     `json:"last_processed_at,omitempty"`
	AverageProcessingTime time.Duration `json:"average_processing_time"`
	ProcessingTimeTotal   time.Duration `json:"processing_time_total"`
	Errors                []string      `json:"recent_errors,omitempty"` // Keep last 10 errors
}

// NewConsumer creates a new consumer instance
func NewConsumer(manager *Manager, config *ConsumerConfig, handler MessageHandler) (*Consumer, error) {
	if !manager.IsEnabled() {
		return nil, fmt.Errorf("Kafka is disabled")
	}

	reader, err := manager.GetConsumer(config.Topic, config.GroupID)
	if err != nil {
		return nil, fmt.Errorf("failed to get consumer for topic %s: %w", config.Topic, err)
	}

	consumer := &Consumer{
		reader:         reader,
		manager:        manager,
		config:         config,
		messageHandler: handler,
		stopChan:       make(chan struct{}),
	}

	// Setup dead letter queue producer if enabled
	if config.EnableDeadLetterQueue && config.DeadLetterTopic != "" {
		dlqConfig := &ProducerConfig{
			Topic:                 config.DeadLetterTopic,
			EnableDeadLetterQueue: false, // Don't create DLQ for DLQ
			MaxRetries:            3,
			RetryBackoff:          100 * time.Millisecond,
			EnableMetrics:         config.EnableMetrics,
			EnableLogging:         config.EnableLogging,
		}

		dlqProducer, err := NewProducer(manager, dlqConfig)
		if err != nil {
			log.Printf("Warning: failed to create dead letter queue producer for %s: %v", config.DeadLetterTopic, err)
		} else {
			consumer.dlqProducer = dlqProducer
		}
	}

	return consumer, nil
}

// Start begins consuming messages in the background
func (c *Consumer) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.running {
		return fmt.Errorf("consumer is already running")
	}

	c.running = true
	workerCount := c.config.WorkerCount
	if workerCount <= 0 {
		workerCount = 1
	}

	// Start worker goroutines
	for i := 0; i < workerCount; i++ {
		c.wg.Add(1)
		go c.worker(ctx, i)
	}

	if c.config.EnableLogging {
		log.Printf("Started consumer for topic %s with %d workers", c.config.Topic, workerCount)
	}

	return nil
}

// Stop gracefully stops the consumer
func (c *Consumer) Stop() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.running {
		return nil
	}

	if c.config.EnableLogging {
		log.Printf("Stopping consumer for topic %s", c.config.Topic)
	}

	// Signal workers to stop
	close(c.stopChan)

	// Wait for all workers to finish
	c.wg.Wait()

	c.running = false

	if c.config.EnableLogging {
		log.Printf("Consumer for topic %s stopped", c.config.Topic)
	}

	return nil
}

// worker is the main message processing loop
func (c *Consumer) worker(ctx context.Context, workerID int) {
	defer c.wg.Done()

	if c.config.EnableLogging {
		log.Printf("Consumer worker %d started for topic %s", workerID, c.config.Topic)
	}

	stats := &ConsumerStats{}

	for {
		select {
		case <-c.stopChan:
			if c.config.EnableLogging {
				log.Printf("Consumer worker %d stopping for topic %s", workerID, c.config.Topic)
			}
			return
		default:
			// Continue processing
		}

		// Read message with timeout
		msgCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		kafkaMsg, err := c.reader.ReadMessage(msgCtx)
		cancel()

		if err != nil {
			// Check if context was cancelled
			if ctx.Err() != nil {
				return
			}

			c.manager.UpdateErrorStats(err)

			if c.config.EnableLogging {
				log.Printf("Consumer worker %d failed to read message: %v", workerID, err)
			}

			// Brief pause before retrying
			select {
			case <-time.After(1 * time.Second):
				continue
			case <-c.stopChan:
				return
			}
		}

		// Process the message
		c.processMessage(ctx, &kafkaMsg, stats, workerID)
	}
}

// processMessage handles a single message with retry logic
func (c *Consumer) processMessage(ctx context.Context, kafkaMsg *kafka.Message, stats *ConsumerStats, workerID int) {
	startTime := time.Now()

	// Convert headers to map
	headers := make(map[string]string)
	for _, header := range kafkaMsg.Headers {
		headers[header.Key] = string(header.Value)
	}

	// Create consumed message wrapper
	message := &ConsumedMessage{
		Message:             kafkaMsg,
		ProcessingStartTime: startTime,
		RetryCount:          0,
		Headers:             headers,
		Metadata:            make(map[string]interface{}),
	}

	stats.MessagesProcessed++

	// Process with retry logic
	var lastErr error
	for attempt := 0; attempt <= c.config.MaxRetries; attempt++ {
		message.RetryCount = attempt

		// Create processing context with timeout
		processCtx := ctx
		if c.config.MaxProcessingTime > 0 {
			var cancel context.CancelFunc
			processCtx, cancel = context.WithTimeout(ctx, c.config.MaxProcessingTime)
			defer cancel()
		}

		// Process the message
		err := c.messageHandler.HandleMessage(processCtx, message)

		if err == nil {
			// Success
			stats.MessagesSucceeded++

			if c.config.EnableMetrics {
				c.manager.UpdateConsumerStats()
			}

			processingTime := time.Since(startTime)
			stats.ProcessingTimeTotal += processingTime
			stats.AverageProcessingTime = stats.ProcessingTimeTotal / time.Duration(stats.MessagesSucceeded)
			stats.LastProcessedAt = time.Now()

			if c.config.EnableLogging {
				log.Printf("Consumer worker %d successfully processed message from topic %s (attempt %d, duration: %v)",
					workerID, c.config.Topic, attempt+1, processingTime)
			}

			// Commit the message if auto-commit is enabled
			if c.config.AutoCommit {
				if commitErr := c.reader.CommitMessages(ctx, *kafkaMsg); commitErr != nil {
					log.Printf("Failed to commit message: %v", commitErr)
				}
			}

			return
		}

		// Handle error
		lastErr = err
		stats.MessagesFailed++
		c.manager.UpdateErrorStats(err)

		if c.config.EnableLogging {
			log.Printf("Consumer worker %d failed to process message from topic %s (attempt %d/%d): %v",
				workerID, c.config.Topic, attempt+1, c.config.MaxRetries+1, err)
		}

		// Add to recent errors (keep only last 10)
		stats.Errors = append(stats.Errors, fmt.Sprintf("Worker %d: %v", workerID, err))
		if len(stats.Errors) > 10 {
			stats.Errors = stats.Errors[1:]
		}

		// If max retries reached, send to DLQ
		if attempt >= c.config.MaxRetries {
			if c.config.EnableDeadLetterQueue && c.dlqProducer != nil {
				dlqErr := c.sendToDeadLetterQueue(ctx, message, lastErr)
				if dlqErr != nil {
					log.Printf("Failed to send message to dead letter queue: %v", dlqErr)
				} else {
					stats.MessagesSentToDLQ++
				}
			}
			break
		}

		// Wait before retry
		stats.MessagesRetried++
		if c.config.RetryBackoff > 0 {
			select {
			case <-time.After(c.config.RetryBackoff):
				// Continue with retry
			case <-c.stopChan:
				return
			case <-ctx.Done():
				return
			}
		}
	}

	// Commit the message even if processing failed to avoid reprocessing
	// (it should be in DLQ if enabled)
	if c.config.AutoCommit {
		if commitErr := c.reader.CommitMessages(ctx, *kafkaMsg); commitErr != nil {
			log.Printf("Failed to commit failed message: %v", commitErr)
		}
	}
}

// sendToDeadLetterQueue sends failed messages to the dead letter queue
func (c *Consumer) sendToDeadLetterQueue(ctx context.Context, message *ConsumedMessage, originalError error) error {
	if c.dlqProducer == nil {
		return fmt.Errorf("dead letter queue producer not configured")
	}

	// Create DLQ message with error metadata
	dlqHeaders := make(map[string]string)
	for k, v := range message.Headers {
		dlqHeaders[k] = v
	}

	// Add error metadata
	dlqHeaders["dlq-original-topic"] = c.config.Topic
	dlqHeaders["dlq-original-partition"] = fmt.Sprintf("%d", message.Partition)
	dlqHeaders["dlq-original-offset"] = fmt.Sprintf("%d", message.Offset)
	dlqHeaders["dlq-error-message"] = originalError.Error()
	dlqHeaders["dlq-retry-count"] = fmt.Sprintf("%d", message.RetryCount)
	dlqHeaders["dlq-timestamp"] = time.Now().Format(time.RFC3339)
	dlqHeaders["dlq-original-timestamp"] = message.Time.Format(time.RFC3339)
	dlqHeaders["dlq-consumer-group"] = c.config.GroupID

	dlqMessage := Message{
		Key:       message.Key,
		Value:     message.Value,
		Headers:   dlqHeaders,
		Timestamp: time.Now(),
	}

	// Use a shorter timeout for DLQ to avoid blocking
	dlqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_, err := c.dlqProducer.ProduceMessage(dlqCtx, dlqMessage)
	if err != nil {
		return fmt.Errorf("failed to send to dead letter queue: %w", err)
	}

	if c.config.EnableLogging {
		log.Printf("Sent failed message to dead letter queue topic %s", c.config.DeadLetterTopic)
	}

	return nil
}

// ConsumeMessage processes a single message (blocking)
func (c *Consumer) ConsumeMessage(ctx context.Context) (*ConsumedMessage, error) {
	kafkaMsg, err := c.reader.ReadMessage(ctx)
	if err != nil {
		c.manager.UpdateErrorStats(err)
		return nil, err
	}

	// Convert headers to map
	headers := make(map[string]string)
	for _, header := range kafkaMsg.Headers {
		headers[header.Key] = string(header.Value)
	}

	message := &ConsumedMessage{
		Message:             &kafkaMsg,
		ProcessingStartTime: time.Now(),
		RetryCount:          0,
		Headers:             headers,
		Metadata:            make(map[string]interface{}),
	}

	if c.config.EnableMetrics {
		c.manager.UpdateConsumerStats()
	}

	return message, nil
}

// ConsumeJSON is a convenience method for consuming JSON messages
func (c *Consumer) ConsumeJSON(ctx context.Context, target interface{}) error {
	message, err := c.ConsumeMessage(ctx)
	if err != nil {
		return err
	}

	if err := json.Unmarshal(message.Value, target); err != nil {
		return fmt.Errorf("failed to unmarshal JSON: %w", err)
	}

	// Commit the message if auto-commit is enabled
	if c.config.AutoCommit {
		if commitErr := c.reader.CommitMessages(ctx, *message.Message); commitErr != nil {
			log.Printf("Failed to commit message: %v", commitErr)
		}
	}

	return nil
}

// Commit manually commits the given messages
func (c *Consumer) Commit(ctx context.Context, messages ...kafka.Message) error {
	return c.reader.CommitMessages(ctx, messages...)
}

// GetStats returns consumer-specific statistics
func (c *Consumer) GetStats() map[string]interface{} {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return map[string]interface{}{
		"topic":               c.config.Topic,
		"group_id":            c.config.GroupID,
		"running":             c.running,
		"dead_letter_queue":   c.config.EnableDeadLetterQueue,
		"dead_letter_topic":   c.config.DeadLetterTopic,
		"max_retries":         c.config.MaxRetries,
		"retry_backoff":       c.config.RetryBackoff.String(),
		"max_processing_time": c.config.MaxProcessingTime.String(),
		"worker_count":        c.config.WorkerCount,
		"auto_commit":         c.config.AutoCommit,
		"commit_interval":     c.config.CommitInterval.String(),
		"metrics_enabled":     c.config.EnableMetrics,
		"logging_enabled":     c.config.EnableLogging,
	}
}

// IsRunning returns whether the consumer is currently running
func (c *Consumer) IsRunning() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.running
}

// Close closes the consumer and releases resources
func (c *Consumer) Close() error {
	// Stop processing if running
	if c.IsRunning() {
		if err := c.Stop(); err != nil {
			return err
		}
	}

	// Close DLQ producer if exists
	if c.dlqProducer != nil {
		if err := c.dlqProducer.Close(); err != nil {
			return fmt.Errorf("failed to close dead letter queue producer: %w", err)
		}
	}

	// Note: We don't close the reader here as it's managed by the Manager
	// The Manager will close all readers when it's closed
	return nil
}

// SetOffset sets the consumer's offset for the topic
func (c *Consumer) SetOffset(offset int64) error {
	return c.reader.SetOffset(offset)
}

// GetOffset returns the current offset for the consumer
func (c *Consumer) GetOffset() (int64, error) {
	stats := c.reader.Stats()
	if len(stats.Partition) > 0 {
		// Return the offset of the first partition (simplified)
		// stats.Partition is a map[int]rune where values are offsets (rune is int32)
		for _, offset := range stats.Partition {
			return int64(offset), nil
		}
	}
	return 0, fmt.Errorf("no partition stats available")
}
