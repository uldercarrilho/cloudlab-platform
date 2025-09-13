package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// Producer wraps kafka.Writer with additional functionality
type Producer struct {
	writer    *kafka.Writer
	manager   *Manager
	topic     string
	dlqWriter *kafka.Writer // Dead Letter Queue writer
	config    *ProducerConfig
}

// ProducerConfig holds producer-specific configuration
type ProducerConfig struct {
	Topic                 string
	EnableDeadLetterQueue bool
	DeadLetterTopic       string
	MaxRetries            int
	RetryBackoff          time.Duration
	EnableMetrics         bool
	EnableLogging         bool
}

// Message represents a message to be produced to Kafka
type Message struct {
	Key       []byte                 `json:"key,omitempty"`
	Value     []byte                 `json:"value"`
	Headers   map[string]string      `json:"headers,omitempty"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
	Timestamp time.Time              `json:"timestamp,omitempty"`
}

// BatchMessage represents multiple messages for batch production
type BatchMessage struct {
	Messages []Message              `json:"messages"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
}

// ProduceResult represents the result of a produce operation
type ProduceResult struct {
	Topic     string            `json:"topic"`
	Partition int               `json:"partition"`
	Offset    int64             `json:"offset"`
	Key       []byte            `json:"key,omitempty"`
	Value     []byte            `json:"value"`
	Headers   map[string]string `json:"headers,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
	Duration  time.Duration     `json:"duration"`
	Retries   int               `json:"retries"`
	Success   bool              `json:"success"`
	Error     string            `json:"error,omitempty"`
}

// NewProducer creates a new producer instance
func NewProducer(manager *Manager, config *ProducerConfig) (*Producer, error) {
	if !manager.IsEnabled() {
		return nil, fmt.Errorf("Kafka is disabled")
	}

	writer, err := manager.GetProducer(config.Topic)
	if err != nil {
		return nil, fmt.Errorf("failed to get producer for topic %s: %w", config.Topic, err)
	}

	producer := &Producer{
		writer:  writer,
		manager: manager,
		topic:   config.Topic,
		config:  config,
	}

	// Setup dead letter queue if enabled
	if config.EnableDeadLetterQueue && config.DeadLetterTopic != "" {
		dlqWriter, err := manager.GetProducer(config.DeadLetterTopic)
		if err != nil {
			log.Printf("Warning: failed to create dead letter queue producer for %s: %v", config.DeadLetterTopic, err)
		} else {
			producer.dlqWriter = dlqWriter
		}
	}

	return producer, nil
}

// ProduceMessage sends a single message to the topic
func (p *Producer) ProduceMessage(ctx context.Context, message Message) (*ProduceResult, error) {
	startTime := time.Now()
	retries := 0

	// Set timestamp if not provided
	if message.Timestamp.IsZero() {
		message.Timestamp = startTime
	}

	// Convert headers to kafka format
	var kafkaHeaders []kafka.Header
	for key, value := range message.Headers {
		kafkaHeaders = append(kafkaHeaders, kafka.Header{
			Key:   key,
			Value: []byte(value),
		})
	}

	// Create kafka message
	kafkaMsg := kafka.Message{
		Key:     message.Key,
		Value:   message.Value,
		Headers: kafkaHeaders,
		Time:    message.Timestamp,
	}

	// Retry logic
	for retries <= p.config.MaxRetries {
		err := p.writer.WriteMessages(ctx, kafkaMsg)

		if err == nil {
			// Success
			duration := time.Since(startTime)

			if p.config.EnableMetrics {
				p.manager.UpdateProducerStats()
			}

			if p.config.EnableLogging {
				log.Printf("Successfully produced message to topic %s (retries: %d, duration: %v)",
					p.topic, retries, duration)
			}

			return &ProduceResult{
				Topic:     p.topic,
				Partition: -1, // Will be filled by Kafka
				Offset:    -1, // Will be filled by Kafka
				Key:       message.Key,
				Value:     message.Value,
				Headers:   message.Headers,
				Timestamp: message.Timestamp,
				Duration:  duration,
				Retries:   retries,
				Success:   true,
			}, nil
		}

		// Handle error
		p.manager.UpdateErrorStats(err)

		if p.config.EnableLogging {
			log.Printf("Failed to produce message to topic %s (attempt %d/%d): %v",
				p.topic, retries+1, p.config.MaxRetries+1, err)
		}

		// Check if we should retry
		if retries >= p.config.MaxRetries {
			// Send to dead letter queue if enabled
			if p.config.EnableDeadLetterQueue && p.dlqWriter != nil {
				dlqErr := p.sendToDeadLetterQueue(ctx, message, err, retries)
				if dlqErr != nil {
					log.Printf("Failed to send message to dead letter queue: %v", dlqErr)
				}
			}

			return &ProduceResult{
				Topic:     p.topic,
				Key:       message.Key,
				Value:     message.Value,
				Headers:   message.Headers,
				Timestamp: message.Timestamp,
				Duration:  time.Since(startTime),
				Retries:   retries,
				Success:   false,
				Error:     err.Error(),
			}, fmt.Errorf("failed to produce message after %d retries: %w", retries, err)
		}

		// Wait before retry
		if p.config.RetryBackoff > 0 {
			select {
			case <-ctx.Done():
				return &ProduceResult{
					Topic:     p.topic,
					Key:       message.Key,
					Value:     message.Value,
					Headers:   message.Headers,
					Timestamp: message.Timestamp,
					Duration:  time.Since(startTime),
					Retries:   retries,
					Success:   false,
					Error:     "context cancelled",
				}, ctx.Err()
			case <-time.After(p.config.RetryBackoff):
				// Continue with retry
			}
		}

		retries++
	}

	return nil, fmt.Errorf("unexpected end of retry loop")
}

// ProduceBatch sends multiple messages in a batch
func (p *Producer) ProduceBatch(ctx context.Context, batch BatchMessage) ([]ProduceResult, error) {
	startTime := time.Now()
	results := make([]ProduceResult, len(batch.Messages))

	// Convert messages to kafka format
	var kafkaMessages []kafka.Message
	for i, message := range batch.Messages {
		// Set timestamp if not provided
		if message.Timestamp.IsZero() {
			message.Timestamp = startTime
		}

		// Convert headers to kafka format
		var kafkaHeaders []kafka.Header
		for key, value := range message.Headers {
			kafkaHeaders = append(kafkaHeaders, kafka.Header{
				Key:   key,
				Value: []byte(value),
			})
		}

		kafkaMsg := kafka.Message{
			Key:     message.Key,
			Value:   message.Value,
			Headers: kafkaHeaders,
			Time:    message.Timestamp,
		}

		kafkaMessages = append(kafkaMessages, kafkaMsg)

		// Initialize result
		results[i] = ProduceResult{
			Topic:     p.topic,
			Key:       message.Key,
			Value:     message.Value,
			Headers:   message.Headers,
			Timestamp: message.Timestamp,
		}
	}

	// Write batch
	err := p.writer.WriteMessages(ctx, kafkaMessages...)
	duration := time.Since(startTime)

	if err == nil {
		// Success - update all results
		if p.config.EnableMetrics {
			for range batch.Messages {
				p.manager.UpdateProducerStats()
			}
		}

		if p.config.EnableLogging {
			log.Printf("Successfully produced batch of %d messages to topic %s (duration: %v)",
				len(batch.Messages), p.topic, duration)
		}

		for i := range results {
			results[i].Duration = duration
			results[i].Success = true
		}

		return results, nil
	}

	// Handle batch failure
	p.manager.UpdateErrorStats(err)

	if p.config.EnableLogging {
		log.Printf("Failed to produce batch of %d messages to topic %s: %v",
			len(batch.Messages), p.topic, err)
	}

	// Send failed messages to dead letter queue if enabled
	if p.config.EnableDeadLetterQueue && p.dlqWriter != nil {
		for _, message := range batch.Messages {
			dlqErr := p.sendToDeadLetterQueue(ctx, message, err, 0)
			if dlqErr != nil {
				log.Printf("Failed to send batch message to dead letter queue: %v", dlqErr)
			}
		}
	}

	// Update all results with failure
	for i := range results {
		results[i].Duration = duration
		results[i].Success = false
		results[i].Error = err.Error()
	}

	return results, fmt.Errorf("failed to produce batch: %w", err)
}

// ProduceJSON is a convenience method for producing JSON messages
func (p *Producer) ProduceJSON(ctx context.Context, key string, data interface{}) (*ProduceResult, error) {
	value, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal JSON: %w", err)
	}

	message := Message{
		Key:   []byte(key),
		Value: value,
		Headers: map[string]string{
			"content-type": "application/json",
		},
	}

	return p.ProduceMessage(ctx, message)
}

// ProduceJSONBatch is a convenience method for producing multiple JSON messages
func (p *Producer) ProduceJSONBatch(ctx context.Context, items []interface{}) ([]ProduceResult, error) {
	messages := make([]Message, len(items))

	for i, item := range items {
		value, err := json.Marshal(item)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal JSON for item %d: %w", i, err)
		}

		messages[i] = Message{
			Value: value,
			Headers: map[string]string{
				"content-type": "application/json",
			},
		}
	}

	batch := BatchMessage{
		Messages: messages,
	}

	return p.ProduceBatch(ctx, batch)
}

// sendToDeadLetterQueue sends failed messages to the dead letter queue
func (p *Producer) sendToDeadLetterQueue(ctx context.Context, original Message, originalError error, retries int) error {
	if p.dlqWriter == nil {
		return fmt.Errorf("dead letter queue writer not configured")
	}

	// Create DLQ message with error metadata
	dlqHeaders := make(map[string]string)
	for k, v := range original.Headers {
		dlqHeaders[k] = v
	}

	// Add error metadata
	dlqHeaders["dlq-original-topic"] = p.topic
	dlqHeaders["dlq-error-message"] = originalError.Error()
	dlqHeaders["dlq-retry-count"] = fmt.Sprintf("%d", retries)
	dlqHeaders["dlq-timestamp"] = time.Now().Format(time.RFC3339)
	dlqHeaders["dlq-original-timestamp"] = original.Timestamp.Format(time.RFC3339)

	// Convert headers to kafka format
	var kafkaHeaders []kafka.Header
	for key, value := range dlqHeaders {
		kafkaHeaders = append(kafkaHeaders, kafka.Header{
			Key:   key,
			Value: []byte(value),
		})
	}

	dlqMessage := kafka.Message{
		Key:     original.Key,
		Value:   original.Value,
		Headers: kafkaHeaders,
		Time:    time.Now(),
	}

	// Use a shorter timeout for DLQ to avoid blocking
	dlqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	err := p.dlqWriter.WriteMessages(dlqCtx, dlqMessage)
	if err != nil {
		return fmt.Errorf("failed to write to dead letter queue: %w", err)
	}

	if p.config.EnableLogging {
		log.Printf("Sent failed message to dead letter queue topic %s", p.config.DeadLetterTopic)
	}

	return nil
}

// GetStats returns producer-specific statistics
func (p *Producer) GetStats() map[string]interface{} {
	return map[string]interface{}{
		"topic":             p.topic,
		"dead_letter_queue": p.config.EnableDeadLetterQueue,
		"dead_letter_topic": p.config.DeadLetterTopic,
		"max_retries":       p.config.MaxRetries,
		"retry_backoff":     p.config.RetryBackoff.String(),
		"metrics_enabled":   p.config.EnableMetrics,
		"logging_enabled":   p.config.EnableLogging,
	}
}

// Close closes the producer and releases resources
func (p *Producer) Close() error {
	// Note: We don't close the writer here as it's managed by the Manager
	// The Manager will close all writers when it's closed
	return nil
}
