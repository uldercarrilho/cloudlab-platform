package config

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/fsnotify/fsnotify"
	"github.com/spf13/viper"
	"github.com/subosito/gotenv"
)

type Config struct {
	Server        ServerConfig        `mapstructure:"server"`
	Log           LogConfig           `mapstructure:"log"`
	GRPC          GrpcConfig          `mapstructure:"grpc"`
	API           APIConfig           `mapstructure:"api"`
	GraphQL       GraphQLConfig       `mapstructure:"graphql"`
	Database      DatabaseConfig      `mapstructure:"database"`
	Kafka         KafkaConfig         `mapstructure:"kafka"`
	Saga          SagaConfig          `mapstructure:"saga"`
	Observability ObservabilityConfig `mapstructure:"observability"`
}

type ServerConfig struct {
	Port  int  `mapstructure:"port"`
	Debug bool `mapstructure:"debug"`
}

type LogConfig struct {
	Level string `mapstructure:"level"`
}

type GrpcConfig struct {
	Enabled        bool           `mapstructure:"enabled"`
	Port           int            `mapstructure:"port"`
	Reflection     bool           `mapstructure:"reflection"`
	MaxRecvMsgSize int            `mapstructure:"max_recv_msg_size"`
	MaxSendMsgSize int            `mapstructure:"max_send_msg_size"`
	Auth           GrpcAuthConfig `mapstructure:"auth"`
}

type GrpcAuthConfig struct {
	Enabled bool   `mapstructure:"enabled"`
	Header  string `mapstructure:"header"`
}

type APIConfig struct {
	Versioning    APIVersioningConfig    `mapstructure:"versioning"`
	Validation    APIValidationConfig    `mapstructure:"validation"`
	Serialization APISerializationConfig `mapstructure:"serialization"`
}

type APIVersioningConfig struct {
	Enabled             bool     `mapstructure:"enabled"`
	DefaultVersion      string   `mapstructure:"default_version"`
	SupportedVersions   []string `mapstructure:"supported_versions"`
	DeprecationWarnings bool     `mapstructure:"deprecation_warnings"`
}

type APIValidationConfig struct {
	Enabled          bool `mapstructure:"enabled"`
	StrictMode       bool `mapstructure:"strict_mode"`
	CustomValidators bool `mapstructure:"custom_validators"`
	ErrorDetails     bool `mapstructure:"error_details"`
}

type APISerializationConfig struct {
	Enabled         bool   `mapstructure:"enabled"`
	PrettyPrint     bool   `mapstructure:"pretty_print"`
	IncludeMetadata bool   `mapstructure:"include_metadata"`
	TimestampFormat string `mapstructure:"timestamp_format"`
}

type GraphQLConfig struct {
	Enabled       bool                       `mapstructure:"enabled"`
	Path          string                     `mapstructure:"path"`
	Playground    GraphQLPlaygroundConfig    `mapstructure:"playground"`
	Introspection bool                       `mapstructure:"introspection"`
	Complexity    GraphQLComplexityConfig    `mapstructure:"complexity"`
	Subscriptions GraphQLSubscriptionsConfig `mapstructure:"subscriptions"`
}

type GraphQLPlaygroundConfig struct {
	Enabled bool   `mapstructure:"enabled"`
	Path    string `mapstructure:"path"`
}

type GraphQLComplexityConfig struct {
	Enabled     bool `mapstructure:"enabled"`
	MaxDepth    int  `mapstructure:"max_depth"`
	MaxCost     int  `mapstructure:"max_cost"`
	DefaultCost int  `mapstructure:"default_cost"`
}

type GraphQLSubscriptionsConfig struct {
	Enabled bool   `mapstructure:"enabled"`
	Path    string `mapstructure:"path"`
}

type DatabaseConfig struct {
	PostgreSQL    PostgreSQLConfig    `mapstructure:"postgresql"`
	Redis         RedisConfig         `mapstructure:"redis"`
	ClickHouse    ClickHouseConfig    `mapstructure:"clickhouse"`
	Elasticsearch ElasticsearchConfig `mapstructure:"elasticsearch"`
}

type PostgreSQLConfig struct {
	Enabled      bool                     `mapstructure:"enabled"`
	Host         string                   `mapstructure:"host"`
	Port         int                      `mapstructure:"port"`
	Database     string                   `mapstructure:"database"`
	Username     string                   `mapstructure:"username"`
	Password     string                   `mapstructure:"password"`
	SSLMode      string                   `mapstructure:"ssl_mode"`
	MaxConns     int                      `mapstructure:"max_conns"`
	MinConns     int                      `mapstructure:"min_conns"`
	MaxConnLife  string                   `mapstructure:"max_conn_life"`
	MaxConnIdle  string                   `mapstructure:"max_conn_idle"`
	HealthCheck  bool                     `mapstructure:"health_check"`
	QueryTimeout string                   `mapstructure:"query_timeout"`
	Migrations   DatabaseMigrationsConfig `mapstructure:"migrations"`
}

type DatabaseMigrationsConfig struct {
	Enabled   bool   `mapstructure:"enabled"`
	Path      string `mapstructure:"path"`
	Table     string `mapstructure:"table"`
	AutoApply bool   `mapstructure:"auto_apply"`
}

// RedisConfig configures Redis connection settings for caching and sessions
type RedisConfig struct {
	Enabled         bool   `mapstructure:"enabled"`
	Host            string `mapstructure:"host"`
	Port            int    `mapstructure:"port"`
	Password        string `mapstructure:"password"`
	Database        int    `mapstructure:"database"`
	MaxRetries      int    `mapstructure:"max_retries"`
	MinRetryBackoff string `mapstructure:"min_retry_backoff"`
	MaxRetryBackoff string `mapstructure:"max_retry_backoff"`
	DialTimeout     string `mapstructure:"dial_timeout"`
	ReadTimeout     string `mapstructure:"read_timeout"`
	WriteTimeout    string `mapstructure:"write_timeout"`
	PoolSize        int    `mapstructure:"pool_size"`
	MinIdleConns    int    `mapstructure:"min_idle_conns"`
	MaxIdleConns    int    `mapstructure:"max_idle_conns"`
	ConnMaxIdleTime string `mapstructure:"conn_max_idle_time"`
	ConnMaxLifetime string `mapstructure:"conn_max_lifetime"`
	HealthCheck     bool   `mapstructure:"health_check"`
	TLS             bool   `mapstructure:"tls"`
}

// ClickHouseConfig configures ClickHouse connection settings for analytics
type ClickHouseConfig struct {
	Enabled         bool   `mapstructure:"enabled"`
	Host            string `mapstructure:"host"`
	Port            int    `mapstructure:"port"`
	Database        string `mapstructure:"database"`
	Username        string `mapstructure:"username"`
	Password        string `mapstructure:"password"`
	Secure          bool   `mapstructure:"secure"`
	SkipVerify      bool   `mapstructure:"skip_verify"`
	Compression     string `mapstructure:"compression"`
	MaxOpenConns    int    `mapstructure:"max_open_conns"`
	MaxIdleConns    int    `mapstructure:"max_idle_conns"`
	ConnMaxLifetime string `mapstructure:"conn_max_lifetime"`
	DialTimeout     string `mapstructure:"dial_timeout"`
	ReadTimeout     string `mapstructure:"read_timeout"`
	WriteTimeout    string `mapstructure:"write_timeout"`
	QueryTimeout    string `mapstructure:"query_timeout"`
	HealthCheck     bool   `mapstructure:"health_check"`
}

// ElasticsearchConfig configures Elasticsearch connection settings for search
type ElasticsearchConfig struct {
	Enabled         bool     `mapstructure:"enabled"`
	Hosts           []string `mapstructure:"hosts"`
	Username        string   `mapstructure:"username"`
	Password        string   `mapstructure:"password"`
	CloudID         string   `mapstructure:"cloud_id"`
	APIKey          string   `mapstructure:"api_key"`
	Certificate     string   `mapstructure:"certificate"`
	CertificateKey  string   `mapstructure:"certificate_key"`
	CACertificate   string   `mapstructure:"ca_certificate"`
	SkipVerify      bool     `mapstructure:"skip_verify"`
	MaxRetries      int      `mapstructure:"max_retries"`
	RetryBackoff    string   `mapstructure:"retry_backoff"`
	MaxRetryBackoff string   `mapstructure:"max_retry_backoff"`
	Timeout         string   `mapstructure:"timeout"`
	KeepAlive       string   `mapstructure:"keep_alive"`
	MaxIdleConns    int      `mapstructure:"max_idle_conns"`
	HealthCheck     bool     `mapstructure:"health_check"`
	IndexPrefix     string   `mapstructure:"index_prefix"`
	Sniff           bool     `mapstructure:"sniff"`
	Gzip            bool     `mapstructure:"gzip"`
}

type KafkaConfig struct {
	Enabled          bool                  `mapstructure:"enabled"`
	BootstrapServers []string              `mapstructure:"bootstrap_servers"`
	SecurityProtocol string                `mapstructure:"security_protocol"`
	SASLMechanism    string                `mapstructure:"sasl_mechanism"`
	SASLUsername     string                `mapstructure:"sasl_username"`
	SASLPassword     string                `mapstructure:"sasl_password"`
	Producer         KafkaProducerConfig   `mapstructure:"producer"`
	Consumer         KafkaConsumerConfig   `mapstructure:"consumer"`
	Topics           KafkaTopicsConfig     `mapstructure:"topics"`
	DeadLetterQueue  KafkaDeadLetterConfig `mapstructure:"dead_letter_queue"`
	TLS              KafkaTLSConfig        `mapstructure:"tls"`
	Timeout          string                `mapstructure:"timeout"`
	KeepAlive        string                `mapstructure:"keep_alive"`
	RetryBackoff     string                `mapstructure:"retry_backoff"`
	MaxRetryBackoff  string                `mapstructure:"max_retry_backoff"`
	HealthCheck      bool                  `mapstructure:"health_check"`
}

type KafkaProducerConfig struct {
	BatchSize        int    `mapstructure:"batch_size"`
	BatchTimeout     string `mapstructure:"batch_timeout"`
	RequiredAcks     int    `mapstructure:"required_acks"`
	MaxMessageBytes  int    `mapstructure:"max_message_bytes"`
	CompressionType  string `mapstructure:"compression"`
	IdempotentWrites bool   `mapstructure:"idempotent_writes"`
	MaxRetries       int    `mapstructure:"max_retries"`
	RetryBackoff     string `mapstructure:"retry_backoff"`
	WriteTimeout     string `mapstructure:"write_timeout"`
	ReadTimeout      string `mapstructure:"read_timeout"`
}

type KafkaConsumerConfig struct {
	GroupID                string `mapstructure:"group_id"`
	AutoOffsetReset        string `mapstructure:"auto_offset_reset"`
	EnableAutoCommit       bool   `mapstructure:"enable_auto_commit"`
	AutoCommitInterval     string `mapstructure:"auto_commit_interval"`
	SessionTimeout         string `mapstructure:"session_timeout"`
	HeartbeatInterval      string `mapstructure:"heartbeat_interval"`
	FetchMinBytes          int    `mapstructure:"fetch_min_bytes"`
	FetchMaxBytes          int    `mapstructure:"fetch_max_bytes"`
	FetchMaxWait           string `mapstructure:"fetch_max_wait"`
	MaxProcessingTime      string `mapstructure:"max_processing_time"`
	CommitRetries          int    `mapstructure:"commit_retries"`
	PartitionWatchInterval string `mapstructure:"partition_watch_interval"`
}

type KafkaTopicsConfig struct {
	AutoCreate        bool                   `mapstructure:"auto_create"`
	DefaultPartitions int                    `mapstructure:"default_partitions"`
	ReplicationFactor int                    `mapstructure:"replication_factor"`
	RetentionMs       int64                  `mapstructure:"retention_ms"`
	CleanupPolicy     string                 `mapstructure:"cleanup_policy"`
	CompressionType   string                 `mapstructure:"compression_type"`
	Definitions       []KafkaTopicDefinition `mapstructure:"definitions"`
}

type KafkaTopicDefinition struct {
	Name              string            `mapstructure:"name"`
	Partitions        int               `mapstructure:"partitions"`
	ReplicationFactor int               `mapstructure:"replication_factor"`
	Configs           map[string]string `mapstructure:"configs"`
}

type KafkaDeadLetterConfig struct {
	Enabled        bool   `mapstructure:"enabled"`
	TopicSuffix    string `mapstructure:"topic_suffix"`
	MaxRetries     int    `mapstructure:"max_retries"`
	RetryBackoff   string `mapstructure:"retry_backoff"`
	TimeoutBackoff string `mapstructure:"timeout_backoff"`
}

type KafkaTLSConfig struct {
	Enabled        bool   `mapstructure:"enabled"`
	Certificate    string `mapstructure:"certificate"`
	CertificateKey string `mapstructure:"certificate_key"`
	CACertificate  string `mapstructure:"ca_certificate"`
	SkipVerify     bool   `mapstructure:"skip_verify"`
	VerifyHostname bool   `mapstructure:"verify_hostname"`
	MinVersion     string `mapstructure:"min_version"`
	MaxVersion     string `mapstructure:"max_version"`
}

// SagaConfig configures saga coordination and choreography settings
type SagaConfig struct {
	Enabled              bool   `mapstructure:"enabled"`
	EventTimeout         string `mapstructure:"event_timeout"`
	MaxRetries           int    `mapstructure:"max_retries"`
	RetryBackoffInterval string `mapstructure:"retry_backoff_interval"`
	StateStorageTTL      string `mapstructure:"state_storage_ttl"`
	CleanupInterval      string `mapstructure:"cleanup_interval"`
	PersistenceEnabled   bool   `mapstructure:"persistence_enabled"`
	MetricsEnabled       bool   `mapstructure:"metrics_enabled"`
	TracingEnabled       bool   `mapstructure:"tracing_enabled"`
	AuditLogEnabled      bool   `mapstructure:"audit_log_enabled"`
	SagaEventTopic       string `mapstructure:"saga_event_topic"`
	CompensationTopic    string `mapstructure:"compensation_topic"`
	MonitoringTopic      string `mapstructure:"monitoring_topic"`
}

// ObservabilityConfig configures monitoring, metrics, tracing, and profiling
type ObservabilityConfig struct {
	Metrics     MetricsConfig     `mapstructure:"metrics"`
	Tracing     TracingConfig     `mapstructure:"tracing"`
	Logging     LoggingConfig     `mapstructure:"logging"`
	Profiling   ProfilingConfig   `mapstructure:"profiling"`
	HealthCheck HealthCheckConfig `mapstructure:"health_check"`
}

// MetricsConfig configures Prometheus metrics collection
type MetricsConfig struct {
	Enabled       bool              `mapstructure:"enabled"`
	Path          string            `mapstructure:"path"`
	Port          int               `mapstructure:"port"`
	Namespace     string            `mapstructure:"namespace"`
	Subsystem     string            `mapstructure:"subsystem"`
	Labels        map[string]string `mapstructure:"labels"`
	HTTPMetrics   bool              `mapstructure:"http_metrics"`
	DBMetrics     bool              `mapstructure:"db_metrics"`
	KafkaMetrics  bool              `mapstructure:"kafka_metrics"`
	CustomMetrics bool              `mapstructure:"custom_metrics"`
}

// TracingConfig configures distributed tracing with Jaeger
type TracingConfig struct {
	Enabled        bool    `mapstructure:"enabled"`
	ServiceName    string  `mapstructure:"service_name"`
	ServiceVersion string  `mapstructure:"service_version"`
	Environment    string  `mapstructure:"environment"`
	JaegerEndpoint string  `mapstructure:"jaeger_endpoint"`
	SamplingRate   float64 `mapstructure:"sampling_rate"`
	MaxTagLength   int     `mapstructure:"max_tag_length"`
	PropagateB3    bool    `mapstructure:"propagate_b3"`
	HTTPTracing    bool    `mapstructure:"http_tracing"`
	DBTracing      bool    `mapstructure:"db_tracing"`
	KafkaTracing   bool    `mapstructure:"kafka_tracing"`
}

// LoggingConfig configures enhanced structured logging
type LoggingConfig struct {
	CorrelationID   bool   `mapstructure:"correlation_id"`
	RequestLogging  bool   `mapstructure:"request_logging"`
	ResponseLogging bool   `mapstructure:"response_logging"`
	ErrorLogging    bool   `mapstructure:"error_logging"`
	PerformanceLog  bool   `mapstructure:"performance_log"`
	SlowQueryLog    bool   `mapstructure:"slow_query_log"`
	SlowQueryMs     int    `mapstructure:"slow_query_ms"`
	LogFormat       string `mapstructure:"log_format"` // json, text
	LogOutput       string `mapstructure:"log_output"` // stdout, file, both
	LogFile         string `mapstructure:"log_file"`
}

// ProfilingConfig configures performance profiling with pprof
type ProfilingConfig struct {
	Enabled          bool   `mapstructure:"enabled"`
	Path             string `mapstructure:"path"`
	Port             int    `mapstructure:"port"`
	CPUProfile       bool   `mapstructure:"cpu_profile"`
	MemProfile       bool   `mapstructure:"mem_profile"`
	GoroutineProfile bool   `mapstructure:"goroutine_profile"`
	MutexProfile     bool   `mapstructure:"mutex_profile"`
	BlockProfile     bool   `mapstructure:"block_profile"`
	TracingProfile   bool   `mapstructure:"tracing_profile"`
}

// HealthCheckConfig configures comprehensive health checks
type HealthCheckConfig struct {
	Enabled          bool   `mapstructure:"enabled"`
	Path             string `mapstructure:"path"`
	DetailedResponse bool   `mapstructure:"detailed_response"`
	DatabaseCheck    bool   `mapstructure:"database_check"`
	RedisCheck       bool   `mapstructure:"redis_check"`
	ClickHouseCheck  bool   `mapstructure:"clickhouse_check"`
	KafkaCheck       bool   `mapstructure:"kafka_check"`
	DiskSpaceCheck   bool   `mapstructure:"disk_space_check"`
	MemoryCheck      bool   `mapstructure:"memory_check"`
}

// Manager provides access to the current configuration and supports hot-reload of non-critical fields.
type Manager struct {
	v           *viper.Viper
	current     atomic.Value // *Config
	mu          sync.Mutex
	subscribers []func(*Config)
}

// NewManager loads configuration from file and environment, applies validation and env expansion,
// and starts watching the config file for changes (if present).
func NewManager() (*Manager, error) {
	// Load .env if present for local development overrides
	_ = gotenv.Load()

	v := viper.New()

	// Config file resolution
	v.SetConfigType("yaml")
	if cfgFile := os.Getenv("SERVICE_CONFIG_FILE"); cfgFile != "" {
		v.SetConfigFile(cfgFile)
	} else {
		v.SetConfigName("config")
		v.AddConfigPath(".")
		v.AddConfigPath("./configs")
		v.AddConfigPath("../configs")
	}

	// Environment overrides
	v.SetEnvPrefix("SERVICE")
	v.AutomaticEnv()
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	_ = v.BindEnv("server.port")
	_ = v.BindEnv("server.debug")
	_ = v.BindEnv("log.level")
	_ = v.BindEnv("grpc.enabled")
	_ = v.BindEnv("grpc.port")
	_ = v.BindEnv("grpc.reflection")
	_ = v.BindEnv("grpc.max_recv_msg_size")
	_ = v.BindEnv("grpc.max_send_msg_size")
	_ = v.BindEnv("grpc.auth.enabled")
	_ = v.BindEnv("grpc.auth.header")
	// API configuration
	_ = v.BindEnv("api.versioning.enabled")
	_ = v.BindEnv("api.versioning.default_version")
	_ = v.BindEnv("api.versioning.supported_versions")
	_ = v.BindEnv("api.versioning.deprecation_warnings")
	_ = v.BindEnv("api.validation.enabled")
	_ = v.BindEnv("api.validation.strict_mode")
	_ = v.BindEnv("api.validation.custom_validators")
	_ = v.BindEnv("api.validation.error_details")
	_ = v.BindEnv("api.serialization.enabled")
	_ = v.BindEnv("api.serialization.pretty_print")
	_ = v.BindEnv("api.serialization.include_metadata")
	_ = v.BindEnv("api.serialization.timestamp_format")
	// GraphQL configuration
	_ = v.BindEnv("graphql.enabled")
	_ = v.BindEnv("graphql.path")
	_ = v.BindEnv("graphql.playground.enabled")
	_ = v.BindEnv("graphql.playground.path")
	_ = v.BindEnv("graphql.introspection")
	_ = v.BindEnv("graphql.complexity.enabled")
	_ = v.BindEnv("graphql.complexity.max_depth")
	_ = v.BindEnv("graphql.complexity.max_cost")
	_ = v.BindEnv("graphql.complexity.default_cost")
	_ = v.BindEnv("graphql.subscriptions.enabled")
	_ = v.BindEnv("graphql.subscriptions.path")
	// Database configuration
	_ = v.BindEnv("database.postgresql.enabled")
	_ = v.BindEnv("database.postgresql.host")
	_ = v.BindEnv("database.postgresql.port")
	_ = v.BindEnv("database.postgresql.database")
	_ = v.BindEnv("database.postgresql.username")
	_ = v.BindEnv("database.postgresql.password")
	_ = v.BindEnv("database.postgresql.ssl_mode")
	_ = v.BindEnv("database.postgresql.max_conns")
	_ = v.BindEnv("database.postgresql.min_conns")
	_ = v.BindEnv("database.postgresql.max_conn_life")
	_ = v.BindEnv("database.postgresql.max_conn_idle")
	_ = v.BindEnv("database.postgresql.health_check")
	_ = v.BindEnv("database.postgresql.query_timeout")
	_ = v.BindEnv("database.postgresql.migrations.enabled")
	_ = v.BindEnv("database.postgresql.migrations.path")
	_ = v.BindEnv("database.postgresql.migrations.table")
	_ = v.BindEnv("database.postgresql.migrations.auto_apply")
	// Redis configuration
	_ = v.BindEnv("database.redis.enabled")
	_ = v.BindEnv("database.redis.host")
	_ = v.BindEnv("database.redis.port")
	_ = v.BindEnv("database.redis.password")
	_ = v.BindEnv("database.redis.database")
	_ = v.BindEnv("database.redis.max_retries")
	_ = v.BindEnv("database.redis.min_retry_backoff")
	_ = v.BindEnv("database.redis.max_retry_backoff")
	_ = v.BindEnv("database.redis.dial_timeout")
	_ = v.BindEnv("database.redis.read_timeout")
	_ = v.BindEnv("database.redis.write_timeout")
	_ = v.BindEnv("database.redis.pool_size")
	_ = v.BindEnv("database.redis.min_idle_conns")
	_ = v.BindEnv("database.redis.max_idle_conns")
	_ = v.BindEnv("database.redis.conn_max_idle_time")
	_ = v.BindEnv("database.redis.conn_max_lifetime")
	_ = v.BindEnv("database.redis.health_check")
	_ = v.BindEnv("database.redis.tls")
	// ClickHouse configuration
	_ = v.BindEnv("database.clickhouse.enabled")
	_ = v.BindEnv("database.clickhouse.host")
	_ = v.BindEnv("database.clickhouse.port")
	_ = v.BindEnv("database.clickhouse.database")
	_ = v.BindEnv("database.clickhouse.username")
	_ = v.BindEnv("database.clickhouse.password")
	_ = v.BindEnv("database.clickhouse.secure")
	_ = v.BindEnv("database.clickhouse.skip_verify")
	_ = v.BindEnv("database.clickhouse.compression")
	_ = v.BindEnv("database.clickhouse.max_open_conns")
	_ = v.BindEnv("database.clickhouse.max_idle_conns")
	_ = v.BindEnv("database.clickhouse.conn_max_lifetime")
	_ = v.BindEnv("database.clickhouse.dial_timeout")
	_ = v.BindEnv("database.clickhouse.read_timeout")
	_ = v.BindEnv("database.clickhouse.write_timeout")
	_ = v.BindEnv("database.clickhouse.query_timeout")
	_ = v.BindEnv("database.clickhouse.health_check")

	// Elasticsearch environment variable bindings
	_ = v.BindEnv("database.elasticsearch.enabled")
	_ = v.BindEnv("database.elasticsearch.hosts")
	_ = v.BindEnv("database.elasticsearch.username")
	_ = v.BindEnv("database.elasticsearch.password")
	_ = v.BindEnv("database.elasticsearch.cloud_id")
	_ = v.BindEnv("database.elasticsearch.api_key")
	_ = v.BindEnv("database.elasticsearch.certificate")
	_ = v.BindEnv("database.elasticsearch.certificate_key")
	_ = v.BindEnv("database.elasticsearch.ca_certificate")
	_ = v.BindEnv("database.elasticsearch.skip_verify")
	_ = v.BindEnv("database.elasticsearch.max_retries")
	_ = v.BindEnv("database.elasticsearch.retry_backoff")
	_ = v.BindEnv("database.elasticsearch.max_retry_backoff")
	_ = v.BindEnv("database.elasticsearch.timeout")
	_ = v.BindEnv("database.elasticsearch.keep_alive")
	_ = v.BindEnv("database.elasticsearch.max_idle_conns")
	_ = v.BindEnv("database.elasticsearch.health_check")
	_ = v.BindEnv("database.elasticsearch.index_prefix")
	_ = v.BindEnv("database.elasticsearch.sniff")
	_ = v.BindEnv("database.elasticsearch.gzip")

	setDefaults(v)

	// Read file if present (ignore not found)
	_ = v.ReadInConfig()

	cfg, err := unmarshalAndPostProcess(v)
	if err != nil {
		return nil, err
	}

	m := &Manager{v: v}
	m.current.Store(cfg)

	// Enable hot-reload for file-backed configs
	if v.ConfigFileUsed() != "" {
		v.WatchConfig()
		v.OnConfigChange(func(_ fsnotify.Event) {
			if newCfg, err := unmarshalAndPostProcess(v); err == nil {
				m.current.Store(newCfg)
				m.notify(newCfg)
			}
		})
	}

	return m, nil
}

// Current returns the latest configuration snapshot.
func (m *Manager) Current() *Config {
	if v := m.current.Load(); v != nil {
		if cfg, ok := v.(*Config); ok {
			return cfg
		}
	}
	return &Config{}
}

// OnChange subscribes to configuration updates triggered by hot-reload.
func (m *Manager) OnChange(cb func(*Config)) {
	m.mu.Lock()
	m.subscribers = append(m.subscribers, cb)
	m.mu.Unlock()
}

func (m *Manager) notify(cfg *Config) {
	m.mu.Lock()
	subs := append([]func(*Config){}, m.subscribers...)
	m.mu.Unlock()
	for _, s := range subs {
		s(cfg)
	}
}

// Load is a convenience that loads configuration once without hot-reload.
func Load() (*Config, error) {
	m, err := NewManager()
	if err != nil {
		return nil, err
	}
	return m.Current(), nil
}

func setDefaults(v *viper.Viper) {
	v.SetDefault("server.port", 8080)
	v.SetDefault("server.debug", true)
	v.SetDefault("log.level", "info")
	// gRPC defaults
	v.SetDefault("grpc.enabled", false)
	v.SetDefault("grpc.port", 50051)
	v.SetDefault("grpc.reflection", true)
	v.SetDefault("grpc.max_recv_msg_size", 4*1024*1024)
	v.SetDefault("grpc.max_send_msg_size", 4*1024*1024)
	v.SetDefault("grpc.auth.enabled", false)
	v.SetDefault("grpc.auth.header", "authorization")
	// API defaults
	v.SetDefault("api.versioning.enabled", true)
	v.SetDefault("api.versioning.default_version", "v1")
	v.SetDefault("api.versioning.supported_versions", []string{"v1", "v2"})
	v.SetDefault("api.versioning.deprecation_warnings", true)
	v.SetDefault("api.validation.enabled", true)
	v.SetDefault("api.validation.strict_mode", false)
	v.SetDefault("api.validation.custom_validators", true)
	v.SetDefault("api.validation.error_details", true)
	v.SetDefault("api.serialization.enabled", true)
	v.SetDefault("api.serialization.pretty_print", false)
	v.SetDefault("api.serialization.include_metadata", true)
	v.SetDefault("api.serialization.timestamp_format", "2006-01-02T15:04:05Z07:00")
	// GraphQL defaults
	v.SetDefault("graphql.enabled", false)
	v.SetDefault("graphql.path", "/graphql")
	v.SetDefault("graphql.playground.enabled", true)
	v.SetDefault("graphql.playground.path", "/playground")
	v.SetDefault("graphql.introspection", true)
	v.SetDefault("graphql.complexity.enabled", true)
	v.SetDefault("graphql.complexity.max_depth", 10)
	v.SetDefault("graphql.complexity.max_cost", 1000)
	v.SetDefault("graphql.complexity.default_cost", 1)
	v.SetDefault("graphql.subscriptions.enabled", false)
	v.SetDefault("graphql.subscriptions.path", "/subscriptions")
	// Database defaults
	v.SetDefault("database.postgresql.enabled", false)
	v.SetDefault("database.postgresql.host", "localhost")
	v.SetDefault("database.postgresql.port", 5432)
	v.SetDefault("database.postgresql.database", "cloudlab")
	v.SetDefault("database.postgresql.username", "cloudlab")
	v.SetDefault("database.postgresql.password", "development")
	v.SetDefault("database.postgresql.ssl_mode", "disable")
	v.SetDefault("database.postgresql.max_conns", 25)
	v.SetDefault("database.postgresql.min_conns", 5)
	v.SetDefault("database.postgresql.max_conn_life", "1h")
	v.SetDefault("database.postgresql.max_conn_idle", "15m")
	v.SetDefault("database.postgresql.health_check", true)
	v.SetDefault("database.postgresql.query_timeout", "30s")
	v.SetDefault("database.postgresql.migrations.enabled", true)
	v.SetDefault("database.postgresql.migrations.path", "./migrations")
	v.SetDefault("database.postgresql.migrations.table", "schema_migrations")
	v.SetDefault("database.postgresql.migrations.auto_apply", false)
	// Redis defaults
	v.SetDefault("database.redis.enabled", false)
	v.SetDefault("database.redis.host", "localhost")
	v.SetDefault("database.redis.port", 6379)
	v.SetDefault("database.redis.password", "")
	v.SetDefault("database.redis.database", 0)
	v.SetDefault("database.redis.max_retries", 3)
	v.SetDefault("database.redis.min_retry_backoff", "8ms")
	v.SetDefault("database.redis.max_retry_backoff", "512ms")
	v.SetDefault("database.redis.dial_timeout", "5s")
	v.SetDefault("database.redis.read_timeout", "3s")
	v.SetDefault("database.redis.write_timeout", "3s")
	v.SetDefault("database.redis.pool_size", 10)
	v.SetDefault("database.redis.min_idle_conns", 5)
	v.SetDefault("database.redis.max_idle_conns", 10)
	v.SetDefault("database.redis.conn_max_idle_time", "30m")
	v.SetDefault("database.redis.conn_max_lifetime", "1h")
	v.SetDefault("database.redis.health_check", true)
	v.SetDefault("database.redis.tls", false)
	// ClickHouse defaults
	v.SetDefault("database.clickhouse.enabled", false)
	v.SetDefault("database.clickhouse.host", "localhost")
	v.SetDefault("database.clickhouse.port", 8123)
	v.SetDefault("database.clickhouse.database", "default")
	v.SetDefault("database.clickhouse.username", "default")
	v.SetDefault("database.clickhouse.password", "")
	v.SetDefault("database.clickhouse.secure", false)
	v.SetDefault("database.clickhouse.skip_verify", true)
	v.SetDefault("database.clickhouse.compression", "lz4")
	v.SetDefault("database.clickhouse.max_open_conns", 25)
	v.SetDefault("database.clickhouse.max_idle_conns", 5)
	v.SetDefault("database.clickhouse.conn_max_lifetime", "1h")
	v.SetDefault("database.clickhouse.dial_timeout", "10s")
	v.SetDefault("database.clickhouse.read_timeout", "30s")
	v.SetDefault("database.clickhouse.write_timeout", "30s")
	v.SetDefault("database.clickhouse.query_timeout", "60s")
	v.SetDefault("database.clickhouse.health_check", true)

	// Set Elasticsearch defaults
	v.SetDefault("database.elasticsearch.enabled", false)
	v.SetDefault("database.elasticsearch.hosts", []string{"http://localhost:9200"})
	v.SetDefault("database.elasticsearch.username", "")
	v.SetDefault("database.elasticsearch.password", "")
	v.SetDefault("database.elasticsearch.cloud_id", "")
	v.SetDefault("database.elasticsearch.api_key", "")
	v.SetDefault("database.elasticsearch.certificate", "")
	v.SetDefault("database.elasticsearch.certificate_key", "")
	v.SetDefault("database.elasticsearch.ca_certificate", "")
	v.SetDefault("database.elasticsearch.skip_verify", true)
	v.SetDefault("database.elasticsearch.max_retries", 3)
	v.SetDefault("database.elasticsearch.retry_backoff", "100ms")
	v.SetDefault("database.elasticsearch.max_retry_backoff", "30s")
	v.SetDefault("database.elasticsearch.timeout", "30s")
	v.SetDefault("database.elasticsearch.keep_alive", "30s")
	v.SetDefault("database.elasticsearch.max_idle_conns", 10)
	v.SetDefault("database.elasticsearch.health_check", true)
	v.SetDefault("database.elasticsearch.index_prefix", "cloudlab")
	v.SetDefault("database.elasticsearch.sniff", false)
	v.SetDefault("database.elasticsearch.gzip", true)

	// Observability defaults
	// Metrics defaults
	v.SetDefault("observability.metrics.enabled", false)
	v.SetDefault("observability.metrics.path", "/metrics")
	v.SetDefault("observability.metrics.port", 0) // Use same port as main server
	v.SetDefault("observability.metrics.namespace", "cloudlab")
	v.SetDefault("observability.metrics.subsystem", "service")
	v.SetDefault("observability.metrics.labels", map[string]string{})
	v.SetDefault("observability.metrics.http_metrics", true)
	v.SetDefault("observability.metrics.db_metrics", true)
	v.SetDefault("observability.metrics.kafka_metrics", true)
	v.SetDefault("observability.metrics.custom_metrics", true)

	// Tracing defaults
	v.SetDefault("observability.tracing.enabled", false)
	v.SetDefault("observability.tracing.service_name", "cloudlab-service")
	v.SetDefault("observability.tracing.service_version", "1.0.0")
	v.SetDefault("observability.tracing.environment", "development")
	v.SetDefault("observability.tracing.jaeger_endpoint", "http://localhost:14268/api/traces")
	v.SetDefault("observability.tracing.sampling_rate", 0.1)
	v.SetDefault("observability.tracing.max_tag_length", 256)
	v.SetDefault("observability.tracing.propagate_b3", false)
	v.SetDefault("observability.tracing.http_tracing", true)
	v.SetDefault("observability.tracing.db_tracing", true)
	v.SetDefault("observability.tracing.kafka_tracing", true)

	// Logging defaults
	v.SetDefault("observability.logging.correlation_id", true)
	v.SetDefault("observability.logging.request_logging", true)
	v.SetDefault("observability.logging.response_logging", false)
	v.SetDefault("observability.logging.error_logging", true)
	v.SetDefault("observability.logging.performance_log", true)
	v.SetDefault("observability.logging.slow_query_log", true)
	v.SetDefault("observability.logging.slow_query_ms", 500)
	v.SetDefault("observability.logging.log_format", "json")
	v.SetDefault("observability.logging.log_output", "stdout")
	v.SetDefault("observability.logging.log_file", "service.log")

	// Profiling defaults
	v.SetDefault("observability.profiling.enabled", false)
	v.SetDefault("observability.profiling.path", "/debug/pprof")
	v.SetDefault("observability.profiling.port", 0) // Use same port as main server
	v.SetDefault("observability.profiling.cpu_profile", true)
	v.SetDefault("observability.profiling.mem_profile", true)
	v.SetDefault("observability.profiling.goroutine_profile", true)
	v.SetDefault("observability.profiling.mutex_profile", false)
	v.SetDefault("observability.profiling.block_profile", false)
	v.SetDefault("observability.profiling.tracing_profile", false)

	// Health check defaults
	v.SetDefault("observability.health_check.enabled", true)
	v.SetDefault("observability.health_check.path", "/health")
	v.SetDefault("observability.health_check.detailed_response", false)
	v.SetDefault("observability.health_check.database_check", true)
	v.SetDefault("observability.health_check.redis_check", true)
	v.SetDefault("observability.health_check.clickhouse_check", true)
	v.SetDefault("observability.health_check.kafka_check", true)
	v.SetDefault("observability.health_check.disk_space_check", false)
	v.SetDefault("observability.health_check.memory_check", false)
}

func unmarshalAndPostProcess(v *viper.Viper) (*Config, error) {
	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}
	// Expand ${ENV} style placeholders in all string fields
	resolveEnvReferences(&cfg)
	// Normalize and validate
	cfg.Log.Level = strings.ToLower(cfg.Log.Level)
	if err := validateConfig(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

var allowedLogLevels = map[string]struct{}{"debug": {}, "info": {}, "warn": {}, "error": {}}

func validateConfig(cfg *Config) error {
	if cfg.Server.Port <= 0 || cfg.Server.Port > 65535 {
		return errors.New("server.port must be between 1 and 65535")
	}
	if _, ok := allowedLogLevels[cfg.Log.Level]; !ok {
		return errors.New("log.level must be one of: debug, info, warn, error")
	}
	if cfg.GRPC.Enabled {
		if cfg.GRPC.Port <= 0 || cfg.GRPC.Port > 65535 {
			return errors.New("grpc.port must be between 1 and 65535")
		}
		if cfg.GRPC.MaxRecvMsgSize <= 0 {
			return errors.New("grpc.max_recv_msg_size must be positive")
		}
		if cfg.GRPC.MaxSendMsgSize <= 0 {
			return errors.New("grpc.max_send_msg_size must be positive")
		}
		if cfg.GRPC.Auth.Enabled && strings.TrimSpace(cfg.GRPC.Auth.Header) == "" {
			return errors.New("grpc.auth.header must not be empty")
		}
	}

	// Validate API configuration
	if cfg.API.Versioning.Enabled {
		if strings.TrimSpace(cfg.API.Versioning.DefaultVersion) == "" {
			return errors.New("api.versioning.default_version must not be empty")
		}
		if len(cfg.API.Versioning.SupportedVersions) == 0 {
			return errors.New("api.versioning.supported_versions must not be empty")
		}
		// Check if default version is in supported versions
		defaultInSupported := false
		for _, version := range cfg.API.Versioning.SupportedVersions {
			if version == cfg.API.Versioning.DefaultVersion {
				defaultInSupported = true
				break
			}
		}
		if !defaultInSupported {
			return errors.New("api.versioning.default_version must be in supported_versions")
		}
	}

	// Validate GraphQL configuration
	if cfg.GraphQL.Enabled {
		if strings.TrimSpace(cfg.GraphQL.Path) == "" {
			return errors.New("graphql.path must not be empty")
		}
		if cfg.GraphQL.Complexity.Enabled {
			if cfg.GraphQL.Complexity.MaxDepth <= 0 {
				return errors.New("graphql.complexity.max_depth must be positive")
			}
			if cfg.GraphQL.Complexity.MaxCost <= 0 {
				return errors.New("graphql.complexity.max_cost must be positive")
			}
			if cfg.GraphQL.Complexity.DefaultCost < 0 {
				return errors.New("graphql.complexity.default_cost must be non-negative")
			}
		}
		if cfg.GraphQL.Playground.Enabled && strings.TrimSpace(cfg.GraphQL.Playground.Path) == "" {
			return errors.New("graphql.playground.path must not be empty when playground is enabled")
		}
		if cfg.GraphQL.Subscriptions.Enabled && strings.TrimSpace(cfg.GraphQL.Subscriptions.Path) == "" {
			return errors.New("graphql.subscriptions.path must not be empty when subscriptions are enabled")
		}
	}

	// Validate Database configuration
	if cfg.Database.PostgreSQL.Enabled {
		if strings.TrimSpace(cfg.Database.PostgreSQL.Host) == "" {
			return errors.New("database.postgresql.host must not be empty when PostgreSQL is enabled")
		}
		if cfg.Database.PostgreSQL.Port <= 0 || cfg.Database.PostgreSQL.Port > 65535 {
			return errors.New("database.postgresql.port must be between 1 and 65535")
		}
		if strings.TrimSpace(cfg.Database.PostgreSQL.Database) == "" {
			return errors.New("database.postgresql.database must not be empty when PostgreSQL is enabled")
		}
		if strings.TrimSpace(cfg.Database.PostgreSQL.Username) == "" {
			return errors.New("database.postgresql.username must not be empty when PostgreSQL is enabled")
		}
		if cfg.Database.PostgreSQL.MaxConns <= 0 {
			return errors.New("database.postgresql.max_conns must be positive")
		}
		if cfg.Database.PostgreSQL.MinConns < 0 {
			return errors.New("database.postgresql.min_conns must be non-negative")
		}
		if cfg.Database.PostgreSQL.MinConns > cfg.Database.PostgreSQL.MaxConns {
			return errors.New("database.postgresql.min_conns must not exceed max_conns")
		}
		validSSLModes := map[string]struct{}{
			"disable": {}, "allow": {}, "prefer": {}, "require": {}, "verify-ca": {}, "verify-full": {},
		}
		if _, ok := validSSLModes[cfg.Database.PostgreSQL.SSLMode]; !ok {
			return errors.New("database.postgresql.ssl_mode must be one of: disable, allow, prefer, require, verify-ca, verify-full")
		}
		if cfg.Database.PostgreSQL.Migrations.Enabled {
			if strings.TrimSpace(cfg.Database.PostgreSQL.Migrations.Path) == "" {
				return errors.New("database.postgresql.migrations.path must not be empty when migrations are enabled")
			}
			if strings.TrimSpace(cfg.Database.PostgreSQL.Migrations.Table) == "" {
				return errors.New("database.postgresql.migrations.table must not be empty when migrations are enabled")
			}
		}
	}

	// Validate ClickHouse configuration
	if cfg.Database.ClickHouse.Enabled {
		if strings.TrimSpace(cfg.Database.ClickHouse.Host) == "" {
			return errors.New("database.clickhouse.host must not be empty when ClickHouse is enabled")
		}
		if cfg.Database.ClickHouse.Port <= 0 || cfg.Database.ClickHouse.Port > 65535 {
			return errors.New("database.clickhouse.port must be between 1 and 65535")
		}
		if strings.TrimSpace(cfg.Database.ClickHouse.Database) == "" {
			return errors.New("database.clickhouse.database must not be empty when ClickHouse is enabled")
		}
		if strings.TrimSpace(cfg.Database.ClickHouse.Username) == "" {
			return errors.New("database.clickhouse.username must not be empty when ClickHouse is enabled")
		}
		if cfg.Database.ClickHouse.MaxOpenConns <= 0 {
			return errors.New("database.clickhouse.max_open_conns must be positive")
		}
		if cfg.Database.ClickHouse.MaxIdleConns < 0 {
			return errors.New("database.clickhouse.max_idle_conns must be non-negative")
		}
		if cfg.Database.ClickHouse.MaxIdleConns > cfg.Database.ClickHouse.MaxOpenConns {
			return errors.New("database.clickhouse.max_idle_conns must not exceed max_open_conns")
		}
		validCompressions := map[string]struct{}{
			"none": {}, "lz4": {}, "zstd": {}, "gzip": {}, "deflate": {}, "br": {},
		}
		if _, ok := validCompressions[cfg.Database.ClickHouse.Compression]; !ok {
			return errors.New("database.clickhouse.compression must be one of: none, lz4, zstd, gzip, deflate, br")
		}
	}

	// Validate Elasticsearch configuration
	if cfg.Database.Elasticsearch.Enabled {
		if len(cfg.Database.Elasticsearch.Hosts) == 0 {
			return errors.New("database.elasticsearch.hosts must not be empty when Elasticsearch is enabled")
		}
		for i, host := range cfg.Database.Elasticsearch.Hosts {
			if strings.TrimSpace(host) == "" {
				return fmt.Errorf("database.elasticsearch.hosts[%d] must not be empty", i)
			}
		}
		if cfg.Database.Elasticsearch.MaxRetries < 0 {
			return errors.New("database.elasticsearch.max_retries must be non-negative")
		}
		if cfg.Database.Elasticsearch.MaxIdleConns < 0 {
			return errors.New("database.elasticsearch.max_idle_conns must be non-negative")
		}
		if strings.TrimSpace(cfg.Database.Elasticsearch.IndexPrefix) == "" {
			return errors.New("database.elasticsearch.index_prefix must not be empty when Elasticsearch is enabled")
		}
	}

	// Validate Kafka configuration
	if cfg.Kafka.Enabled {
		if len(cfg.Kafka.BootstrapServers) == 0 {
			return errors.New("kafka.bootstrap_servers must not be empty when Kafka is enabled")
		}
		for _, server := range cfg.Kafka.BootstrapServers {
			if strings.TrimSpace(server) == "" {
				return errors.New("kafka.bootstrap_servers entries must not be empty")
			}
		}

		// Validate security protocol
		validSecurityProtocols := map[string]struct{}{
			"PLAINTEXT": {}, "SSL": {}, "SASL_PLAINTEXT": {}, "SASL_SSL": {},
		}
		if cfg.Kafka.SecurityProtocol != "" {
			if _, ok := validSecurityProtocols[cfg.Kafka.SecurityProtocol]; !ok {
				return errors.New("kafka.security_protocol must be one of: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL")
			}
		}

		// Validate SASL mechanism
		if cfg.Kafka.SASLMechanism != "" {
			validSASLMechanisms := map[string]struct{}{
				"PLAIN": {}, "SCRAM-SHA-256": {}, "SCRAM-SHA-512": {}, "GSSAPI": {},
			}
			if _, ok := validSASLMechanisms[cfg.Kafka.SASLMechanism]; !ok {
				return errors.New("kafka.sasl_mechanism must be one of: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, GSSAPI")
			}
		}

		// Validate producer configuration
		if cfg.Kafka.Producer.BatchSize < 0 {
			return errors.New("kafka.producer.batch_size must be non-negative")
		}
		if cfg.Kafka.Producer.RequiredAcks < -1 || cfg.Kafka.Producer.RequiredAcks > 1 {
			return errors.New("kafka.producer.required_acks must be -1, 0, or 1")
		}
		if cfg.Kafka.Producer.MaxMessageBytes <= 0 {
			return errors.New("kafka.producer.max_message_bytes must be positive")
		}
		if cfg.Kafka.Producer.CompressionType != "" {
			validCompressionTypes := map[string]struct{}{
				"none": {}, "gzip": {}, "snappy": {}, "lz4": {}, "zstd": {},
			}
			if _, ok := validCompressionTypes[cfg.Kafka.Producer.CompressionType]; !ok {
				return errors.New("kafka.producer.compression must be one of: none, gzip, snappy, lz4, zstd")
			}
		}
		if cfg.Kafka.Producer.MaxRetries < 0 {
			return errors.New("kafka.producer.max_retries must be non-negative")
		}

		// Validate consumer configuration
		if strings.TrimSpace(cfg.Kafka.Consumer.GroupID) == "" {
			return errors.New("kafka.consumer.group_id must not be empty when Kafka is enabled")
		}
		if cfg.Kafka.Consumer.AutoOffsetReset != "" {
			validOffsetResets := map[string]struct{}{
				"earliest": {}, "latest": {}, "none": {},
			}
			if _, ok := validOffsetResets[cfg.Kafka.Consumer.AutoOffsetReset]; !ok {
				return errors.New("kafka.consumer.auto_offset_reset must be one of: earliest, latest, none")
			}
		}
		if cfg.Kafka.Consumer.FetchMinBytes < 0 {
			return errors.New("kafka.consumer.fetch_min_bytes must be non-negative")
		}
		if cfg.Kafka.Consumer.FetchMaxBytes <= 0 {
			return errors.New("kafka.consumer.fetch_max_bytes must be positive")
		}
		if cfg.Kafka.Consumer.CommitRetries < 0 {
			return errors.New("kafka.consumer.commit_retries must be non-negative")
		}

		// Validate topics configuration
		if cfg.Kafka.Topics.DefaultPartitions <= 0 {
			return errors.New("kafka.topics.default_partitions must be positive")
		}
		if cfg.Kafka.Topics.ReplicationFactor <= 0 {
			return errors.New("kafka.topics.replication_factor must be positive")
		}
		if cfg.Kafka.Topics.CleanupPolicy != "" {
			validCleanupPolicies := map[string]struct{}{
				"delete": {}, "compact": {}, "compact,delete": {},
			}
			if _, ok := validCleanupPolicies[cfg.Kafka.Topics.CleanupPolicy]; !ok {
				return errors.New("kafka.topics.cleanup_policy must be one of: delete, compact, compact,delete")
			}
		}

		// Validate topic definitions
		for i, topic := range cfg.Kafka.Topics.Definitions {
			if strings.TrimSpace(topic.Name) == "" {
				return fmt.Errorf("kafka.topics.definitions[%d].name must not be empty", i)
			}
			if topic.Partitions <= 0 {
				return fmt.Errorf("kafka.topics.definitions[%d].partitions must be positive", i)
			}
			if topic.ReplicationFactor <= 0 {
				return fmt.Errorf("kafka.topics.definitions[%d].replication_factor must be positive", i)
			}
		}

		// Validate dead letter queue configuration
		if cfg.Kafka.DeadLetterQueue.Enabled {
			if strings.TrimSpace(cfg.Kafka.DeadLetterQueue.TopicSuffix) == "" {
				return errors.New("kafka.dead_letter_queue.topic_suffix must not be empty when enabled")
			}
			if cfg.Kafka.DeadLetterQueue.MaxRetries < 0 {
				return errors.New("kafka.dead_letter_queue.max_retries must be non-negative")
			}
		}

		// Validate TLS configuration
		if cfg.Kafka.TLS.Enabled {
			if strings.TrimSpace(cfg.Kafka.TLS.Certificate) == "" {
				return errors.New("kafka.tls.certificate must not be empty when TLS is enabled")
			}
			if strings.TrimSpace(cfg.Kafka.TLS.CertificateKey) == "" {
				return errors.New("kafka.tls.certificate_key must not be empty when TLS is enabled")
			}
		}
	}

	// Validate observability configuration
	if cfg.Observability.Metrics.Enabled {
		if cfg.Observability.Metrics.Port < 0 || cfg.Observability.Metrics.Port > 65535 {
			return errors.New("observability.metrics.port must be between 0 and 65535")
		}
		if strings.TrimSpace(cfg.Observability.Metrics.Path) == "" {
			return errors.New("observability.metrics.path must not be empty when metrics are enabled")
		}
		if strings.TrimSpace(cfg.Observability.Metrics.Namespace) == "" {
			return errors.New("observability.metrics.namespace must not be empty when metrics are enabled")
		}
	}

	if cfg.Observability.Tracing.Enabled {
		if cfg.Observability.Tracing.SamplingRate < 0 || cfg.Observability.Tracing.SamplingRate > 1 {
			return errors.New("observability.tracing.sampling_rate must be between 0.0 and 1.0")
		}
		if strings.TrimSpace(cfg.Observability.Tracing.ServiceName) == "" {
			return errors.New("observability.tracing.service_name must not be empty when tracing is enabled")
		}
		if strings.TrimSpace(cfg.Observability.Tracing.JaegerEndpoint) == "" {
			return errors.New("observability.tracing.jaeger_endpoint must not be empty when tracing is enabled")
		}
		if cfg.Observability.Tracing.MaxTagLength <= 0 {
			return errors.New("observability.tracing.max_tag_length must be positive")
		}
	}

	if cfg.Observability.Logging.SlowQueryMs < 0 {
		return errors.New("observability.logging.slow_query_ms must be non-negative")
	}
	validLogFormats := map[string]struct{}{"json": {}, "text": {}}
	if _, ok := validLogFormats[cfg.Observability.Logging.LogFormat]; !ok {
		return errors.New("observability.logging.log_format must be 'json' or 'text'")
	}
	validLogOutputs := map[string]struct{}{"stdout": {}, "file": {}, "both": {}}
	if _, ok := validLogOutputs[cfg.Observability.Logging.LogOutput]; !ok {
		return errors.New("observability.logging.log_output must be 'stdout', 'file', or 'both'")
	}

	if cfg.Observability.Profiling.Enabled {
		if cfg.Observability.Profiling.Port < 0 || cfg.Observability.Profiling.Port > 65535 {
			return errors.New("observability.profiling.port must be between 0 and 65535")
		}
		if strings.TrimSpace(cfg.Observability.Profiling.Path) == "" {
			return errors.New("observability.profiling.path must not be empty when profiling is enabled")
		}
	}

	if cfg.Observability.HealthCheck.Enabled {
		if strings.TrimSpace(cfg.Observability.HealthCheck.Path) == "" {
			return errors.New("observability.health_check.path must not be empty when health checks are enabled")
		}
	}

	return nil
}

// resolveEnvReferences walks all string fields in the provided struct pointer
// and applies os.ExpandEnv to support basic secret resolution like ${SECRET_KEY}.
func resolveEnvReferences(target interface{}) {
	rv := reflect.ValueOf(target)
	if rv.Kind() != reflect.Ptr || rv.IsNil() {
		return
	}
	deref := rv.Elem()
	walkAndExpand(deref)
}

func walkAndExpand(v reflect.Value) {
	switch v.Kind() {
	case reflect.Ptr:
		if !v.IsNil() {
			walkAndExpand(v.Elem())
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			f := v.Field(i)
			if f.CanSet() {
				walkAndExpand(f)
			} else {
				if f.CanAddr() {
					walkAndExpand(f.Addr().Elem())
				}
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			walkAndExpand(v.Index(i))
		}
	case reflect.Map:
		for _, key := range v.MapKeys() {
			val := v.MapIndex(key)
			walkAndExpand(val)
		}
	case reflect.String:
		expanded := os.ExpandEnv(v.String())
		if v.CanSet() {
			v.SetString(expanded)
		}
	default:
		// primitives other than string: no-op
	}
}
