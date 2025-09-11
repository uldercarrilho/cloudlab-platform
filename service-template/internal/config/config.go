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
	Server  ServerConfig  `mapstructure:"server"`
	Log     LogConfig     `mapstructure:"log"`
	GRPC    GrpcConfig    `mapstructure:"grpc"`
	API     APIConfig     `mapstructure:"api"`
	GraphQL GraphQLConfig `mapstructure:"graphql"`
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
	v.SetDefault("grpc.port", 9090)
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
