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
	Server ServerConfig `mapstructure:"server"`
	Log    LogConfig    `mapstructure:"log"`
	GRPC   GrpcConfig   `mapstructure:"grpc"`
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
