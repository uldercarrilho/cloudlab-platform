package profiling

import (
	"context"
	"fmt"
	"net/http"
	"net/http/pprof"
	"runtime"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/config"
)

// Manager manages performance profiling with pprof endpoints
type Manager struct {
	config config.ProfilingConfig
	logger *logrus.Logger
	server *http.Server
}

// ProfileType represents different types of profiles
type ProfileType string

const (
	ProfileCPU       ProfileType = "cpu"
	ProfileMemory    ProfileType = "heap"
	ProfileGoroutine ProfileType = "goroutine"
	ProfileMutex     ProfileType = "mutex"
	ProfileBlock     ProfileType = "block"
	ProfileTrace     ProfileType = "trace"
)

// NewManager creates a new profiling manager with the given configuration
func NewManager(cfg config.ProfilingConfig, logger *logrus.Logger) (*Manager, error) {
	if !cfg.Enabled {
		logger.Info("Performance profiling disabled")
		return &Manager{config: cfg, logger: logger}, nil
	}

	m := &Manager{
		config: cfg,
		logger: logger,
	}

	// Enable mutex profiling if configured
	if cfg.MutexProfile {
		runtime.SetMutexProfileFraction(1)
		logger.Info("Mutex profiling enabled")
	}

	// Enable block profiling if configured
	if cfg.BlockProfile {
		runtime.SetBlockProfileRate(1)
		logger.Info("Block profiling enabled")
	}

	logger.WithFields(logrus.Fields{
		"path":              cfg.Path,
		"port":              cfg.Port,
		"cpu_profile":       cfg.CPUProfile,
		"mem_profile":       cfg.MemProfile,
		"goroutine_profile": cfg.GoroutineProfile,
		"mutex_profile":     cfg.MutexProfile,
		"block_profile":     cfg.BlockProfile,
		"tracing_profile":   cfg.TracingProfile,
	}).Info("Performance profiling initialized")

	return m, nil
}

// Start starts the profiling server if a separate port is configured
func (m *Manager) Start() error {
	if !m.config.Enabled || m.config.Port == 0 {
		return nil
	}

	mux := http.NewServeMux()
	m.registerHandlers(mux)

	m.server = &http.Server{
		Addr:    ":" + strconv.Itoa(m.config.Port),
		Handler: mux,
	}

	m.logger.WithField("addr", m.server.Addr).Info("Starting profiling server")

	go func() {
		if err := m.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			m.logger.WithError(err).Error("Profiling server failed")
		}
	}()

	return nil
}

// Stop stops the profiling server
func (m *Manager) Stop(ctx context.Context) error {
	if !m.config.Enabled || m.server == nil {
		return nil
	}

	m.logger.Info("Stopping profiling server")
	return m.server.Shutdown(ctx)
}

// GetRoutes returns Gin routes for profiling endpoints (for embedding in main server)
func (m *Manager) GetRoutes() []gin.RouteInfo {
	if !m.config.Enabled {
		return nil
	}

	routes := []gin.RouteInfo{}

	if m.config.CPUProfile {
		routes = append(routes, gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/profile",
			Handler: "pprof.Profile",
		})
	}

	if m.config.MemProfile {
		routes = append(routes, gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/heap",
			Handler: "pprof.Heap",
		})
		routes = append(routes, gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/allocs",
			Handler: "pprof.Allocs",
		})
	}

	if m.config.GoroutineProfile {
		routes = append(routes, gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/goroutine",
			Handler: "pprof.Goroutine",
		})
	}

	if m.config.MutexProfile {
		routes = append(routes, gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/mutex",
			Handler: "pprof.Mutex",
		})
	}

	if m.config.BlockProfile {
		routes = append(routes, gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/block",
			Handler: "pprof.Block",
		})
	}

	if m.config.TracingProfile {
		routes = append(routes, gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/trace",
			Handler: "pprof.Trace",
		})
	}

	// Always include index and cmdline
	routes = append(routes,
		gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/",
			Handler: "pprof.Index",
		},
		gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/cmdline",
			Handler: "pprof.Cmdline",
		},
		gin.RouteInfo{
			Method:  "GET",
			Path:    m.config.Path + "/symbol",
			Handler: "pprof.Symbol",
		},
	)

	return routes
}

// RegisterWithGin registers profiling endpoints with a Gin engine
func (m *Manager) RegisterWithGin(r *gin.Engine) {
	if !m.config.Enabled {
		return
	}

	group := r.Group(m.config.Path)

	// Index page
	group.GET("/", gin.WrapH(http.HandlerFunc(pprof.Index)))
	group.GET("/cmdline", gin.WrapH(http.HandlerFunc(pprof.Cmdline)))
	group.GET("/symbol", gin.WrapH(http.HandlerFunc(pprof.Symbol)))

	// Profile endpoints based on configuration
	if m.config.CPUProfile {
		group.GET("/profile", gin.WrapH(http.HandlerFunc(pprof.Profile)))
	}

	if m.config.MemProfile {
		group.GET("/heap", gin.WrapH(http.HandlerFunc(pprof.Handler("heap").ServeHTTP)))
		group.GET("/allocs", gin.WrapH(http.HandlerFunc(pprof.Handler("allocs").ServeHTTP)))
	}

	if m.config.GoroutineProfile {
		group.GET("/goroutine", gin.WrapH(http.HandlerFunc(pprof.Handler("goroutine").ServeHTTP)))
	}

	if m.config.MutexProfile {
		group.GET("/mutex", gin.WrapH(http.HandlerFunc(pprof.Handler("mutex").ServeHTTP)))
	}

	if m.config.BlockProfile {
		group.GET("/block", gin.WrapH(http.HandlerFunc(pprof.Handler("block").ServeHTTP)))
	}

	if m.config.TracingProfile {
		group.GET("/trace", gin.WrapH(http.HandlerFunc(pprof.Trace)))
	}

	// Add custom handlers
	group.GET("/stats", m.getStatsHandler())
	group.GET("/gc", m.forceGCHandler())
	group.GET("/runtime", m.getRuntimeInfoHandler())

	m.logger.WithField("path", m.config.Path).Info("Profiling endpoints registered with Gin")
}

// registerHandlers registers profiling handlers with HTTP mux
func (m *Manager) registerHandlers(mux *http.ServeMux) {
	// Index page
	mux.HandleFunc(m.config.Path+"/", pprof.Index)
	mux.HandleFunc(m.config.Path+"/cmdline", pprof.Cmdline)
	mux.HandleFunc(m.config.Path+"/symbol", pprof.Symbol)

	// Profile endpoints based on configuration
	if m.config.CPUProfile {
		mux.HandleFunc(m.config.Path+"/profile", pprof.Profile)
	}

	if m.config.MemProfile {
		mux.Handle(m.config.Path+"/heap", pprof.Handler("heap"))
		mux.Handle(m.config.Path+"/allocs", pprof.Handler("allocs"))
	}

	if m.config.GoroutineProfile {
		mux.Handle(m.config.Path+"/goroutine", pprof.Handler("goroutine"))
	}

	if m.config.MutexProfile {
		mux.Handle(m.config.Path+"/mutex", pprof.Handler("mutex"))
	}

	if m.config.BlockProfile {
		mux.Handle(m.config.Path+"/block", pprof.Handler("block"))
	}

	if m.config.TracingProfile {
		mux.HandleFunc(m.config.Path+"/trace", pprof.Trace)
	}

	// Custom handlers
	mux.HandleFunc(m.config.Path+"/stats", m.statsHandler)
	mux.HandleFunc(m.config.Path+"/gc", m.forceGCHandlerHTTP)
	mux.HandleFunc(m.config.Path+"/runtime", m.runtimeInfoHandler)
}

// getStatsHandler returns a Gin handler for runtime statistics
func (m *Manager) getStatsHandler() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		stats := m.GetRuntimeStats()
		c.JSON(http.StatusOK, gin.H{
			"runtime_stats": stats,
			"timestamp":     time.Now(),
		})
	})
}

// statsHandler provides runtime statistics via HTTP
func (m *Manager) statsHandler(w http.ResponseWriter, r *http.Request) {
	stats := m.GetRuntimeStats()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	// Simple JSON encoding
	fmt.Fprintf(w, `{
		"runtime_stats": {
			"goroutines": %d,
			"memory": {
				"alloc": %d,
				"total_alloc": %d,
				"sys": %d,
				"heap_alloc": %d,
				"heap_sys": %d,
				"heap_idle": %d,
				"heap_inuse": %d,
				"heap_released": %d,
				"heap_objects": %d,
				"stack_inuse": %d,
				"stack_sys": %d,
				"gc_runs": %d,
				"gc_pause_ns": %d
			},
			"go_version": "%s",
			"num_cpu": %d
		},
		"timestamp": "%s"
	}`,
		stats.Goroutines,
		stats.Memory.Alloc,
		stats.Memory.TotalAlloc,
		stats.Memory.Sys,
		stats.Memory.HeapAlloc,
		stats.Memory.HeapSys,
		stats.Memory.HeapIdle,
		stats.Memory.HeapInuse,
		stats.Memory.HeapReleased,
		stats.Memory.HeapObjects,
		stats.Memory.StackInuse,
		stats.Memory.StackSys,
		stats.Memory.GCRuns,
		stats.Memory.GCPauseNs,
		stats.GoVersion,
		stats.NumCPU,
		time.Now().Format(time.RFC3339),
	)
}

// forceGCHandler returns a Gin handler that forces garbage collection
func (m *Manager) forceGCHandler() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		before := m.GetMemoryStats()
		runtime.GC()
		after := m.GetMemoryStats()

		c.JSON(http.StatusOK, gin.H{
			"message":       "Garbage collection forced",
			"memory_before": before,
			"memory_after":  after,
			"freed_bytes":   before.HeapAlloc - after.HeapAlloc,
			"timestamp":     time.Now(),
		})
	})
}

// forceGCHandlerHTTP forces garbage collection via HTTP
func (m *Manager) forceGCHandlerHTTP(w http.ResponseWriter, r *http.Request) {
	before := m.GetMemoryStats()
	runtime.GC()
	after := m.GetMemoryStats()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	fmt.Fprintf(w, `{
		"message": "Garbage collection forced",
		"memory_before": {
			"heap_alloc": %d,
			"heap_sys": %d,
			"heap_objects": %d
		},
		"memory_after": {
			"heap_alloc": %d,
			"heap_sys": %d,
			"heap_objects": %d
		},
		"freed_bytes": %d,
		"timestamp": "%s"
	}`,
		before.HeapAlloc, before.HeapSys, before.HeapObjects,
		after.HeapAlloc, after.HeapSys, after.HeapObjects,
		int64(before.HeapAlloc)-int64(after.HeapAlloc),
		time.Now().Format(time.RFC3339),
	)
}

// getRuntimeInfoHandler returns a Gin handler for runtime information
func (m *Manager) getRuntimeInfoHandler() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		info := m.GetRuntimeInfo()
		c.JSON(http.StatusOK, gin.H{
			"runtime_info": info,
			"timestamp":    time.Now(),
		})
	})
}

// runtimeInfoHandler provides detailed runtime information via HTTP
func (m *Manager) runtimeInfoHandler(w http.ResponseWriter, r *http.Request) {
	info := m.GetRuntimeInfo()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	fmt.Fprintf(w, `{
		"runtime_info": {
			"go_version": "%s",
			"go_arch": "%s",
			"go_os": "%s",
			"num_cpu": %d,
			"num_cgo_call": %d,
			"compiler": "%s"
		},
		"timestamp": "%s"
	}`,
		info.GoVersion,
		info.GoArch,
		info.GoOS,
		info.NumCPU,
		info.NumCgoCall,
		info.Compiler,
		time.Now().Format(time.RFC3339),
	)
}

// RuntimeStats contains runtime statistics
type RuntimeStats struct {
	Goroutines int         `json:"goroutines"`
	Memory     MemoryStats `json:"memory"`
	GoVersion  string      `json:"go_version"`
	NumCPU     int         `json:"num_cpu"`
}

// MemoryStats contains memory statistics
type MemoryStats struct {
	Alloc        uint64 `json:"alloc"`
	TotalAlloc   uint64 `json:"total_alloc"`
	Sys          uint64 `json:"sys"`
	HeapAlloc    uint64 `json:"heap_alloc"`
	HeapSys      uint64 `json:"heap_sys"`
	HeapIdle     uint64 `json:"heap_idle"`
	HeapInuse    uint64 `json:"heap_inuse"`
	HeapReleased uint64 `json:"heap_released"`
	HeapObjects  uint64 `json:"heap_objects"`
	StackInuse   uint64 `json:"stack_inuse"`
	StackSys     uint64 `json:"stack_sys"`
	GCRuns       uint32 `json:"gc_runs"`
	GCPauseNs    uint64 `json:"gc_pause_ns"`
}

// RuntimeInfo contains runtime information
type RuntimeInfo struct {
	GoVersion  string `json:"go_version"`
	GoArch     string `json:"go_arch"`
	GoOS       string `json:"go_os"`
	NumCPU     int    `json:"num_cpu"`
	NumCgoCall int64  `json:"num_cgo_call"`
	Compiler   string `json:"compiler"`
}

// GetRuntimeStats returns current runtime statistics
func (m *Manager) GetRuntimeStats() RuntimeStats {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	return RuntimeStats{
		Goroutines: runtime.NumGoroutine(),
		Memory: MemoryStats{
			Alloc:        memStats.Alloc,
			TotalAlloc:   memStats.TotalAlloc,
			Sys:          memStats.Sys,
			HeapAlloc:    memStats.HeapAlloc,
			HeapSys:      memStats.HeapSys,
			HeapIdle:     memStats.HeapIdle,
			HeapInuse:    memStats.HeapInuse,
			HeapReleased: memStats.HeapReleased,
			HeapObjects:  memStats.HeapObjects,
			StackInuse:   memStats.StackInuse,
			StackSys:     memStats.StackSys,
			GCRuns:       memStats.NumGC,
			GCPauseNs:    memStats.PauseTotalNs,
		},
		GoVersion: runtime.Version(),
		NumCPU:    runtime.NumCPU(),
	}
}

// GetMemoryStats returns current memory statistics
func (m *Manager) GetMemoryStats() MemoryStats {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	return MemoryStats{
		Alloc:        memStats.Alloc,
		TotalAlloc:   memStats.TotalAlloc,
		Sys:          memStats.Sys,
		HeapAlloc:    memStats.HeapAlloc,
		HeapSys:      memStats.HeapSys,
		HeapIdle:     memStats.HeapIdle,
		HeapInuse:    memStats.HeapInuse,
		HeapReleased: memStats.HeapReleased,
		HeapObjects:  memStats.HeapObjects,
		StackInuse:   memStats.StackInuse,
		StackSys:     memStats.StackSys,
		GCRuns:       memStats.NumGC,
		GCPauseNs:    memStats.PauseTotalNs,
	}
}

// GetRuntimeInfo returns runtime information
func (m *Manager) GetRuntimeInfo() RuntimeInfo {
	return RuntimeInfo{
		GoVersion:  runtime.Version(),
		GoArch:     runtime.GOARCH,
		GoOS:       runtime.GOOS,
		NumCPU:     runtime.NumCPU(),
		NumCgoCall: runtime.NumCgoCall(),
		Compiler:   runtime.Compiler,
	}
}

// IsEnabled returns whether profiling is enabled
func (m *Manager) IsEnabled() bool {
	return m.config.Enabled
}

// GetConfig returns the profiling configuration
func (m *Manager) GetConfig() config.ProfilingConfig {
	return m.config
}

// EnableMutexProfiling enables mutex profiling at runtime
func (m *Manager) EnableMutexProfiling(rate int) {
	if !m.config.Enabled {
		return
	}

	runtime.SetMutexProfileFraction(rate)
	m.logger.WithField("rate", rate).Info("Mutex profiling rate updated")
}

// EnableBlockProfiling enables block profiling at runtime
func (m *Manager) EnableBlockProfiling(rate int) {
	if !m.config.Enabled {
		return
	}

	runtime.SetBlockProfileRate(rate)
	m.logger.WithField("rate", rate).Info("Block profiling rate updated")
}
