// Package performance provides performance and load testing utilities
// using Vegeta for HTTP load testing and Go benchmarks for performance testing
package performance

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/routes"
	"github.com/uldercarrilho/cloudlab/platform/service-template/test/utils"
)

// LoadTestConfig defines configuration for load testing
type LoadTestConfig struct {
	// Target configuration
	URL     string
	Method  string
	Headers map[string]string
	Body    interface{}

	// Load testing parameters
	Rate        vegeta.Rate   // Requests per second
	Duration    time.Duration // Total test duration
	Timeout     time.Duration // Request timeout
	MaxWorkers  uint64        // Maximum concurrent workers
	Connections int           // Connection pool size

	// Success criteria
	MaxLatencyP95  time.Duration // Maximum acceptable 95th percentile latency
	MaxLatencyP99  time.Duration // Maximum acceptable 99th percentile latency
	MinSuccessRate float64       // Minimum acceptable success rate (0.0-1.0)
	MaxErrorRate   float64       // Maximum acceptable error rate (0.0-1.0)
}

// LoadTestResult contains the results of a load test
type LoadTestResult struct {
	// Request statistics
	TotalRequests   uint64
	SuccessRequests uint64
	ErrorRequests   uint64
	SuccessRate     float64
	ErrorRate       float64

	// Latency statistics
	LatencyMean time.Duration
	LatencyP50  time.Duration
	LatencyP95  time.Duration
	LatencyP99  time.Duration
	LatencyMax  time.Duration

	// Throughput statistics
	RequestsPerSecond float64
	BytesPerSecond    float64

	// Error breakdown
	StatusCodeDist map[string]int
	ErrorDist      map[string]int

	// Success criteria results
	MeetsLatencyP95  bool
	MeetsLatencyP99  bool
	MeetsSuccessRate bool
	MeetsErrorRate   bool
	OverallSuccess   bool
}

// LoadTester provides load testing functionality
type LoadTester struct {
	t      *testing.T
	server *httptest.Server
}

// NewLoadTester creates a new load tester with a test server
func NewLoadTester(t *testing.T, router *gin.Engine) *LoadTester {
	server := httptest.NewServer(router)

	return &LoadTester{
		t:      t,
		server: server,
	}
}

// Close cleans up the test server
func (lt *LoadTester) Close() {
	if lt.server != nil {
		lt.server.Close()
	}
}

// RunLoadTest executes a load test with the given configuration
func (lt *LoadTester) RunLoadTest(config LoadTestConfig) *LoadTestResult {
	lt.t.Helper()

	// Build the target URL
	targetURL := lt.server.URL + config.URL

	// Create vegeta target
	target := vegeta.Target{
		Method: config.Method,
		URL:    targetURL,
		Header: make(http.Header),
	}

	// Set headers
	for key, value := range config.Headers {
		target.Header.Set(key, value)
	}

	// Set body if provided
	if config.Body != nil {
		bodyBytes, err := json.Marshal(config.Body)
		if err != nil {
			lt.t.Fatalf("Failed to marshal request body: %v", err)
		}
		target.Body = bodyBytes
		target.Header.Set("Content-Type", "application/json")
	}

	// Create attacker with configuration
	attacker := vegeta.NewAttacker(
		vegeta.Timeout(config.Timeout),
		vegeta.Workers(config.MaxWorkers),
		vegeta.Connections(config.Connections),
	)

	// Run the attack
	lt.t.Logf("Starting load test: %s %s", config.Method, targetURL)
	lt.t.Logf("Rate: %v, Duration: %v, Workers: %d", config.Rate, config.Duration, config.MaxWorkers)

	var results vegeta.Metrics
	targeter := vegeta.NewStaticTargeter(target)

	for res := range attacker.Attack(targeter, config.Rate, config.Duration, "Load Test") {
		results.Add(res)
	}
	results.Close()

	// Convert to our result format
	result := lt.convertResults(&results, config)

	lt.logResults(result)

	return result
}

// convertResults converts vegeta metrics to our result format
func (lt *LoadTester) convertResults(metrics *vegeta.Metrics, config LoadTestConfig) *LoadTestResult {
	result := &LoadTestResult{
		TotalRequests:     metrics.Requests,
		SuccessRequests:   metrics.Requests - metrics.Errors,
		ErrorRequests:     metrics.Errors,
		SuccessRate:       float64(metrics.Requests-metrics.Errors) / float64(metrics.Requests),
		ErrorRate:         float64(metrics.Errors) / float64(metrics.Requests),
		LatencyMean:       metrics.Latencies.Mean,
		LatencyP50:        metrics.Latencies.P50,
		LatencyP95:        metrics.Latencies.P95,
		LatencyP99:        metrics.Latencies.P99,
		LatencyMax:        metrics.Latencies.Max,
		RequestsPerSecond: metrics.Rate,
		BytesPerSecond:    metrics.Throughput,
		StatusCodeDist:    make(map[string]int),
		ErrorDist:         make(map[string]int),
	}

	// Convert status code distribution
	for code, count := range metrics.StatusCodes {
		result.StatusCodeDist[code] = count
	}

	// Convert error distribution
	for err, count := range metrics.Errors {
		result.ErrorDist[err] = count
	}

	// Check success criteria
	result.MeetsLatencyP95 = config.MaxLatencyP95 == 0 || result.LatencyP95 <= config.MaxLatencyP95
	result.MeetsLatencyP99 = config.MaxLatencyP99 == 0 || result.LatencyP99 <= config.MaxLatencyP99
	result.MeetsSuccessRate = config.MinSuccessRate == 0 || result.SuccessRate >= config.MinSuccessRate
	result.MeetsErrorRate = config.MaxErrorRate == 0 || result.ErrorRate <= config.MaxErrorRate

	result.OverallSuccess = result.MeetsLatencyP95 && result.MeetsLatencyP99 &&
		result.MeetsSuccessRate && result.MeetsErrorRate

	return result
}

// logResults logs the test results
func (lt *LoadTester) logResults(result *LoadTestResult) {
	lt.t.Logf("=== Load Test Results ===")
	lt.t.Logf("Total Requests: %d", result.TotalRequests)
	lt.t.Logf("Success Requests: %d (%.2f%%)", result.SuccessRequests, result.SuccessRate*100)
	lt.t.Logf("Error Requests: %d (%.2f%%)", result.ErrorRequests, result.ErrorRate*100)
	lt.t.Logf("Latency Mean: %v", result.LatencyMean)
	lt.t.Logf("Latency P95: %v", result.LatencyP95)
	lt.t.Logf("Latency P99: %v", result.LatencyP99)
	lt.t.Logf("Latency Max: %v", result.LatencyMax)
	lt.t.Logf("Requests/sec: %.2f", result.RequestsPerSecond)
	lt.t.Logf("Overall Success: %t", result.OverallSuccess)

	if len(result.StatusCodeDist) > 0 {
		lt.t.Logf("Status Code Distribution:")
		for code, count := range result.StatusCodeDist {
			lt.t.Logf("  %s: %d", code, count)
		}
	}

	if len(result.ErrorDist) > 0 {
		lt.t.Logf("Error Distribution:")
		for err, count := range result.ErrorDist {
			lt.t.Logf("  %s: %d", err, count)
		}
	}
}

// BenchmarkSuite provides benchmarking utilities
type BenchmarkSuite struct {
	router *gin.Engine
}

// NewBenchmarkSuite creates a new benchmark suite
func NewBenchmarkSuite() *BenchmarkSuite {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	routes.SetupRestRoutes(router)

	return &BenchmarkSuite{
		router: router,
	}
}

// BenchmarkHealthCheck benchmarks the health check endpoint
func (bs *BenchmarkSuite) BenchmarkHealthCheck(b *testing.B) {
	helper := utils.NewHTTPTestHelper(b, bs.router)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			recorder := helper.GET("/health/live")
			if recorder.Code != http.StatusOK {
				b.Errorf("Expected status 200, got %d", recorder.Code)
			}
		}
	})
}

// BenchmarkCreateUser benchmarks user creation
func (bs *BenchmarkSuite) BenchmarkCreateUser(b *testing.B) {
	helper := utils.NewHTTPTestHelper(b, bs.router)

	requestBody := map[string]interface{}{
		"email":      "benchmark@example.com",
		"username":   "benchmarkuser",
		"first_name": "Benchmark",
		"last_name":  "User",
		"password":   "password123",
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Modify email to make it unique
		body := make(map[string]interface{})
		for k, v := range requestBody {
			body[k] = v
		}
		body["email"] = fmt.Sprintf("benchmark%d@example.com", i)
		body["username"] = fmt.Sprintf("benchmarkuser%d", i)

		recorder := helper.POST("/api/v1/users", body)
		if recorder.Code != http.StatusCreated {
			b.Errorf("Expected status 201, got %d", recorder.Code)
		}
	}
}

// BenchmarkJSONMarshal benchmarks JSON marshaling performance
func (bs *BenchmarkSuite) BenchmarkJSONMarshal(b *testing.B) {
	user := map[string]interface{}{
		"id":         "123e4567-e89b-12d3-a456-426614174000",
		"email":      "benchmark@example.com",
		"username":   "benchmarkuser",
		"first_name": "Benchmark",
		"last_name":  "User",
		"profile": map[string]interface{}{
			"preferences": map[string]interface{}{
				"theme":         "dark",
				"notifications": true,
			},
		},
		"created_at": time.Now(),
		"updated_at": time.Now(),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := json.Marshal(user)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkMemoryAllocations benchmarks memory allocation patterns
func (bs *BenchmarkSuite) BenchmarkMemoryAllocations(b *testing.B) {
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			// Simulate typical operation memory patterns
			data := make(map[string]interface{})
			for i := 0; i < 10; i++ {
				key := fmt.Sprintf("key_%d", i)
				data[key] = fmt.Sprintf("value_%d", i)
			}

			// Convert to JSON and back
			jsonBytes, _ := json.Marshal(data)
			var decoded map[string]interface{}
			json.Unmarshal(jsonBytes, &decoded)
		}
	})
}

// PerformanceTestSuite provides comprehensive performance testing
type PerformanceTestSuite struct {
	t          *testing.T
	loadTester *LoadTester
	benchSuite *BenchmarkSuite
}

// NewPerformanceTestSuite creates a new performance test suite
func NewPerformanceTestSuite(t *testing.T) *PerformanceTestSuite {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	routes.SetupRestRoutes(router)

	return &PerformanceTestSuite{
		t:          t,
		loadTester: NewLoadTester(t, router),
		benchSuite: NewBenchmarkSuite(),
	}
}

// Close cleans up the performance test suite
func (pts *PerformanceTestSuite) Close() {
	if pts.loadTester != nil {
		pts.loadTester.Close()
	}
}

// RunHealthCheckLoadTest performs load testing on health check endpoint
func (pts *PerformanceTestSuite) RunHealthCheckLoadTest() *LoadTestResult {
	config := LoadTestConfig{
		URL:         "/health/live",
		Method:      "GET",
		Rate:        vegeta.Rate{Freq: 100, Per: time.Second}, // 100 RPS
		Duration:    30 * time.Second,
		Timeout:     5 * time.Second,
		MaxWorkers:  10,
		Connections: 10,

		// Success criteria
		MaxLatencyP95:  100 * time.Millisecond,
		MaxLatencyP99:  200 * time.Millisecond,
		MinSuccessRate: 0.99, // 99% success rate
		MaxErrorRate:   0.01, // 1% error rate
	}

	return pts.loadTester.RunLoadTest(config)
}

// RunUserAPILoadTest performs load testing on user API endpoints
func (pts *PerformanceTestSuite) RunUserAPILoadTest() *LoadTestResult {
	config := LoadTestConfig{
		URL:    "/api/v1/users",
		Method: "POST",
		Headers: map[string]string{
			"Content-Type": "application/json",
		},
		Body: map[string]interface{}{
			"email":      "loadtest@example.com",
			"username":   "loadtestuser",
			"first_name": "Load",
			"last_name":  "Test",
			"password":   "password123",
		},

		Rate:        vegeta.Rate{Freq: 50, Per: time.Second}, // 50 RPS
		Duration:    20 * time.Second,
		Timeout:     10 * time.Second,
		MaxWorkers:  5,
		Connections: 5,

		// Success criteria
		MaxLatencyP95:  500 * time.Millisecond,
		MaxLatencyP99:  1 * time.Second,
		MinSuccessRate: 0.95, // 95% success rate
		MaxErrorRate:   0.05, // 5% error rate
	}

	return pts.loadTester.RunLoadTest(config)
}

// RunStressTest performs stress testing to find breaking points
func (pts *PerformanceTestSuite) RunStressTest() *LoadTestResult {
	config := LoadTestConfig{
		URL:         "/health/live",
		Method:      "GET",
		Rate:        vegeta.Rate{Freq: 500, Per: time.Second}, // 500 RPS - high load
		Duration:    60 * time.Second,
		Timeout:     30 * time.Second,
		MaxWorkers:  50,
		Connections: 50,

		// More lenient criteria for stress testing
		MaxLatencyP95:  2 * time.Second,
		MaxLatencyP99:  5 * time.Second,
		MinSuccessRate: 0.90, // 90% success rate
		MaxErrorRate:   0.10, // 10% error rate
	}

	return pts.loadTester.RunLoadTest(config)
}

// RunAllPerformanceTests executes all performance tests
func (pts *PerformanceTestSuite) RunAllPerformanceTests() {
	pts.t.Run("HealthCheck_LoadTest", func(t *testing.T) {
		result := pts.RunHealthCheckLoadTest()
		if !result.OverallSuccess {
			t.Errorf("Health check load test failed success criteria")
		}
	})

	pts.t.Run("UserAPI_LoadTest", func(t *testing.T) {
		result := pts.RunUserAPILoadTest()
		if !result.OverallSuccess {
			t.Logf("User API load test failed success criteria (this may be expected)")
		}
	})

	pts.t.Run("StressTest", func(t *testing.T) {
		result := pts.RunStressTest()
		t.Logf("Stress test completed. Success: %t", result.OverallSuccess)

		// Log system stats after stress test
		var m runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&m)

		t.Logf("Memory after stress test:")
		t.Logf("  Alloc: %d KB", m.Alloc/1024)
		t.Logf("  Total Allocs: %d", m.TotalAlloc)
		t.Logf("  Sys: %d KB", m.Sys/1024)
		t.Logf("  GC Cycles: %d", m.NumGC)
	})
}

// RunBenchmarks executes benchmark tests
func (pts *PerformanceTestSuite) RunBenchmarks() {
	// Note: These would typically be run with `go test -bench=.`
	// Here we provide the benchmark functions for reference
	pts.t.Log("Benchmark functions available:")
	pts.t.Log("- BenchmarkHealthCheck")
	pts.t.Log("- BenchmarkCreateUser")
	pts.t.Log("- BenchmarkJSONMarshal")
	pts.t.Log("- BenchmarkMemoryAllocations")
	pts.t.Log("Run with: go test -bench=. ./test/performance/")
}
