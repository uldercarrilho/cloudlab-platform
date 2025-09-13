// Package testutils provides common testing utilities, assertions, and helpers
// for unit tests, integration tests, and contract tests across the service template.
package testutils

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

// TestSuite provides a base test suite with common functionality
type TestSuite struct {
	suite.Suite
	ctx    context.Context
	cancel context.CancelFunc
}

// SetupTest initializes common test resources
func (ts *TestSuite) SetupTest() {
	ts.ctx, ts.cancel = context.WithTimeout(context.Background(), 30*time.Second)
	// Set gin to test mode to reduce noise in test output
	gin.SetMode(gin.TestMode)
}

// TearDownTest cleans up test resources
func (ts *TestSuite) TearDownTest() {
	if ts.cancel != nil {
		ts.cancel()
	}
}

// Context returns the test context with timeout
func (ts *TestSuite) Context() context.Context {
	return ts.ctx
}

// HTTPTestHelper provides utilities for HTTP testing
type HTTPTestHelper struct {
	t      *testing.T
	router *gin.Engine
}

// NewHTTPTestHelper creates a new HTTP test helper
func NewHTTPTestHelper(t *testing.T, router *gin.Engine) *HTTPTestHelper {
	gin.SetMode(gin.TestMode)
	return &HTTPTestHelper{
		t:      t,
		router: router,
	}
}

// GET performs a GET request and returns the response
func (h *HTTPTestHelper) GET(url string, headers ...map[string]string) *httptest.ResponseRecorder {
	req, err := http.NewRequest("GET", url, nil)
	require.NoError(h.t, err)

	if len(headers) > 0 {
		for key, value := range headers[0] {
			req.Header.Set(key, value)
		}
	}

	recorder := httptest.NewRecorder()
	h.router.ServeHTTP(recorder, req)
	return recorder
}

// POST performs a POST request with JSON body
func (h *HTTPTestHelper) POST(url string, body interface{}, headers ...map[string]string) *httptest.ResponseRecorder {
	var reqBody string
	if body != nil {
		bodyBytes, err := json.Marshal(body)
		require.NoError(h.t, err)
		reqBody = string(bodyBytes)
	}

	req, err := http.NewRequest("POST", url, strings.NewReader(reqBody))
	require.NoError(h.t, err)
	req.Header.Set("Content-Type", "application/json")

	if len(headers) > 0 {
		for key, value := range headers[0] {
			req.Header.Set(key, value)
		}
	}

	recorder := httptest.NewRecorder()
	h.router.ServeHTTP(recorder, req)
	return recorder
}

// PUT performs a PUT request with JSON body
func (h *HTTPTestHelper) PUT(url string, body interface{}, headers ...map[string]string) *httptest.ResponseRecorder {
	var reqBody string
	if body != nil {
		bodyBytes, err := json.Marshal(body)
		require.NoError(h.t, err)
		reqBody = string(bodyBytes)
	}

	req, err := http.NewRequest("PUT", url, strings.NewReader(reqBody))
	require.NoError(h.t, err)
	req.Header.Set("Content-Type", "application/json")

	if len(headers) > 0 {
		for key, value := range headers[0] {
			req.Header.Set(key, value)
		}
	}

	recorder := httptest.NewRecorder()
	h.router.ServeHTTP(recorder, req)
	return recorder
}

// DELETE performs a DELETE request
func (h *HTTPTestHelper) DELETE(url string, headers ...map[string]string) *httptest.ResponseRecorder {
	req, err := http.NewRequest("DELETE", url, nil)
	require.NoError(h.t, err)

	if len(headers) > 0 {
		for key, value := range headers[0] {
			req.Header.Set(key, value)
		}
	}

	recorder := httptest.NewRecorder()
	h.router.ServeHTTP(recorder, req)
	return recorder
}

// AssertStatus checks HTTP status code
func (h *HTTPTestHelper) AssertStatus(recorder *httptest.ResponseRecorder, expectedStatus int) {
	assert.Equal(h.t, expectedStatus, recorder.Code,
		"Expected status %d, got %d. Response body: %s",
		expectedStatus, recorder.Code, recorder.Body.String())
}

// AssertJSONResponse checks response is valid JSON and matches expected structure
func (h *HTTPTestHelper) AssertJSONResponse(recorder *httptest.ResponseRecorder, expected interface{}) {
	assert.Equal(h.t, "application/json; charset=utf-8", recorder.Header().Get("Content-Type"))

	var actual interface{}
	err := json.Unmarshal(recorder.Body.Bytes(), &actual)
	require.NoError(h.t, err, "Response body should be valid JSON")

	if expected != nil {
		expectedJSON, err := json.Marshal(expected)
		require.NoError(h.t, err)

		actualJSON, err := json.Marshal(actual)
		require.NoError(h.t, err)

		assert.JSONEq(h.t, string(expectedJSON), string(actualJSON))
	}
}

// DatabaseTestHelper provides database testing utilities
type DatabaseTestHelper struct {
	t  *testing.T
	db *sql.DB
}

// NewDatabaseTestHelper creates a new database test helper
func NewDatabaseTestHelper(t *testing.T, db *sql.DB) *DatabaseTestHelper {
	return &DatabaseTestHelper{
		t:  t,
		db: db,
	}
}

// ExecQuery executes a query and returns the result
func (d *DatabaseTestHelper) ExecQuery(query string, args ...interface{}) *sql.Rows {
	rows, err := d.db.Query(query, args...)
	require.NoError(d.t, err)
	return rows
}

// ExecStatement executes a statement and returns the result
func (d *DatabaseTestHelper) ExecStatement(query string, args ...interface{}) sql.Result {
	result, err := d.db.Exec(query, args...)
	require.NoError(d.t, err)
	return result
}

// CountRows returns the number of rows for a query
func (d *DatabaseTestHelper) CountRows(tableName string, whereClause string, args ...interface{}) int {
	query := "SELECT COUNT(*) FROM " + tableName
	if whereClause != "" {
		query += " WHERE " + whereClause
	}

	row := d.db.QueryRow(query, args...)
	var count int
	err := row.Scan(&count)
	require.NoError(d.t, err)
	return count
}

// TruncateTable removes all data from a table
func (d *DatabaseTestHelper) TruncateTable(tableName string) {
	_, err := d.db.Exec("TRUNCATE TABLE " + tableName + " RESTART IDENTITY CASCADE")
	require.NoError(d.t, err)
}

// AssertRowCount checks the number of rows in a table
func (d *DatabaseTestHelper) AssertRowCount(tableName string, expected int, whereClause string, args ...interface{}) {
	actual := d.CountRows(tableName, whereClause, args...)
	assert.Equal(d.t, expected, actual, "Expected %d rows in %s, got %d", expected, tableName, actual)
}

// TimeTestHelper provides time-related testing utilities
type TimeTestHelper struct {
	t *testing.T
}

// NewTimeTestHelper creates a new time test helper
func NewTimeTestHelper(t *testing.T) *TimeTestHelper {
	return &TimeTestHelper{t: t}
}

// AssertTimeClose checks if two times are close within a tolerance
func (tt *TimeTestHelper) AssertTimeClose(expected, actual time.Time, tolerance time.Duration, msgAndArgs ...interface{}) {
	diff := actual.Sub(expected)
	if diff < 0 {
		diff = -diff
	}

	assert.True(tt.t, diff <= tolerance,
		"Times should be within %v of each other. Expected: %v, Actual: %v, Diff: %v",
		tolerance, expected, actual, diff)
}

// AssertTimeRecent checks if a time is recent (within last minute by default)
func (tt *TimeTestHelper) AssertTimeRecent(actual time.Time, tolerance ...time.Duration) {
	maxAge := time.Minute
	if len(tolerance) > 0 {
		maxAge = tolerance[0]
	}

	now := time.Now()
	age := now.Sub(actual)

	assert.True(tt.t, age >= 0 && age <= maxAge,
		"Time should be recent (within %v). Time: %v, Now: %v, Age: %v",
		maxAge, actual, now, age)
}

// JSONTestHelper provides JSON testing utilities
type JSONTestHelper struct {
	t *testing.T
}

// NewJSONTestHelper creates a new JSON test helper
func NewJSONTestHelper(t *testing.T) *JSONTestHelper {
	return &JSONTestHelper{t: t}
}

// AssertJSONEqual compares two JSON strings for equality
func (j *JSONTestHelper) AssertJSONEqual(expected, actual string) {
	assert.JSONEq(j.t, expected, actual)
}

// AssertValidJSON checks if a string is valid JSON
func (j *JSONTestHelper) AssertValidJSON(jsonStr string) {
	var js interface{}
	err := json.Unmarshal([]byte(jsonStr), &js)
	assert.NoError(j.t, err, "Should be valid JSON: %s", jsonStr)
}

// ParseJSON parses JSON string into interface{}
func (j *JSONTestHelper) ParseJSON(jsonStr string) interface{} {
	var result interface{}
	err := json.Unmarshal([]byte(jsonStr), &result)
	require.NoError(j.t, err)
	return result
}

// ToJSON converts interface{} to JSON string
func (j *JSONTestHelper) ToJSON(data interface{}) string {
	jsonBytes, err := json.Marshal(data)
	require.NoError(j.t, err)
	return string(jsonBytes)
}

// SkipIfShort skips the test if running in short mode
func SkipIfShort(t *testing.T, reason string) {
	if testing.Short() {
		t.Skipf("Skipping test in short mode: %s", reason)
	}
}

// RequireEnv requires an environment variable to be set
func RequireEnv(t *testing.T, key string) string {
	value := os.Getenv(key)
	if value == "" {
		t.Skipf("Environment variable %s is required but not set", key)
	}
	return value
}

// TempDir creates a temporary directory for testing
func TempDir(t *testing.T) string {
	dir, err := os.MkdirTemp("", "cloudlab-test-*")
	require.NoError(t, err)

	t.Cleanup(func() {
		os.RemoveAll(dir)
	})

	return dir
}

// Eventually retries a condition until it's true or timeout is reached
func Eventually(t *testing.T, condition func() bool, timeout, interval time.Duration, msgAndArgs ...interface{}) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			assert.Fail(t, "Condition not met within timeout", msgAndArgs...)
			return
		case <-ticker.C:
			if condition() {
				return
			}
		}
	}
}

// Consistently checks that a condition remains true for a duration
func Consistently(t *testing.T, condition func() bool, duration, interval time.Duration, msgAndArgs ...interface{}) {
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return // Duration elapsed, test passed
		case <-ticker.C:
			if !condition() {
				assert.Fail(t, "Condition became false during consistency check", msgAndArgs...)
				return
			}
		}
	}
}
