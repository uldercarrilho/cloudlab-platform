// Package contract provides contract testing utilities for API compatibility
// testing between services, ensuring that service contracts are maintained
package contract

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/routes"
)

// ContractTest represents a single contract test
type ContractTest struct {
	Name        string
	Description string
	Request     ContractRequest
	Response    ContractResponse
	Setup       func(*testing.T) // Optional setup function
	Cleanup     func(*testing.T) // Optional cleanup function
}

// ContractRequest defines the expected request format
type ContractRequest struct {
	Method  string
	Path    string
	Headers map[string]string
	Body    interface{}
	Query   map[string]string
}

// ContractResponse defines the expected response format
type ContractResponse struct {
	StatusCode  int
	Headers     map[string]string
	Body        interface{}
	BodySchema  interface{} // For schema validation
	ContentType string
}

// ContractTester provides contract testing functionality
type ContractTester struct {
	t      *testing.T
	router *gin.Engine
}

// NewContractTester creates a new contract tester
func NewContractTester(t *testing.T, router *gin.Engine) *ContractTester {
	gin.SetMode(gin.TestMode)
	return &ContractTester{
		t:      t,
		router: router,
	}
}

// RunTest executes a single contract test
func (ct *ContractTester) RunTest(test ContractTest) {
	ct.t.Run(test.Name, func(t *testing.T) {
		// Setup
		if test.Setup != nil {
			test.Setup(t)
		}

		// Cleanup
		if test.Cleanup != nil {
			defer test.Cleanup(t)
		}

		// Execute request
		recorder := ct.makeRequest(test.Request)

		// Validate response
		ct.validateResponse(recorder, test.Response, t)
	})
}

// RunTests executes multiple contract tests
func (ct *ContractTester) RunTests(tests []ContractTest) {
	for _, test := range tests {
		ct.RunTest(test)
	}
}

// makeRequest creates and executes an HTTP request
func (ct *ContractTester) makeRequest(req ContractRequest) *httptest.ResponseRecorder {
	var body io.Reader

	if req.Body != nil {
		bodyBytes, err := json.Marshal(req.Body)
		require.NoError(ct.t, err)
		body = bytes.NewBuffer(bodyBytes)
	}

	// Build URL with query parameters
	url := req.Path
	if len(req.Query) > 0 {
		query := make([]string, 0, len(req.Query))
		for key, value := range req.Query {
			query = append(query, fmt.Sprintf("%s=%s", key, value))
		}
		url += "?" + strings.Join(query, "&")
	}

	httpReq, err := http.NewRequest(req.Method, url, body)
	require.NoError(ct.t, err)

	// Set headers
	if req.Headers != nil {
		for key, value := range req.Headers {
			httpReq.Header.Set(key, value)
		}
	}

	// Set default content type if body is present and no content-type specified
	if req.Body != nil && httpReq.Header.Get("Content-Type") == "" {
		httpReq.Header.Set("Content-Type", "application/json")
	}

	recorder := httptest.NewRecorder()
	ct.router.ServeHTTP(recorder, httpReq)

	return recorder
}

// validateResponse validates the response against the expected contract
func (ct *ContractTester) validateResponse(recorder *httptest.ResponseRecorder, expected ContractResponse, t *testing.T) {
	// Validate status code
	assert.Equal(t, expected.StatusCode, recorder.Code,
		"Expected status code %d, got %d. Response body: %s",
		expected.StatusCode, recorder.Code, recorder.Body.String())

	// Validate headers
	if expected.Headers != nil {
		for key, expectedValue := range expected.Headers {
			actualValue := recorder.Header().Get(key)
			assert.Equal(t, expectedValue, actualValue,
				"Expected header %s to be %s, got %s", key, expectedValue, actualValue)
		}
	}

	// Validate content type
	if expected.ContentType != "" {
		actualContentType := recorder.Header().Get("Content-Type")
		assert.Contains(t, actualContentType, expected.ContentType,
			"Expected content type to contain %s, got %s", expected.ContentType, actualContentType)
	}

	// Validate response body
	if expected.Body != nil {
		ct.validateResponseBody(recorder.Body.Bytes(), expected.Body, t)
	}

	// Validate response schema
	if expected.BodySchema != nil {
		ct.validateResponseSchema(recorder.Body.Bytes(), expected.BodySchema, t)
	}
}

// validateResponseBody validates the response body content
func (ct *ContractTester) validateResponseBody(actualBytes []byte, expected interface{}, t *testing.T) {
	if len(actualBytes) == 0 && expected == nil {
		return // Both empty, valid
	}

	var actual interface{}
	err := json.Unmarshal(actualBytes, &actual)
	require.NoError(t, err, "Response body should be valid JSON: %s", string(actualBytes))

	expectedBytes, err := json.Marshal(expected)
	require.NoError(t, err)

	assert.JSONEq(t, string(expectedBytes), string(actualBytes),
		"Response body doesn't match expected contract")
}

// validateResponseSchema validates the response against a schema structure
func (ct *ContractTester) validateResponseSchema(actualBytes []byte, schema interface{}, t *testing.T) {
	if len(actualBytes) == 0 {
		return
	}

	var actual interface{}
	err := json.Unmarshal(actualBytes, &actual)
	require.NoError(t, err, "Response body should be valid JSON")

	ct.validateStructure(actual, schema, "root", t)
}

// validateStructure recursively validates the structure of response data
func (ct *ContractTester) validateStructure(actual, schema interface{}, path string, t *testing.T) {
	actualType := reflect.TypeOf(actual)
	schemaType := reflect.TypeOf(schema)

	// Handle nil values
	if schema == nil {
		return // Schema allows any value
	}

	if actual == nil {
		assert.Fail(t, fmt.Sprintf("Path %s: expected value but got nil", path))
		return
	}

	actualValue := reflect.ValueOf(actual)
	schemaValue := reflect.ValueOf(schema)

	switch schemaType.Kind() {
	case reflect.Map:
		ct.validateMapStructure(actualValue, schemaValue, path, t)
	case reflect.Slice:
		ct.validateSliceStructure(actualValue, schemaValue, path, t)
	case reflect.String:
		// For string schemas, check if it's a type descriptor
		schemaStr := schema.(string)
		ct.validateTypeDescriptor(actual, schemaStr, path, t)
	default:
		// Direct type comparison
		if actualType.Kind() != schemaType.Kind() {
			assert.Fail(t, fmt.Sprintf("Path %s: expected type %s, got %s",
				path, schemaType.Kind(), actualType.Kind()))
		}
	}
}

// validateMapStructure validates object/map structure
func (ct *ContractTester) validateMapStructure(actualValue, schemaValue reflect.Value, path string, t *testing.T) {
	if actualValue.Kind() != reflect.Map {
		assert.Fail(t, fmt.Sprintf("Path %s: expected object, got %s", path, actualValue.Kind()))
		return
	}

	actualMap := actualValue.Interface().(map[string]interface{})
	schemaMap := schemaValue.Interface().(map[string]interface{})

	// Check that all required schema fields exist
	for schemaKey, schemaFieldValue := range schemaMap {
		actualFieldValue, exists := actualMap[schemaKey]
		if !exists {
			assert.Fail(t, fmt.Sprintf("Path %s.%s: required field missing", path, schemaKey))
			continue
		}

		fieldPath := fmt.Sprintf("%s.%s", path, schemaKey)
		ct.validateStructure(actualFieldValue, schemaFieldValue, fieldPath, t)
	}
}

// validateSliceStructure validates array structure
func (ct *ContractTester) validateSliceStructure(actualValue, schemaValue reflect.Value, path string, t *testing.T) {
	if actualValue.Kind() != reflect.Slice {
		assert.Fail(t, fmt.Sprintf("Path %s: expected array, got %s", path, actualValue.Kind()))
		return
	}

	actualSlice := actualValue.Interface().([]interface{})
	schemaSlice := schemaValue.Interface().([]interface{})

	if len(schemaSlice) == 0 {
		return // Empty schema allows any array
	}

	// Use first schema element to validate all actual elements
	elementSchema := schemaSlice[0]
	for i, actualElement := range actualSlice {
		elementPath := fmt.Sprintf("%s[%d]", path, i)
		ct.validateStructure(actualElement, elementSchema, elementPath, t)
	}
}

// validateTypeDescriptor validates against type descriptor strings
func (ct *ContractTester) validateTypeDescriptor(actual interface{}, descriptor, path string, t *testing.T) {
	actualType := reflect.TypeOf(actual)

	switch descriptor {
	case "string":
		assert.Equal(t, reflect.String, actualType.Kind(),
			"Path %s: expected string, got %s", path, actualType.Kind())
	case "number":
		kind := actualType.Kind()
		assert.True(t, kind == reflect.Float64 || kind == reflect.Int || kind == reflect.Int64,
			"Path %s: expected number, got %s", path, kind)
	case "boolean":
		assert.Equal(t, reflect.Bool, actualType.Kind(),
			"Path %s: expected boolean, got %s", path, actualType.Kind())
	case "object":
		assert.Equal(t, reflect.Map, actualType.Kind(),
			"Path %s: expected object, got %s", path, actualType.Kind())
	case "array":
		assert.Equal(t, reflect.Slice, actualType.Kind(),
			"Path %s: expected array, got %s", path, actualType.Kind())
	case "null":
		assert.Nil(t, actual, "Path %s: expected null, got %v", path, actual)
	default:
		// Custom type validation could be added here
		t.Logf("Unknown type descriptor: %s at path %s", descriptor, path)
	}
}

// GRPCContractTester provides contract testing for gRPC services
type GRPCContractTester struct {
	t    *testing.T
	conn *grpc.ClientConn
}

// NewGRPCContractTester creates a new gRPC contract tester
func NewGRPCContractTester(t *testing.T, conn *grpc.ClientConn) *GRPCContractTester {
	return &GRPCContractTester{
		t:    t,
		conn: conn,
	}
}

// GRPCContractTest represents a gRPC contract test
type GRPCContractTest struct {
	Name         string
	Description  string
	Method       string // Full method name, e.g., "/health.v1.HealthService/Check"
	Request      interface{}
	ExpectedCode codes.Code
	ResponseType interface{}
	Setup        func(*testing.T)
	Cleanup      func(*testing.T)
}

// RunGRPCTest executes a gRPC contract test
func (gct *GRPCContractTester) RunGRPCTest(test GRPCContractTest) {
	gct.t.Run(test.Name, func(t *testing.T) {
		// Setup
		if test.Setup != nil {
			test.Setup(t)
		}

		// Cleanup
		if test.Cleanup != nil {
			defer test.Cleanup(t)
		}

		ctx := context.Background()

		// Make gRPC call
		err := gct.conn.Invoke(ctx, test.Method, test.Request, test.ResponseType)

		// Validate response
		if test.ExpectedCode == codes.OK {
			assert.NoError(t, err, "gRPC call should succeed")
		} else {
			assert.Error(t, err, "gRPC call should fail")
			if err != nil {
				st, ok := status.FromError(err)
				assert.True(t, ok, "Error should be a gRPC status")
				if ok {
					assert.Equal(t, test.ExpectedCode, st.Code(),
						"Expected gRPC code %s, got %s", test.ExpectedCode, st.Code())
				}
			}
		}
	})
}

// APIContractSuite provides a comprehensive API contract test suite
type APIContractSuite struct {
	t      *testing.T
	router *gin.Engine
}

// NewAPIContractSuite creates a new API contract test suite
func NewAPIContractSuite(t *testing.T) *APIContractSuite {
	router := gin.New()
	routes.SetupRestRoutes(router)

	return &APIContractSuite{
		t:      t,
		router: router,
	}
}

// RunHealthCheckContract tests the health check API contract
func (acs *APIContractSuite) RunHealthCheckContract() {
	tester := NewContractTester(acs.t, acs.router)

	tests := []ContractTest{
		{
			Name:        "HealthCheck_Liveness",
			Description: "Health check liveness endpoint should return 200 OK",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/health/live",
			},
			Response: ContractResponse{
				StatusCode:  200,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"status": "string",
				},
			},
		},
		{
			Name:        "HealthCheck_Readiness",
			Description: "Health check readiness endpoint should return health status",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/health/ready",
			},
			Response: ContractResponse{
				StatusCode:  200,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"status": "string",
					"checks": map[string]interface{}{
						"database": map[string]interface{}{
							"status": "string",
						},
						"cache": map[string]interface{}{
							"status": "string",
						},
					},
				},
			},
		},
	}

	tester.RunTests(tests)
}

// RunUserAPIContract tests the user API contract
func (acs *APIContractSuite) RunUserAPIContract() {
	tester := NewContractTester(acs.t, acs.router)

	tests := []ContractTest{
		{
			Name:        "CreateUser_Success",
			Description: "Create user should accept valid user data",
			Request: ContractRequest{
				Method: "POST",
				Path:   "/api/v1/users",
				Body: map[string]interface{}{
					"email":      "test@example.com",
					"username":   "testuser",
					"first_name": "Test",
					"last_name":  "User",
					"password":   "securepassword123",
				},
			},
			Response: ContractResponse{
				StatusCode:  201,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"id":         "string",
					"email":      "string",
					"username":   "string",
					"first_name": "string",
					"last_name":  "string",
					"status":     "string",
					"created_at": "string",
					"updated_at": "string",
				},
			},
		},
		{
			Name:        "CreateUser_ValidationError",
			Description: "Create user should return validation error for invalid data",
			Request: ContractRequest{
				Method: "POST",
				Path:   "/api/v1/users",
				Body: map[string]interface{}{
					"email": "invalid-email", // Invalid email
				},
			},
			Response: ContractResponse{
				StatusCode:  400,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":    "string",
						"message": "string",
						"details": []interface{}{
							map[string]interface{}{
								"field":   "string",
								"message": "string",
							},
						},
					},
				},
			},
		},
		{
			Name:        "GetUser_Success",
			Description: "Get user should return user data for valid ID",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users/123e4567-e89b-12d3-a456-426614174000",
			},
			Response: ContractResponse{
				StatusCode:  200,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"id":         "string",
					"email":      "string",
					"username":   "string",
					"first_name": "string",
					"last_name":  "string",
					"status":     "string",
					"created_at": "string",
					"updated_at": "string",
				},
			},
		},
		{
			Name:        "GetUser_NotFound",
			Description: "Get user should return 404 for non-existent user",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users/non-existent-id",
			},
			Response: ContractResponse{
				StatusCode:  404,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":    "string",
						"message": "string",
					},
				},
			},
		},
	}

	tester.RunTests(tests)
}

// RunAllContracts executes all API contract tests
func (acs *APIContractSuite) RunAllContracts() {
	acs.t.Run("HealthCheckContract", func(t *testing.T) {
		acs.RunHealthCheckContract()
	})

	acs.t.Run("UserAPIContract", func(t *testing.T) {
		acs.RunUserAPIContract()
	})
}
