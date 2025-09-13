// Package contract provides comprehensive contract tests for the API
package contract

import (
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/suite"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/routes"
	"github.com/uldercarrilho/cloudlab/platform/service-template/test/utils"
)

// APIContractTestSuite provides comprehensive API contract testing
type APIContractTestSuite struct {
	utils.TestSuite
	router *gin.Engine
	tester *ContractTester
}

// SetupSuite initializes the test suite
func (suite *APIContractTestSuite) SetupSuite() {
	gin.SetMode(gin.TestMode)
	suite.router = gin.New()
	routes.SetupRestRoutes(suite.router)
	suite.tester = NewContractTester(suite.T(), suite.router)
}

// TestHealthCheckContract tests the health check API contract
func (suite *APIContractTestSuite) TestHealthCheckContract() {
	tests := []ContractTest{
		{
			Name:        "HealthCheck_Liveness_Success",
			Description: "Liveness endpoint should return 200 OK with status",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/health/live",
			},
			Response: ContractResponse{
				StatusCode:  200,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"status":    "string",
					"timestamp": "string",
				},
			},
		},
		{
			Name:        "HealthCheck_Readiness_Success",
			Description: "Readiness endpoint should return health status with checks",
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
					"timestamp": "string",
				},
			},
		},
		{
			Name:        "HealthCheck_Metrics",
			Description: "Metrics endpoint should return Prometheus metrics",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/metrics",
			},
			Response: ContractResponse{
				StatusCode:  200,
				ContentType: "text/plain",
			},
		},
	}

	suite.tester.RunTests(tests)
}

// TestUserAPIContract tests the user API contract
func (suite *APIContractTestSuite) TestUserAPIContract() {
	tests := []ContractTest{
		{
			Name:        "CreateUser_Success",
			Description: "Create user should accept valid user data and return created user",
			Request: ContractRequest{
				Method: "POST",
				Path:   "/api/v1/users",
				Headers: map[string]string{
					"Content-Type": "application/json",
				},
				Body: map[string]interface{}{
					"email":      "contract-test@example.com",
					"username":   "contracttest",
					"first_name": "Contract",
					"last_name":  "Test",
					"password":   "securepassword123",
					"profile": map[string]interface{}{
						"preferences": map[string]interface{}{
							"theme":         "dark",
							"notifications": true,
						},
					},
				},
			},
			Response: ContractResponse{
				StatusCode:  201,
				ContentType: "application/json",
				Headers: map[string]string{
					"Location": "/api/v1/users/", // Should contain user ID
				},
				BodySchema: map[string]interface{}{
					"id":         "string",
					"email":      "string",
					"username":   "string",
					"first_name": "string",
					"last_name":  "string",
					"profile":    "object",
					"status":     "string",
					"created_at": "string",
					"updated_at": "string",
				},
			},
		},
		{
			Name:        "CreateUser_ValidationError_MissingEmail",
			Description: "Create user should return validation error for missing email",
			Request: ContractRequest{
				Method: "POST",
				Path:   "/api/v1/users",
				Headers: map[string]string{
					"Content-Type": "application/json",
				},
				Body: map[string]interface{}{
					"username":   "testuser",
					"first_name": "Test",
					"last_name":  "User",
					"password":   "password123",
				},
			},
			Response: ContractResponse{
				StatusCode:  400,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":      "string",
						"message":   "string",
						"details":   "array",
						"timestamp": "string",
					},
				},
			},
		},
		{
			Name:        "CreateUser_ValidationError_InvalidEmail",
			Description: "Create user should return validation error for invalid email format",
			Request: ContractRequest{
				Method: "POST",
				Path:   "/api/v1/users",
				Headers: map[string]string{
					"Content-Type": "application/json",
				},
				Body: map[string]interface{}{
					"email":      "invalid-email-format",
					"username":   "testuser",
					"first_name": "Test",
					"last_name":  "User",
					"password":   "password123",
				},
			},
			Response: ContractResponse{
				StatusCode:  400,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":      "string",
						"message":   "string",
						"details":   "array",
						"timestamp": "string",
					},
				},
			},
		},
		{
			Name:        "GetUser_Success",
			Description: "Get user should return user data for valid UUID",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users/123e4567-e89b-12d3-a456-426614174000",
				Headers: map[string]string{
					"Accept": "application/json",
				},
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
					"profile":    "object",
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
				Path:   "/api/v1/users/00000000-0000-0000-0000-000000000000",
			},
			Response: ContractResponse{
				StatusCode:  404,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":      "string",
						"message":   "string",
						"timestamp": "string",
					},
				},
			},
		},
		{
			Name:        "GetUser_InvalidID",
			Description: "Get user should return 400 for invalid UUID format",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users/invalid-uuid",
			},
			Response: ContractResponse{
				StatusCode:  400,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":      "string",
						"message":   "string",
						"timestamp": "string",
					},
				},
			},
		},
		{
			Name:        "UpdateUser_Success",
			Description: "Update user should accept partial updates and return updated user",
			Request: ContractRequest{
				Method: "PUT",
				Path:   "/api/v1/users/123e4567-e89b-12d3-a456-426614174000",
				Headers: map[string]string{
					"Content-Type": "application/json",
				},
				Body: map[string]interface{}{
					"first_name": "Updated",
					"last_name":  "Name",
					"profile": map[string]interface{}{
						"bio": "Updated bio",
					},
				},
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
					"profile":    "object",
					"status":     "string",
					"created_at": "string",
					"updated_at": "string",
				},
			},
		},
		{
			Name:        "DeleteUser_Success",
			Description: "Delete user should return 204 for successful deletion",
			Request: ContractRequest{
				Method: "DELETE",
				Path:   "/api/v1/users/123e4567-e89b-12d3-a456-426614174000",
			},
			Response: ContractResponse{
				StatusCode: 204,
			},
		},
		{
			Name:        "ListUsers_Success",
			Description: "List users should return paginated user list",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users",
				Query: map[string]string{
					"limit":  "10",
					"offset": "0",
					"status": "active",
				},
			},
			Response: ContractResponse{
				StatusCode:  200,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"users": []interface{}{
						map[string]interface{}{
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
					"total":    "number",
					"limit":    "number",
					"offset":   "number",
					"has_more": "boolean",
				},
			},
		},
		{
			Name:        "ListUsers_Pagination",
			Description: "List users should handle pagination parameters",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users",
				Query: map[string]string{
					"limit":  "5",
					"offset": "10",
				},
			},
			Response: ContractResponse{
				StatusCode:  200,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"users":    "array",
					"total":    "number",
					"limit":    "number",
					"offset":   "number",
					"has_more": "boolean",
				},
			},
		},
	}

	suite.tester.RunTests(tests)
}

// TestAPIVersioningContract tests API versioning contract
func (suite *APIContractTestSuite) TestAPIVersioningContract() {
	tests := []ContractTest{
		{
			Name:        "VersionHeader_V1",
			Description: "API should accept version header and route to v1",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/users", // Version-less path
				Headers: map[string]string{
					"API-Version": "v1",
				},
			},
			Response: ContractResponse{
				StatusCode: 200,
				Headers: map[string]string{
					"API-Version": "v1",
				},
			},
		},
		{
			Name:        "AcceptHeader_Versioning",
			Description: "API should accept version via Accept header",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/users",
				Headers: map[string]string{
					"Accept": "application/vnd.cloudlab.v1+json",
				},
			},
			Response: ContractResponse{
				StatusCode: 200,
				Headers: map[string]string{
					"API-Version": "v1",
				},
			},
		},
		{
			Name:        "PathVersion_V1",
			Description: "API should support explicit path versioning",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users",
			},
			Response: ContractResponse{
				StatusCode: 200,
				Headers: map[string]string{
					"API-Version": "v1",
				},
			},
		},
	}

	suite.tester.RunTests(tests)
}

// TestErrorHandlingContract tests error response contracts
func (suite *APIContractTestSuite) TestErrorHandlingContract() {
	tests := []ContractTest{
		{
			Name:        "NotFound_StandardError",
			Description: "404 errors should return standard error format",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/nonexistent",
			},
			Response: ContractResponse{
				StatusCode:  404,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":      "string",
						"message":   "string",
						"timestamp": "string",
					},
				},
			},
		},
		{
			Name:        "MethodNotAllowed_StandardError",
			Description: "405 errors should return standard error format with allowed methods",
			Request: ContractRequest{
				Method: "PATCH",
				Path:   "/api/v1/users/123",
			},
			Response: ContractResponse{
				StatusCode:  405,
				ContentType: "application/json",
				Headers: map[string]string{
					"Allow": "GET,PUT,DELETE", // Allowed methods
				},
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":      "string",
						"message":   "string",
						"timestamp": "string",
					},
				},
			},
		},
		{
			Name:        "UnsupportedMediaType_StandardError",
			Description: "415 errors should return standard error format",
			Request: ContractRequest{
				Method: "POST",
				Path:   "/api/v1/users",
				Headers: map[string]string{
					"Content-Type": "text/plain",
				},
				Body: "plain text body",
			},
			Response: ContractResponse{
				StatusCode:  415,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":      "string",
						"message":   "string",
						"timestamp": "string",
					},
				},
			},
		},
		{
			Name:        "InternalServerError_StandardError",
			Description: "500 errors should return standard error format without sensitive details",
			Setup: func(t *testing.T) {
				// This test would require triggering an internal server error
				// In a real scenario, you might mock a service to return an error
				t.Skip("Skipping internal server error test - requires error injection")
			},
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users/trigger-error",
			},
			Response: ContractResponse{
				StatusCode:  500,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":      "string",
						"message":   "string",
						"timestamp": "string",
						// Should NOT include stack traces or sensitive details
					},
				},
			},
		},
	}

	suite.tester.RunTests(tests)
}

// TestSecurityHeadersContract tests security headers contract
func (suite *APIContractTestSuite) TestSecurityHeadersContract() {
	tests := []ContractTest{
		{
			Name:        "SecurityHeaders_Present",
			Description: "All responses should include security headers",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/health/live",
			},
			Response: ContractResponse{
				StatusCode: 200,
				Headers: map[string]string{
					"X-Content-Type-Options": "nosniff",
					"X-Frame-Options":        "DENY",
					"X-XSS-Protection":       "1; mode=block",
					"Referrer-Policy":        "strict-origin-when-cross-origin",
				},
			},
		},
		{
			Name:        "CORS_Headers",
			Description: "CORS preflight should return appropriate headers",
			Request: ContractRequest{
				Method: "OPTIONS",
				Path:   "/api/v1/users",
				Headers: map[string]string{
					"Origin":                         "https://example.com",
					"Access-Control-Request-Method":  "POST",
					"Access-Control-Request-Headers": "Content-Type,Authorization",
				},
			},
			Response: ContractResponse{
				StatusCode: 204,
				Headers: map[string]string{
					"Access-Control-Allow-Origin":  "*",
					"Access-Control-Allow-Methods": "GET,POST,PUT,DELETE,OPTIONS",
					"Access-Control-Allow-Headers": "Content-Type,Authorization,API-Version",
					"Access-Control-Max-Age":       "86400",
				},
			},
		},
	}

	suite.tester.RunTests(tests)
}

// TestContentNegotiationContract tests content negotiation contract
func (suite *APIContractTestSuite) TestContentNegotiationContract() {
	tests := []ContractTest{
		{
			Name:        "JSON_Default",
			Description: "API should default to JSON response",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users",
			},
			Response: ContractResponse{
				StatusCode:  200,
				ContentType: "application/json",
			},
		},
		{
			Name:        "JSON_ExplicitAccept",
			Description: "API should return JSON when explicitly requested",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users",
				Headers: map[string]string{
					"Accept": "application/json",
				},
			},
			Response: ContractResponse{
				StatusCode:  200,
				ContentType: "application/json",
			},
		},
		{
			Name:        "UnsupportedAccept_NotAcceptable",
			Description: "API should return 406 for unsupported Accept header",
			Request: ContractRequest{
				Method: "GET",
				Path:   "/api/v1/users",
				Headers: map[string]string{
					"Accept": "application/xml",
				},
			},
			Response: ContractResponse{
				StatusCode:  406,
				ContentType: "application/json",
				BodySchema: map[string]interface{}{
					"error": map[string]interface{}{
						"code":      "string",
						"message":   "string",
						"timestamp": "string",
					},
				},
			},
		},
	}

	suite.tester.RunTests(tests)
}

// Run the contract test suite
func TestAPIContractSuite(t *testing.T) {
	suite.Run(t, new(APIContractTestSuite))
}
