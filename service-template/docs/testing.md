# Testing Framework Documentation

This document provides comprehensive guidance on the testing framework, patterns, and best practices implemented in the CloudLab service template.

## Table of Contents

- [Overview](#overview)
- [Testing Types](#testing-types)
- [Test Structure](#test-structure)
- [Unit Testing](#unit-testing)
- [Integration Testing](#integration-testing)
- [Contract Testing](#contract-testing)
- [Performance Testing](#performance-testing)
- [Test Utilities](#test-utilities)
- [Best Practices](#best-practices)
- [Running Tests](#running-tests)
- [CI/CD Integration](#cicd-integration)

## Overview

The CloudLab service template includes a comprehensive testing framework that supports:

- **Unit Testing**: Fast, isolated tests with mocking
- **Integration Testing**: Real database and infrastructure testing
- **Contract Testing**: API compatibility testing
- **Performance Testing**: Load testing and benchmarking
- **Test Utilities**: Common helpers and assertions

### Testing Philosophy

1. **Comprehensive Coverage**: All code paths should be tested
2. **Fast Feedback**: Unit tests provide quick feedback during development
3. **Real Environment Testing**: Integration tests validate real-world scenarios
4. **Contract Enforcement**: API contracts are validated and maintained
5. **Performance Monitoring**: Performance characteristics are measured and tracked

## Testing Types

### 1. Unit Tests (`test/unit/`)
- **Purpose**: Test individual functions and methods in isolation
- **Speed**: Very fast (milliseconds)
- **Dependencies**: Mocked/stubbed
- **Scope**: Single function or method

### 2. Integration Tests (`test/integration/`)
- **Purpose**: Test interactions between components
- **Speed**: Slower (seconds to minutes)
- **Dependencies**: Real databases and services (via TestContainers)
- **Scope**: Multiple components working together

### 3. Contract Tests (`test/contract/`)
- **Purpose**: Verify API contracts and compatibility
- **Speed**: Fast to medium
- **Dependencies**: Mock or real services
- **Scope**: API endpoints and service interfaces

### 4. Performance Tests (`test/performance/`)
- **Purpose**: Measure performance characteristics and load capacity
- **Speed**: Slow (minutes)
- **Dependencies**: Real or simulated load
- **Scope**: System performance under load

## Test Structure

```
test/
├── utils/                 # Common testing utilities
│   └── testutils.go      # Test helpers and assertions
├── mocks/                 # Mock implementations
│   ├── repository_mocks.go
│   └── service_mocks.go
├── unit/                  # Unit tests
│   └── *_test.go
├── integration/           # Integration tests
│   ├── testcontainers.go # TestContainers setup
│   └── *_integration_test.go
├── contract/              # Contract tests
│   └── contract_testing.go
└── performance/           # Performance tests
    └── load_testing.go
```

## Unit Testing

Unit tests focus on testing individual components in isolation using mocks for dependencies.

### Example Unit Test

```go
func (suite *UserServiceTestSuite) TestCreateUser_Success() {
    // Arrange
    req := &services.CreateUserRequest{
        Email:    "test@example.com",
        Username: "testuser",
        Password: "securepassword123",
    }
    
    // Set up mock expectations
    suite.mockUserRepo.On("GetByEmail", suite.Context(), req.Email).
        Return(nil, repositories.ErrUserNotFound).Once()
    
    suite.mockUserRepo.On("Create", suite.Context(), mock.AnythingOfType("*domain.User")).
        Return(nil).Once()
    
    // Act
    result, err := suite.userService.CreateUser(suite.Context(), req)
    
    // Assert
    require.NoError(suite.T(), err)
    require.NotNil(suite.T(), result)
    assert.Equal(suite.T(), req.Email, result.Email)
}
```

### Unit Testing Best Practices

1. **Use Test Suites**: Organize related tests using testify suites
2. **Mock External Dependencies**: Use mocks for databases, APIs, etc.
3. **Test Error Conditions**: Verify error handling paths
4. **Use Table-Driven Tests**: For testing multiple scenarios
5. **Verify Mock Expectations**: Ensure all mocks are called as expected

### Mock Usage

```go
// Setting up mocks
suite.mockUserRepo = new(mocks.MockUserRepository)
suite.mockCache = new(mocks.MockCacheService)

// Setting expectations
suite.mockUserRepo.On("GetByID", ctx, userID).Return(user, nil).Once()
suite.mockCache.On("Set", ctx, key, value, ttl).Return(nil).Once()

// Verifying expectations
suite.mockUserRepo.AssertExpectations(suite.T())
```

## Integration Testing

Integration tests use TestContainers to run real database and infrastructure services.

### TestContainers Setup

```go
env := NewTestEnvironment(t)
defer env.Cleanup()

// Access real services
db := env.DB
redisClient := env.RedisClient
kafkaBrokers := env.GetKafkaBrokers()
```

### Example Integration Test

```go
func (suite *UserServiceIntegrationTestSuite) TestCreateUser_Success() {
    // Arrange - uses real database
    req := &services.CreateUserRequest{
        Email:    "integration@example.com",
        Username: "integrationuser",
        Password: "password123",
    }
    
    // Act
    user, err := suite.userService.CreateUser(suite.Context(), req)
    
    // Assert
    require.NoError(suite.T(), err)
    
    // Verify in database
    savedUser, err := suite.userRepo.GetByID(suite.Context(), user.ID)
    require.NoError(suite.T(), err)
    assert.Equal(suite.T(), user.Email, savedUser.Email)
}
```

### Integration Testing Best Practices

1. **Use TestContainers**: Ensures consistent test environment
2. **Reset State**: Clean database between tests
3. **Test Real Interactions**: Verify actual database operations
4. **Test Transactions**: Verify transaction behavior
5. **Test Concurrency**: Test concurrent access patterns

## Contract Testing

Contract tests verify that APIs maintain their contracts and remain compatible.

### API Contract Testing

```go
func (acs *APIContractSuite) RunUserAPIContract() {
    tests := []ContractTest{
        {
            Name: "CreateUser_Success",
            Request: ContractRequest{
                Method: "POST",
                Path:   "/api/v1/users",
                Body: map[string]interface{}{
                    "email":    "test@example.com",
                    "username": "testuser",
                },
            },
            Response: ContractResponse{
                StatusCode:  201,
                ContentType: "application/json",
                BodySchema: map[string]interface{}{
                    "id":       "string",
                    "email":    "string",
                    "username": "string",
                },
            },
        },
    }
    
    tester := NewContractTester(suite.T(), suite.router)
    tester.RunTests(tests)
}
```

### Contract Testing Best Practices

1. **Define Clear Schemas**: Specify expected request/response formats
2. **Version Your Contracts**: Track changes over time
3. **Test Error Scenarios**: Verify error response formats
4. **Validate Headers**: Check required headers and content types
5. **Test All Endpoints**: Cover all public API endpoints

## Performance Testing

Performance tests measure system behavior under load and identify bottlenecks.

### Load Testing Example

```go
func (pts *PerformanceTestSuite) RunHealthCheckLoadTest() *LoadTestResult {
    config := LoadTestConfig{
        URL:      "/health/live",
        Method:   "GET",
        Rate:     vegeta.Rate{Freq: 100, Per: time.Second}, // 100 RPS
        Duration: 30 * time.Second,
        
        // Success criteria
        MaxLatencyP95:  100 * time.Millisecond,
        MinSuccessRate: 0.99,
    }
    
    return pts.loadTester.RunLoadTest(config)
}
```

### Benchmark Testing

```go
func BenchmarkCreateUser(b *testing.B) {
    helper := utils.NewHTTPTestHelper(b, router)
    
    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        body := map[string]interface{}{
            "email":    fmt.Sprintf("benchmark%d@example.com", i),
            "username": fmt.Sprintf("user%d", i),
        }
        
        recorder := helper.POST("/api/v1/users", body)
        if recorder.Code != http.StatusCreated {
            b.Errorf("Expected status 201, got %d", recorder.Code)
        }
    }
}
```

### Performance Testing Best Practices

1. **Set Success Criteria**: Define acceptable performance thresholds
2. **Test Realistic Scenarios**: Use realistic data and access patterns
3. **Monitor Resources**: Track CPU, memory, and database usage
4. **Test Under Load**: Verify behavior under sustained load
5. **Profile Bottlenecks**: Identify and optimize slow components

## Test Utilities

The test utilities provide common functionality for all test types.

### HTTP Testing Utilities

```go
helper := utils.NewHTTPTestHelper(t, router)

// Make requests
recorder := helper.GET("/api/v1/users")
recorder = helper.POST("/api/v1/users", requestBody)

// Assertions
helper.AssertStatus(recorder, http.StatusOK)
helper.AssertJSONResponse(recorder, expectedResponse)
```

### Database Testing Utilities

```go
dbHelper := utils.NewDatabaseTestHelper(t, db)

// Execute queries
rows := dbHelper.ExecQuery("SELECT * FROM users WHERE email = ?", email)

// Assertions
dbHelper.AssertRowCount("users", 5)
dbHelper.TruncateTable("users")
```

### Time Testing Utilities

```go
timeHelper := utils.NewTimeTestHelper(t)

// Assertions
timeHelper.AssertTimeRecent(user.CreatedAt)
timeHelper.AssertTimeClose(expected, actual, time.Second)
```

## Best Practices

### General Testing Principles

1. **AAA Pattern**: Arrange, Act, Assert
2. **Descriptive Test Names**: Clearly describe what is being tested
3. **Single Responsibility**: One assertion per test when possible
4. **Independent Tests**: Tests should not depend on each other
5. **Deterministic**: Tests should produce consistent results

### Test Organization

```go
// Good test organization
func TestUserService_CreateUser(t *testing.T) {
    t.Run("Success", func(t *testing.T) {
        // Test successful creation
    })
    
    t.Run("DuplicateEmail", func(t *testing.T) {
        // Test duplicate email error
    })
    
    t.Run("InvalidInput", func(t *testing.T) {
        // Test validation errors
    })
}
```

### Error Testing

```go
// Always test error conditions
func TestCreateUser_DatabaseError(t *testing.T) {
    mockRepo.On("Create", mock.Anything, mock.Anything).
        Return(errors.New("database connection failed"))
    
    result, err := service.CreateUser(ctx, req)
    
    assert.Error(t, err)
    assert.Nil(t, result)
    assert.Contains(t, err.Error(), "database")
}
```

### Mock Management

```go
func (suite *TestSuite) SetupTest() {
    // Reset mocks for each test
    suite.mockRepo = new(mocks.MockRepository)
    suite.service = NewService(suite.mockRepo)
}

func (suite *TestSuite) TearDownTest() {
    // Verify all expectations were met
    suite.mockRepo.AssertExpectations(suite.T())
}
```

## Running Tests

### Local Development

```bash
# Run all tests
make test

# Run unit tests only
go test ./test/unit/...

# Run integration tests
go test ./test/integration/...

# Run with coverage
make coverage

# Run specific test
go test -run TestUserService_CreateUser ./test/unit/

# Run benchmarks
go test -bench=. ./test/performance/

# Run with race detection
go test -race ./...
```

### Test Categories

```bash
# Short tests (unit tests)
go test -short ./...

# Long tests (integration tests)
go test -run Integration ./...

# Performance tests
go test -run Performance ./...

# Contract tests
go test -run Contract ./...
```

### Environment Variables

```bash
# Skip integration tests
SKIP_INTEGRATION_TESTS=true go test ./...

# Run against specific database
TEST_DB_HOST=localhost TEST_DB_PORT=5432 go test ./test/integration/...

# Enable verbose logging
TEST_VERBOSE=true go test ./...
```

## CI/CD Integration

### GitHub Actions Example

```yaml
name: Tests
on: [push, pull_request]

jobs:
  unit-tests:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-go@v3
        with:
          go-version: 1.21
      - run: make test
      - run: make coverage
      
  integration-tests:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:15
        env:
          POSTGRES_PASSWORD: test
    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-go@v3
        with:
          go-version: 1.21
      - run: go test ./test/integration/...

  performance-tests:
    runs-on: ubuntu-latest
    if: github.event_name == 'schedule'
    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-go@v3
        with:
          go-version: 1.21
      - run: go test ./test/performance/...
```

### Test Coverage Requirements

- **Unit Tests**: Minimum 80% coverage
- **Integration Tests**: Cover all major user flows
- **Contract Tests**: Cover all public APIs
- **Performance Tests**: Run on schedule and major releases

## Troubleshooting

### Common Issues

1. **TestContainers Timeout**
   - Increase timeout values
   - Check Docker availability
   - Verify container images are accessible

2. **Mock Expectations Not Met**
   - Check mock setup in SetupTest
   - Verify AssertExpectations is called
   - Review call parameters and types

3. **Race Conditions in Tests**
   - Use proper synchronization
   - Avoid shared state between tests
   - Use test-specific data

4. **Performance Test Variability**
   - Run multiple iterations
   - Use appropriate warm-up periods
   - Consider system load during testing

### Debug Tips

```go
// Add debug logging to tests
t.Logf("Testing with user ID: %s", userID)

// Print mock call history
fmt.Printf("Mock calls: %+v\n", mockRepo.Calls)

// Use testify's require for failing fast
require.NoError(t, err) // Stops test on error
assert.NoError(t, err)  // Continues test execution
```

## Examples and Templates

### Test Template

```go
package example

import (
    "testing"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
)

func TestExample(t *testing.T) {
    // Arrange
    input := "test input"
    expected := "expected output"
    
    // Act
    result := FunctionUnderTest(input)
    
    // Assert
    require.NoError(t, err)
    assert.Equal(t, expected, result)
}
```

### Suite Template

```go
type ExampleTestSuite struct {
    suite.Suite
    // Test fixtures
}

func (suite *ExampleTestSuite) SetupSuite() {
    // One-time setup
}

func (suite *ExampleTestSuite) SetupTest() {
    // Before each test
}

func (suite *ExampleTestSuite) TestExample() {
    // Test implementation
}

func TestExampleSuite(t *testing.T) {
    suite.Run(t, new(ExampleTestSuite))
}
```

This comprehensive testing framework provides the foundation for maintaining high code quality and ensuring reliable service behavior across all scenarios.
