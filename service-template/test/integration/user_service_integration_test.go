// Package integration provides integration tests using TestContainers
package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/repositories"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/services"
	"github.com/uldercarrilho/cloudlab/platform/service-template/test/utils"
)

// UserServiceIntegrationTestSuite tests user service with real database
type UserServiceIntegrationTestSuite struct {
	utils.TestSuite
	env         *TestEnvironment
	userRepo    repositories.UserRepository
	userService *services.UserService
}

// SetupSuite initializes the test environment
func (suite *UserServiceIntegrationTestSuite) SetupSuite() {
	suite.env = NewTestEnvironment(suite.T())

	// Initialize repositories and services
	suite.userRepo = repositories.NewUserRepository(suite.env.DatabaseManager.GetPostgres())
	suite.userService = services.NewUserService(suite.userRepo, suite.env.CacheManager)

	// Wait for all services to be ready
	suite.env.WaitForHealthy(30 * suite.T().Deadline())
}

// SetupTest resets the database state before each test
func (suite *UserServiceIntegrationTestSuite) SetupTest() {
	suite.TestSuite.SetupTest()
	suite.env.ResetAll()
}

// TestCreateUser_Success tests successful user creation
func (suite *UserServiceIntegrationTestSuite) TestCreateUser_Success() {
	// Arrange
	req := &services.CreateUserRequest{
		Email:     "newuser@example.com",
		Username:  "newuser",
		FirstName: "New",
		LastName:  "User",
		Password:  "securepassword123",
		Profile: map[string]interface{}{
			"preferences": map[string]interface{}{
				"theme":         "dark",
				"notifications": true,
			},
		},
	}

	// Act
	user, err := suite.userService.CreateUser(suite.Context(), req)

	// Assert
	require.NoError(suite.T(), err)
	require.NotNil(suite.T(), user)

	assert.Equal(suite.T(), req.Email, user.Email)
	assert.Equal(suite.T(), req.Username, user.Username)
	assert.Equal(suite.T(), req.FirstName, user.FirstName)
	assert.Equal(suite.T(), req.LastName, user.LastName)
	assert.NotEmpty(suite.T(), user.ID)
	assert.NotEmpty(suite.T(), user.PasswordHash)
	assert.NotEqual(suite.T(), req.Password, user.PasswordHash) // Password should be hashed
	assert.Equal(suite.T(), domain.UserStatusActive, user.Status)

	timeHelper := utils.NewTimeTestHelper(suite.T())
	timeHelper.AssertTimeRecent(user.CreatedAt)
	timeHelper.AssertTimeRecent(user.UpdatedAt)

	// Verify user was saved to database
	savedUser, err := suite.userRepo.GetByID(suite.Context(), user.ID)
	require.NoError(suite.T(), err)
	assert.Equal(suite.T(), user.Email, savedUser.Email)

	// Verify database state
	suite.env.AssertDatabaseState("users", 1)
}

// TestCreateUser_DuplicateEmail tests creation with duplicate email
func (suite *UserServiceIntegrationTestSuite) TestCreateUser_DuplicateEmail() {
	// Arrange - Create first user
	req1 := &services.CreateUserRequest{
		Email:     "duplicate@example.com",
		Username:  "user1",
		FirstName: "User",
		LastName:  "One",
		Password:  "password123",
	}

	_, err := suite.userService.CreateUser(suite.Context(), req1)
	require.NoError(suite.T(), err)

	// Act - Try to create user with same email
	req2 := &services.CreateUserRequest{
		Email:     "duplicate@example.com", // Same email
		Username:  "user2",                 // Different username
		FirstName: "User",
		LastName:  "Two",
		Password:  "password456",
	}

	user, err := suite.userService.CreateUser(suite.Context(), req2)

	// Assert
	assert.Error(suite.T(), err)
	assert.Nil(suite.T(), user)
	assert.Contains(suite.T(), err.Error(), "email")

	// Should still only have one user
	suite.env.AssertDatabaseState("users", 1)
}

// TestGetUser_Success tests successful user retrieval
func (suite *UserServiceIntegrationTestSuite) TestGetUser_Success() {
	// Arrange - Create a user first
	createReq := &services.CreateUserRequest{
		Email:     "getuser@example.com",
		Username:  "getuser",
		FirstName: "Get",
		LastName:  "User",
		Password:  "password123",
	}

	createdUser, err := suite.userService.CreateUser(suite.Context(), createReq)
	require.NoError(suite.T(), err)

	// Act
	user, err := suite.userService.GetUser(suite.Context(), createdUser.ID)

	// Assert
	require.NoError(suite.T(), err)
	require.NotNil(suite.T(), user)

	assert.Equal(suite.T(), createdUser.ID, user.ID)
	assert.Equal(suite.T(), createdUser.Email, user.Email)
	assert.Equal(suite.T(), createdUser.Username, user.Username)
	assert.Equal(suite.T(), createdUser.FirstName, user.FirstName)
	assert.Equal(suite.T(), createdUser.LastName, user.LastName)
}

// TestGetUser_NotFound tests user retrieval with non-existent ID
func (suite *UserServiceIntegrationTestSuite) TestGetUser_NotFound() {
	// Act
	user, err := suite.userService.GetUser(suite.Context(), "non-existent-id")

	// Assert
	assert.Error(suite.T(), err)
	assert.Nil(suite.T(), user)
}

// TestUpdateUser_Success tests successful user update
func (suite *UserServiceIntegrationTestSuite) TestUpdateUser_Success() {
	// Arrange - Create a user first
	createReq := &services.CreateUserRequest{
		Email:     "updateuser@example.com",
		Username:  "updateuser",
		FirstName: "Update",
		LastName:  "User",
		Password:  "password123",
	}

	createdUser, err := suite.userService.CreateUser(suite.Context(), createReq)
	require.NoError(suite.T(), err)

	// Act - Update the user
	updateReq := &services.UpdateUserRequest{
		FirstName: "Updated",
		LastName:  "Name",
		Profile: map[string]interface{}{
			"bio": "Updated bio",
		},
	}

	updatedUser, err := suite.userService.UpdateUser(suite.Context(), createdUser.ID, updateReq)

	// Assert
	require.NoError(suite.T(), err)
	require.NotNil(suite.T(), updatedUser)

	assert.Equal(suite.T(), createdUser.ID, updatedUser.ID)
	assert.Equal(suite.T(), createdUser.Email, updatedUser.Email) // Should not change
	assert.Equal(suite.T(), updateReq.FirstName, updatedUser.FirstName)
	assert.Equal(suite.T(), updateReq.LastName, updatedUser.LastName)

	timeHelper := utils.NewTimeTestHelper(suite.T())
	timeHelper.AssertTimeRecent(updatedUser.UpdatedAt)

	// Verify changes were persisted
	retrievedUser, err := suite.userService.GetUser(suite.Context(), createdUser.ID)
	require.NoError(suite.T(), err)
	assert.Equal(suite.T(), updatedUser.FirstName, retrievedUser.FirstName)
	assert.Equal(suite.T(), updatedUser.LastName, retrievedUser.LastName)
}

// TestDeleteUser_Success tests successful user deletion
func (suite *UserServiceIntegrationTestSuite) TestDeleteUser_Success() {
	// Arrange - Create a user first
	createReq := &services.CreateUserRequest{
		Email:     "deleteuser@example.com",
		Username:  "deleteuser",
		FirstName: "Delete",
		LastName:  "User",
		Password:  "password123",
	}

	createdUser, err := suite.userService.CreateUser(suite.Context(), createReq)
	require.NoError(suite.T(), err)

	// Verify user exists
	suite.env.AssertDatabaseState("users", 1)

	// Act
	err = suite.userService.DeleteUser(suite.Context(), createdUser.ID)

	// Assert
	require.NoError(suite.T(), err)

	// Verify user was deleted
	suite.env.AssertDatabaseState("users", 0)

	// Verify user can't be retrieved
	user, err := suite.userService.GetUser(suite.Context(), createdUser.ID)
	assert.Error(suite.T(), err)
	assert.Nil(suite.T(), user)
}

// TestListUsers_Success tests successful user listing with pagination
func (suite *UserServiceIntegrationTestSuite) TestListUsers_Success() {
	// Arrange - Create multiple users
	users := []*services.CreateUserRequest{
		{
			Email:     "user1@example.com",
			Username:  "user1",
			FirstName: "User",
			LastName:  "One",
			Password:  "password123",
		},
		{
			Email:     "user2@example.com",
			Username:  "user2",
			FirstName: "User",
			LastName:  "Two",
			Password:  "password123",
		},
		{
			Email:     "user3@example.com",
			Username:  "user3",
			FirstName: "User",
			LastName:  "Three",
			Password:  "password123",
		},
	}

	for _, userReq := range users {
		_, err := suite.userService.CreateUser(suite.Context(), userReq)
		require.NoError(suite.T(), err)
	}

	// Act - List users with pagination
	listReq := &services.ListUsersRequest{
		Limit:  2,
		Offset: 0,
		Filter: repositories.UserFilter{
			Status: domain.UserStatusActive,
		},
	}

	response, err := suite.userService.ListUsers(suite.Context(), listReq)

	// Assert
	require.NoError(suite.T(), err)
	require.NotNil(suite.T(), response)

	assert.Equal(suite.T(), 2, len(response.Users))
	assert.Equal(suite.T(), int64(3), response.Total)
	assert.True(suite.T(), response.HasMore)

	// Test second page
	listReq.Offset = 2
	response2, err := suite.userService.ListUsers(suite.Context(), listReq)
	require.NoError(suite.T(), err)

	assert.Equal(suite.T(), 1, len(response2.Users))
	assert.Equal(suite.T(), int64(3), response2.Total)
	assert.False(suite.T(), response2.HasMore)
}

// TestCacheIntegration tests that user service properly uses cache
func (suite *UserServiceIntegrationTestSuite) TestCacheIntegration() {
	// Arrange - Create a user
	createReq := &services.CreateUserRequest{
		Email:     "cacheuser@example.com",
		Username:  "cacheuser",
		FirstName: "Cache",
		LastName:  "User",
		Password:  "password123",
	}

	createdUser, err := suite.userService.CreateUser(suite.Context(), createReq)
	require.NoError(suite.T(), err)

	// Act - Get user (should cache the result)
	user1, err := suite.userService.GetUser(suite.Context(), createdUser.ID)
	require.NoError(suite.T(), err)

	// Verify cache key exists
	cacheKey := "user:" + createdUser.ID
	suite.env.AssertCacheKey(cacheKey, true)

	// Act - Get user again (should use cache)
	user2, err := suite.userService.GetUser(suite.Context(), createdUser.ID)
	require.NoError(suite.T(), err)

	// Assert - Both results should be identical
	assert.Equal(suite.T(), user1.ID, user2.ID)
	assert.Equal(suite.T(), user1.Email, user2.Email)
	assert.Equal(suite.T(), user1.Username, user2.Username)
}

// TestConcurrentOperations tests concurrent user operations
func (suite *UserServiceIntegrationTestSuite) TestConcurrentOperations() {
	// This test verifies that concurrent operations work correctly
	// and don't cause race conditions or deadlocks

	const numGoroutines = 10
	results := make(chan error, numGoroutines)

	// Act - Create users concurrently
	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			req := &services.CreateUserRequest{
				Email:     fmt.Sprintf("concurrent%d@example.com", id),
				Username:  fmt.Sprintf("concurrent%d", id),
				FirstName: "Concurrent",
				LastName:  "User",
				Password:  "password123",
			}

			_, err := suite.userService.CreateUser(context.Background(), req)
			results <- err
		}(i)
	}

	// Assert - All operations should succeed
	for i := 0; i < numGoroutines; i++ {
		err := <-results
		assert.NoError(suite.T(), err)
	}

	// Verify all users were created
	suite.env.AssertDatabaseState("users", numGoroutines)
}

// Run the integration test suite
func TestUserServiceIntegrationSuite(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	suite.Run(t, new(UserServiceIntegrationTestSuite))
}
