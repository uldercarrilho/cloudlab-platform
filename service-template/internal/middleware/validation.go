package middleware

import (
	"net/http"
	"reflect"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/go-playground/validator/v10"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/types"
)

// CustomValidator extends the default validator with custom validation rules
type CustomValidator struct {
	validator *validator.Validate
}

// NewCustomValidator creates a new custom validator with registered validation rules
func NewCustomValidator() *CustomValidator {
	v := validator.New()

	// Register custom validation rules
	v.RegisterValidation("not_empty_string", validateNotEmptyString)
	v.RegisterValidation("uuid", validateUUID)
	v.RegisterValidation("slug", validateSlug)
	v.RegisterValidation("email_domain", validateEmailDomain)

	// Register custom tag name function for better error messages
	v.RegisterTagNameFunc(func(fld reflect.StructField) string {
		name := strings.SplitN(fld.Tag.Get("json"), ",", 2)[0]
		if name == "-" {
			return ""
		}
		return name
	})

	return &CustomValidator{validator: v}
}

// Validate validates a struct using the custom validator
func (cv *CustomValidator) Validate(i interface{}) error {
	return cv.validator.Struct(i)
}

// ValidationMiddleware provides JSON validation for request bodies
func ValidationMiddleware() gin.HandlerFunc {
	validator := NewCustomValidator()

	return func(c *gin.Context) {
		// Only validate JSON requests
		if c.Request.Method == "POST" || c.Request.Method == "PUT" || c.Request.Method == "PATCH" {
			contentType := c.GetHeader("Content-Type")
			if strings.Contains(contentType, "application/json") {
				// Set validator in context for handlers to use
				c.Set("validator", validator)
			}
		}

		c.Next()
	}
}

// ValidateJSON validates a JSON request body against a struct
func ValidateJSON(c *gin.Context, obj interface{}) (*types.ValidationErrorResponse, error) {
	validator, exists := c.Get("validator")
	if !exists {
		// Fallback to basic validation
		return nil, c.ShouldBindJSON(obj)
	}

	customValidator, ok := validator.(*CustomValidator)
	if !ok {
		return nil, c.ShouldBindJSON(obj)
	}

	// Bind JSON first
	if err := c.ShouldBindJSON(obj); err != nil {
		return nil, err
	}

	// Then validate with custom rules
	if err := customValidator.Validate(obj); err != nil {
		return formatValidationError(err), nil
	}

	return nil, nil
}

// formatValidationError formats validation errors into a structured response
func formatValidationError(err error) *types.ValidationErrorResponse {
	if validationErrors, ok := err.(validator.ValidationErrors); ok {
		var details []types.ValidationError

		for _, e := range validationErrors {
			detail := types.ValidationError{
				Field:   e.Field(),
				Tag:     e.Tag(),
				Value:   e.Value().(string),
				Message: getValidationMessage(e),
			}
			details = append(details, detail)
		}

		return &types.ValidationErrorResponse{
			Error:   "validation_error",
			Message: "Request validation failed",
			Details: details,
		}
	}

	return nil
}

// getValidationMessage returns a human-readable validation message
func getValidationMessage(e validator.FieldError) string {
	switch e.Tag() {
	case "required":
		return "This field is required"
	case "min":
		return "Value is too short"
	case "max":
		return "Value is too long"
	case "email":
		return "Invalid email format"
	case "url":
		return "Invalid URL format"
	case "uuid":
		return "Invalid UUID format"
	case "slug":
		return "Invalid slug format (use lowercase letters, numbers, and hyphens)"
	case "email_domain":
		return "Invalid email domain"
	case "not_empty_string":
		return "String cannot be empty"
	case "oneof":
		return "Value must be one of: " + e.Param()
	default:
		return "Invalid value"
	}
}

// Custom validation functions

func validateNotEmptyString(fl validator.FieldLevel) bool {
	value := fl.Field().String()
	return strings.TrimSpace(value) != ""
}

func validateUUID(fl validator.FieldLevel) bool {
	value := fl.Field().String()
	// Basic UUID validation (36 characters with hyphens in correct positions)
	if len(value) != 36 {
		return false
	}

	// Check for hyphens at positions 8, 13, 18, 23
	expectedHyphens := []int{8, 13, 18, 23}
	for _, pos := range expectedHyphens {
		if value[pos] != '-' {
			return false
		}
	}

	return true
}

func validateSlug(fl validator.FieldLevel) bool {
	value := fl.Field().String()
	if value == "" {
		return false
	}

	// Slug should only contain lowercase letters, numbers, and hyphens
	// Should not start or end with hyphen
	if strings.HasPrefix(value, "-") || strings.HasSuffix(value, "-") {
		return false
	}

	for _, char := range value {
		if !((char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') || char == '-') {
			return false
		}
	}

	return true
}

func validateEmailDomain(fl validator.FieldLevel) bool {
	value := fl.Field().String()
	if value == "" {
		return false
	}

	// Check if email has a valid domain
	parts := strings.Split(value, "@")
	if len(parts) != 2 {
		return false
	}

	domain := parts[1]
	if domain == "" {
		return false
	}

	// Basic domain validation (contains at least one dot)
	return strings.Contains(domain, ".")
}

// RespondWithValidationError sends a validation error response
func RespondWithValidationError(c *gin.Context, err error) {
	// This function is not used in the current implementation
	// Validation errors are handled directly in handlers
	c.JSON(http.StatusBadRequest, gin.H{
		"error":      "validation_error",
		"message":    "Request validation failed",
		"details":    err.Error(),
		"request_id": GetRequestID(c),
	})
}
