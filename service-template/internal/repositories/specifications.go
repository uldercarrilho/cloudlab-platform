package repositories

import (
	"fmt"
	"strings"
)

// BaseSpecification provides common functionality for all specifications
type BaseSpecification struct {
	whereClause string
	params      []interface{}
}

// ToSQL converts the specification to SQL WHERE clause
func (s *BaseSpecification) ToSQL() (string, []interface{}, error) {
	if s.whereClause == "" {
		return "", nil, fmt.Errorf("empty specification")
	}
	return s.whereClause, s.params, nil
}

// And combines this specification with another using AND
func (s *BaseSpecification) And(other Specification) Specification {
	otherSQL, otherParams, err := other.ToSQL()
	if err != nil {
		return &BaseSpecification{} // Return empty spec on error
	}

	return &BaseSpecification{
		whereClause: fmt.Sprintf("(%s) AND (%s)", s.whereClause, otherSQL),
		params:      append(s.params, otherParams...),
	}
}

// Or combines this specification with another using OR
func (s *BaseSpecification) Or(other Specification) Specification {
	otherSQL, otherParams, err := other.ToSQL()
	if err != nil {
		return &BaseSpecification{} // Return empty spec on error
	}

	return &BaseSpecification{
		whereClause: fmt.Sprintf("(%s) OR (%s)", s.whereClause, otherSQL),
		params:      append(s.params, otherParams...),
	}
}

// Not negates this specification
func (s *BaseSpecification) Not() Specification {
	return &BaseSpecification{
		whereClause: fmt.Sprintf("NOT (%s)", s.whereClause),
		params:      s.params,
	}
}

// FieldSpecification represents a specification for a single field
type FieldSpecification struct {
	BaseSpecification
	field    string
	operator string
	value    interface{}
}

// NewFieldSpecification creates a new field specification
func NewFieldSpecification(field, operator string, value interface{}) *FieldSpecification {
	placeholder := "$1"
	return &FieldSpecification{
		BaseSpecification: BaseSpecification{
			whereClause: fmt.Sprintf("%s %s %s", field, operator, placeholder),
			params:      []interface{}{value},
		},
		field:    field,
		operator: operator,
		value:    value,
	}
}

// CompositeSpecification allows combining multiple specifications
type CompositeSpecification struct {
	BaseSpecification
	specifications []Specification
	operator       string // AND or OR
}

// NewCompositeSpecification creates a new composite specification
func NewCompositeSpecification(operator string, specs ...Specification) *CompositeSpecification {
	var clauses []string
	var params []interface{}
	paramIndex := 1

	for _, spec := range specs {
		sql, specParams, err := spec.ToSQL()
		if err != nil {
			continue // Skip invalid specifications
		}

		// Update parameter placeholders to avoid conflicts
		for i := range specParams {
			placeholder := fmt.Sprintf("$%d", paramIndex+i)
			sql = strings.Replace(sql, fmt.Sprintf("$%d", i+1), placeholder, -1)
		}

		clauses = append(clauses, fmt.Sprintf("(%s)", sql))
		params = append(params, specParams...)
		paramIndex += len(specParams)
	}

	whereClause := strings.Join(clauses, fmt.Sprintf(" %s ", operator))

	return &CompositeSpecification{
		BaseSpecification: BaseSpecification{
			whereClause: whereClause,
			params:      params,
		},
		specifications: specs,
		operator:       operator,
	}
}

// UserSpecifications contains common user specifications
type UserSpecifications struct{}

// NewUserSpecifications creates a new instance of user specifications
func NewUserSpecifications() *UserSpecifications {
	return &UserSpecifications{}
}

// ByEmail creates a specification for finding users by email
func (s *UserSpecifications) ByEmail(email string) Specification {
	return NewFieldSpecification("email", "=", email)
}

// ByStatus creates a specification for finding users by status
func (s *UserSpecifications) ByStatus(status string) Specification {
	return NewFieldSpecification("status", "=", status)
}

// ByName creates a specification for finding users by name (ILIKE for partial matches)
func (s *UserSpecifications) ByName(name string) Specification {
	return NewFieldSpecification("name", "ILIKE", fmt.Sprintf("%%%s%%", name))
}

// Active creates a specification for finding active users
func (s *UserSpecifications) Active() Specification {
	return s.ByStatus("active")
}

// Inactive creates a specification for finding inactive users
func (s *UserSpecifications) Inactive() Specification {
	return s.ByStatus("inactive")
}

// CreatedAfter creates a specification for users created after a specific date
func (s *UserSpecifications) CreatedAfter(date string) Specification {
	return NewFieldSpecification("created_at", ">", date)
}

// CreatedBefore creates a specification for users created before a specific date
func (s *UserSpecifications) CreatedBefore(date string) Specification {
	return NewFieldSpecification("created_at", "<", date)
}

// EmailDomain creates a specification for users with emails from a specific domain
func (s *UserSpecifications) EmailDomain(domain string) Specification {
	return NewFieldSpecification("email", "ILIKE", fmt.Sprintf("%%%s", domain))
}

// SearchSpecifications contains common search-related specifications
type SearchSpecifications struct{}

// NewSearchSpecifications creates a new instance of search specifications
func NewSearchSpecifications() *SearchSpecifications {
	return &SearchSpecifications{}
}

// ByType creates a specification for finding documents by type
func (s *SearchSpecifications) ByType(docType string) Specification {
	return NewFieldSpecification("type", "=", docType)
}

// ByCategory creates a specification for finding documents by category
func (s *SearchSpecifications) ByCategory(category string) Specification {
	return NewFieldSpecification("category", "=", category)
}

// ByStatus creates a specification for finding documents by status
func (s *SearchSpecifications) ByStatus(status string) Specification {
	return NewFieldSpecification("status", "=", status)
}

// Published creates a specification for finding published documents
func (s *SearchSpecifications) Published() Specification {
	return s.ByStatus("published")
}

// ByAuthor creates a specification for finding documents by author
func (s *SearchSpecifications) ByAuthor(authorID string) Specification {
	return NewFieldSpecification("author_id", "=", authorID)
}

// ContentContains creates a specification for documents containing specific content
func (s *SearchSpecifications) ContentContains(text string) Specification {
	return NewFieldSpecification("content", "ILIKE", fmt.Sprintf("%%%s%%", text))
}

// TitleContains creates a specification for documents with title containing specific text
func (s *SearchSpecifications) TitleContains(text string) Specification {
	return NewFieldSpecification("title", "ILIKE", fmt.Sprintf("%%%s%%", text))
}

// HasTag creates a specification for documents with a specific tag
func (s *SearchSpecifications) HasTag(tag string) Specification {
	// For JSONB array operations in PostgreSQL
	return NewFieldSpecification("tags", "@>", fmt.Sprintf(`["%s"]`, tag))
}

// SpecificationBuilder provides a fluent interface for building complex specifications
type SpecificationBuilder struct {
	specs []Specification
}

// NewSpecificationBuilder creates a new specification builder
func NewSpecificationBuilder() *SpecificationBuilder {
	return &SpecificationBuilder{
		specs: make([]Specification, 0),
	}
}

// Add adds a specification to the builder
func (sb *SpecificationBuilder) Add(spec Specification) *SpecificationBuilder {
	sb.specs = append(sb.specs, spec)
	return sb
}

// And builds a specification that combines all added specifications with AND
func (sb *SpecificationBuilder) And() Specification {
	if len(sb.specs) == 0 {
		return &BaseSpecification{whereClause: "1=1"} // Always true
	}
	if len(sb.specs) == 1 {
		return sb.specs[0]
	}
	return NewCompositeSpecification("AND", sb.specs...)
}

// Or builds a specification that combines all added specifications with OR
func (sb *SpecificationBuilder) Or() Specification {
	if len(sb.specs) == 0 {
		return &BaseSpecification{whereClause: "1=0"} // Always false
	}
	if len(sb.specs) == 1 {
		return sb.specs[0]
	}
	return NewCompositeSpecification("OR", sb.specs...)
}

// Clear clears all specifications from the builder
func (sb *SpecificationBuilder) Clear() *SpecificationBuilder {
	sb.specs = make([]Specification, 0)
	return sb
}

// Count returns the number of specifications in the builder
func (sb *SpecificationBuilder) Count() int {
	return len(sb.specs)
}

// SpecificationExecutor provides methods to execute specifications against repositories
type SpecificationExecutor struct {
	baseQuery string
	tableName string
}

// NewSpecificationExecutor creates a new specification executor
func NewSpecificationExecutor(tableName, baseQuery string) *SpecificationExecutor {
	return &SpecificationExecutor{
		baseQuery: baseQuery,
		tableName: tableName,
	}
}

// BuildQuery builds a complete SQL query with the specification
func (se *SpecificationExecutor) BuildQuery(spec Specification, orderBy string, limit, offset int) (string, []interface{}, error) {
	whereClause, params, err := spec.ToSQL()
	if err != nil {
		return "", nil, fmt.Errorf("convert specification to SQL: %w", err)
	}

	query := se.baseQuery

	// Add WHERE clause
	if whereClause != "" {
		query += fmt.Sprintf(" WHERE %s", whereClause)
	}

	// Add ORDER BY clause
	if orderBy != "" {
		query += fmt.Sprintf(" ORDER BY %s", orderBy)
	}

	// Add LIMIT and OFFSET
	paramIndex := len(params) + 1
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT $%d", paramIndex)
		params = append(params, limit)
		paramIndex++
	}

	if offset > 0 {
		query += fmt.Sprintf(" OFFSET $%d", paramIndex)
		params = append(params, offset)
	}

	return query, params, nil
}

// BuildCountQuery builds a COUNT query with the specification
func (se *SpecificationExecutor) BuildCountQuery(spec Specification) (string, []interface{}, error) {
	whereClause, params, err := spec.ToSQL()
	if err != nil {
		return "", nil, fmt.Errorf("convert specification to SQL: %w", err)
	}

	query := fmt.Sprintf("SELECT COUNT(*) FROM %s", se.tableName)

	if whereClause != "" {
		query += fmt.Sprintf(" WHERE %s", whereClause)
	}

	return query, params, nil
}

// Advanced specification types for complex scenarios

// RangeSpecification for range queries
type RangeSpecification struct {
	BaseSpecification
	field    string
	minValue interface{}
	maxValue interface{}
}

// NewRangeSpecification creates a specification for range queries
func NewRangeSpecification(field string, minValue, maxValue interface{}) *RangeSpecification {
	return &RangeSpecification{
		BaseSpecification: BaseSpecification{
			whereClause: fmt.Sprintf("%s BETWEEN $1 AND $2", field),
			params:      []interface{}{minValue, maxValue},
		},
		field:    field,
		minValue: minValue,
		maxValue: maxValue,
	}
}

// InSpecification for IN clause queries
type InSpecification struct {
	BaseSpecification
	field  string
	values []interface{}
}

// NewInSpecification creates a specification for IN clause queries
func NewInSpecification(field string, values []interface{}) *InSpecification {
	if len(values) == 0 {
		return &InSpecification{
			BaseSpecification: BaseSpecification{
				whereClause: "1=0", // Always false for empty IN clause
				params:      []interface{}{},
			},
			field:  field,
			values: values,
		}
	}

	placeholders := make([]string, len(values))
	for i := range values {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}

	return &InSpecification{
		BaseSpecification: BaseSpecification{
			whereClause: fmt.Sprintf("%s IN (%s)", field, strings.Join(placeholders, ", ")),
			params:      values,
		},
		field:  field,
		values: values,
	}
}

// NullSpecification for NULL/NOT NULL queries
type NullSpecification struct {
	BaseSpecification
	field  string
	isNull bool
}

// NewNullSpecification creates a specification for NULL queries
func NewNullSpecification(field string, isNull bool) *NullSpecification {
	operator := "IS NOT NULL"
	if isNull {
		operator = "IS NULL"
	}

	return &NullSpecification{
		BaseSpecification: BaseSpecification{
			whereClause: fmt.Sprintf("%s %s", field, operator),
			params:      []interface{}{},
		},
		field:  field,
		isNull: isNull,
	}
}
