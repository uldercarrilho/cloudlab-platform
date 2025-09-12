package domain

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// SearchDocument represents a document that can be indexed and searched
type SearchDocument struct {
	ID          string                 `json:"id"`
	IndexName   string                 `json:"index_name"`
	Type        DocumentType           `json:"type"`
	Title       string                 `json:"title"`
	Content     string                 `json:"content"`
	Tags        []string               `json:"tags"`
	Category    string                 `json:"category"`
	Status      DocumentStatus         `json:"status"`
	CreatedAt   time.Time              `json:"created_at"`
	UpdatedAt   time.Time              `json:"updated_at"`
	PublishedAt *time.Time             `json:"published_at,omitempty"`
	AuthorID    string                 `json:"author_id"`
	AuthorName  string                 `json:"author_name"`
	Metadata    map[string]interface{} `json:"metadata"`
	Language    string                 `json:"language"`
	Score       float64                `json:"score,omitempty"` // Used for search result scoring
}

// DocumentType represents different types of searchable documents
type DocumentType string

const (
	DocumentTypeArticle  DocumentType = "article"
	DocumentTypeBlog     DocumentType = "blog"
	DocumentTypeProduct  DocumentType = "product"
	DocumentTypeUser     DocumentType = "user"
	DocumentTypeEvent    DocumentType = "event"
	DocumentTypePage     DocumentType = "page"
	DocumentTypeComment  DocumentType = "comment"
	DocumentTypeCategory DocumentType = "category"
	DocumentTypeTag      DocumentType = "tag"
	DocumentTypeGeneral  DocumentType = "general"
)

// DocumentStatus represents the publication status of a document
type DocumentStatus string

const (
	DocumentStatusDraft     DocumentStatus = "draft"
	DocumentStatusPublished DocumentStatus = "published"
	DocumentStatusArchived  DocumentStatus = "archived"
	DocumentStatusDeleted   DocumentStatus = "deleted"
	DocumentStatusPending   DocumentStatus = "pending"
)

// SearchQuery represents a search query with filters and pagination
type SearchQuery struct {
	Query           string                 `json:"query"`
	Indices         []string               `json:"indices"`
	Types           []DocumentType         `json:"types"`
	Categories      []string               `json:"categories"`
	Tags            []string               `json:"tags"`
	Status          []DocumentStatus       `json:"status"`
	AuthorIDs       []string               `json:"author_ids"`
	Language        string                 `json:"language"`
	DateFrom        *time.Time             `json:"date_from,omitempty"`
	DateTo          *time.Time             `json:"date_to,omitempty"`
	PublishedFrom   *time.Time             `json:"published_from,omitempty"`
	PublishedTo     *time.Time             `json:"published_to,omitempty"`
	Filters         map[string]interface{} `json:"filters"`
	SortBy          []SortField            `json:"sort_by"`
	Pagination      Pagination             `json:"pagination"`
	Highlight       bool                   `json:"highlight"`
	FacetFields     []string               `json:"facet_fields"`
	MinScore        float64                `json:"min_score"`
	BoostFields     map[string]float64     `json:"boost_fields"`
	FuzzyEnabled    bool                   `json:"fuzzy_enabled"`
	FuzzyDistance   int                    `json:"fuzzy_distance"`
	AnalyzeWildcard bool                   `json:"analyze_wildcard"`
}

// SortField represents a field to sort by with direction
type SortField struct {
	Field string    `json:"field"`
	Order SortOrder `json:"order"`
}

// SortOrder represents sort direction
type SortOrder string

const (
	SortOrderAsc  SortOrder = "asc"
	SortOrderDesc SortOrder = "desc"
)

// Pagination represents pagination parameters
type Pagination struct {
	Offset int `json:"offset"`
	Limit  int `json:"limit"`
}

// SearchResult represents search results with metadata
type SearchResult struct {
	Documents    []SearchDocument       `json:"documents"`
	TotalHits    int64                  `json:"total_hits"`
	MaxScore     float64                `json:"max_score"`
	TimeTaken    time.Duration          `json:"time_taken"`
	Aggregations map[string]interface{} `json:"aggregations,omitempty"`
	Highlights   map[string][]string    `json:"highlights,omitempty"`
	Suggestions  []SearchSuggestion     `json:"suggestions,omitempty"`
}

// SearchSuggestion represents a search suggestion
type SearchSuggestion struct {
	Text     string                 `json:"text"`
	Offset   int                    `json:"offset"`
	Length   int                    `json:"length"`
	Options  []SuggestionOption     `json:"options"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
}

// SuggestionOption represents a suggestion option
type SuggestionOption struct {
	Text   string  `json:"text"`
	Score  float64 `json:"score"`
	Source string  `json:"source"`
}

// BulkOperation represents a bulk operation for indexing
type BulkOperation struct {
	Operation BulkOperationType `json:"operation"`
	Index     string            `json:"index"`
	ID        string            `json:"id"`
	Document  *SearchDocument   `json:"document,omitempty"`
}

// BulkOperationType represents the type of bulk operation
type BulkOperationType string

const (
	BulkOperationIndex  BulkOperationType = "index"
	BulkOperationCreate BulkOperationType = "create"
	BulkOperationUpdate BulkOperationType = "update"
	BulkOperationDelete BulkOperationType = "delete"
)

// BulkResult represents the result of a bulk operation
type BulkResult struct {
	Success    bool             `json:"success"`
	Took       time.Duration    `json:"took"`
	Errors     []BulkError      `json:"errors,omitempty"`
	Items      []BulkItemResult `json:"items"`
	Total      int              `json:"total"`
	Successful int              `json:"successful"`
	Failed     int              `json:"failed"`
}

// BulkError represents an error in a bulk operation
type BulkError struct {
	Index     string `json:"index"`
	ID        string `json:"id"`
	Operation string `json:"operation"`
	Error     string `json:"error"`
	Status    int    `json:"status"`
}

// BulkItemResult represents the result of a single item in a bulk operation
type BulkItemResult struct {
	Index     string `json:"index"`
	ID        string `json:"id"`
	Operation string `json:"operation"`
	Status    int    `json:"status"`
	Error     string `json:"error,omitempty"`
}

// IndexStats represents statistics for an index
type IndexStats struct {
	IndexName     string    `json:"index_name"`
	DocumentCount int64     `json:"document_count"`
	SizeInBytes   int64     `json:"size_in_bytes"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
	Health        string    `json:"health"`
	Shards        int       `json:"shards"`
	Replicas      int       `json:"replicas"`
}

// IsValid checks if the document type is valid
func (dt DocumentType) IsValid() bool {
	switch dt {
	case DocumentTypeArticle, DocumentTypeBlog, DocumentTypeProduct, DocumentTypeUser,
		DocumentTypeEvent, DocumentTypePage, DocumentTypeComment, DocumentTypeCategory,
		DocumentTypeTag, DocumentTypeGeneral:
		return true
	default:
		return false
	}
}

// String returns the string representation of the document type
func (dt DocumentType) String() string {
	return string(dt)
}

// IsValid checks if the document status is valid
func (ds DocumentStatus) IsValid() bool {
	switch ds {
	case DocumentStatusDraft, DocumentStatusPublished, DocumentStatusArchived,
		DocumentStatusDeleted, DocumentStatusPending:
		return true
	default:
		return false
	}
}

// String returns the string representation of the document status
func (ds DocumentStatus) String() string {
	return string(ds)
}

// IsValid checks if the sort order is valid
func (so SortOrder) IsValid() bool {
	switch so {
	case SortOrderAsc, SortOrderDesc:
		return true
	default:
		return false
	}
}

// String returns the string representation of the sort order
func (so SortOrder) String() string {
	return string(so)
}

// IsValid checks if the bulk operation type is valid
func (bot BulkOperationType) IsValid() bool {
	switch bot {
	case BulkOperationIndex, BulkOperationCreate, BulkOperationUpdate, BulkOperationDelete:
		return true
	default:
		return false
	}
}

// String returns the string representation of the bulk operation type
func (bot BulkOperationType) String() string {
	return string(bot)
}

// Validate validates a search document
func (sd *SearchDocument) Validate() error {
	if strings.TrimSpace(sd.ID) == "" {
		return fmt.Errorf("document ID cannot be empty")
	}
	if strings.TrimSpace(sd.IndexName) == "" {
		return fmt.Errorf("index name cannot be empty")
	}
	if !sd.Type.IsValid() {
		return fmt.Errorf("invalid document type: %s", sd.Type)
	}
	if strings.TrimSpace(sd.Title) == "" {
		return fmt.Errorf("document title cannot be empty")
	}
	if !sd.Status.IsValid() {
		return fmt.Errorf("invalid document status: %s", sd.Status)
	}
	if strings.TrimSpace(sd.AuthorID) == "" {
		return fmt.Errorf("author ID cannot be empty")
	}
	if sd.CreatedAt.IsZero() {
		return fmt.Errorf("created_at cannot be zero")
	}
	if sd.UpdatedAt.IsZero() {
		return fmt.Errorf("updated_at cannot be zero")
	}
	if sd.UpdatedAt.Before(sd.CreatedAt) {
		return fmt.Errorf("updated_at cannot be before created_at")
	}
	return nil
}

// Validate validates a search query
func (sq *SearchQuery) Validate() error {
	if sq.Pagination.Limit <= 0 {
		sq.Pagination.Limit = 20 // Default limit
	}
	if sq.Pagination.Limit > 1000 {
		return fmt.Errorf("pagination limit cannot exceed 1000")
	}
	if sq.Pagination.Offset < 0 {
		sq.Pagination.Offset = 0
	}
	if sq.MinScore < 0 {
		return fmt.Errorf("min_score cannot be negative")
	}
	if sq.FuzzyDistance < 0 || sq.FuzzyDistance > 2 {
		return fmt.Errorf("fuzzy_distance must be between 0 and 2")
	}

	// Validate document types
	for _, docType := range sq.Types {
		if !docType.IsValid() {
			return fmt.Errorf("invalid document type: %s", docType)
		}
	}

	// Validate document statuses
	for _, status := range sq.Status {
		if !status.IsValid() {
			return fmt.Errorf("invalid document status: %s", status)
		}
	}

	// Validate sort fields
	for _, sortField := range sq.SortBy {
		if strings.TrimSpace(sortField.Field) == "" {
			return fmt.Errorf("sort field name cannot be empty")
		}
		if !sortField.Order.IsValid() {
			return fmt.Errorf("invalid sort order: %s", sortField.Order)
		}
	}

	// Validate date ranges
	if sq.DateFrom != nil && sq.DateTo != nil && sq.DateTo.Before(*sq.DateFrom) {
		return fmt.Errorf("date_to cannot be before date_from")
	}
	if sq.PublishedFrom != nil && sq.PublishedTo != nil && sq.PublishedTo.Before(*sq.PublishedFrom) {
		return fmt.Errorf("published_to cannot be before published_from")
	}

	return nil
}

// ToJSON converts the search document to JSON
func (sd *SearchDocument) ToJSON() ([]byte, error) {
	return json.Marshal(sd)
}

// FromJSON populates the search document from JSON
func (sd *SearchDocument) FromJSON(data []byte) error {
	return json.Unmarshal(data, sd)
}

// GetHighlight returns highlighted content for the document
func (sd *SearchDocument) GetHighlight(highlights map[string][]string) map[string][]string {
	if highlights == nil {
		return nil
	}

	result := make(map[string][]string)
	for field, highlight := range highlights {
		if len(highlight) > 0 {
			result[field] = highlight
		}
	}
	return result
}

// AddTag adds a tag to the document if it doesn't already exist
func (sd *SearchDocument) AddTag(tag string) {
	tag = strings.TrimSpace(tag)
	if tag == "" {
		return
	}

	for _, existingTag := range sd.Tags {
		if existingTag == tag {
			return
		}
	}

	sd.Tags = append(sd.Tags, tag)
}

// RemoveTag removes a tag from the document
func (sd *SearchDocument) RemoveTag(tag string) {
	for i, existingTag := range sd.Tags {
		if existingTag == tag {
			sd.Tags = append(sd.Tags[:i], sd.Tags[i+1:]...)
			return
		}
	}
}

// HasTag checks if the document has a specific tag
func (sd *SearchDocument) HasTag(tag string) bool {
	for _, existingTag := range sd.Tags {
		if existingTag == tag {
			return true
		}
	}
	return false
}

// SetMetadata sets a metadata value
func (sd *SearchDocument) SetMetadata(key string, value interface{}) {
	if sd.Metadata == nil {
		sd.Metadata = make(map[string]interface{})
	}
	sd.Metadata[key] = value
}

// GetMetadata gets a metadata value
func (sd *SearchDocument) GetMetadata(key string) (interface{}, bool) {
	if sd.Metadata == nil {
		return nil, false
	}
	value, exists := sd.Metadata[key]
	return value, exists
}

// IsPublished checks if the document is published
func (sd *SearchDocument) IsPublished() bool {
	return sd.Status == DocumentStatusPublished && sd.PublishedAt != nil && !sd.PublishedAt.After(time.Now())
}

// IsVisible checks if the document should be visible in search results
func (sd *SearchDocument) IsVisible() bool {
	return sd.Status == DocumentStatusPublished || sd.Status == DocumentStatusDraft
}

// Clone creates a deep copy of the search document
func (sd *SearchDocument) Clone() *SearchDocument {
	clone := *sd

	// Deep copy Tags slice
	if sd.Tags != nil {
		clone.Tags = make([]string, len(sd.Tags))
		copy(clone.Tags, sd.Tags)
	}

	// Deep copy Metadata map
	if sd.Metadata != nil {
		clone.Metadata = make(map[string]interface{})
		for k, v := range sd.Metadata {
			clone.Metadata[k] = v
		}
	}

	// Copy PublishedAt pointer
	if sd.PublishedAt != nil {
		publishedAt := *sd.PublishedAt
		clone.PublishedAt = &publishedAt
	}

	return &clone
}
