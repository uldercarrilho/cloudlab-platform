package repositories

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/sirupsen/logrus"

	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/database"
	"github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
)

// SearchRepository provides search operations using Elasticsearch
type SearchRepository struct {
	elasticsearch *database.ElasticsearchManager
	logger        *logrus.Logger
}

// NewSearchRepository creates a new search repository
func NewSearchRepository(elasticsearch *database.ElasticsearchManager, logger *logrus.Logger) *SearchRepository {
	return &SearchRepository{
		elasticsearch: elasticsearch,
		logger:        logger,
	}
}

// IndexDocument indexes a single document in Elasticsearch
func (r *SearchRepository) IndexDocument(ctx context.Context, doc *domain.SearchDocument) error {
	if !r.elasticsearch.IsEnabled() {
		r.logger.Debug("Elasticsearch is disabled, skipping document indexing")
		return nil
	}

	if err := doc.Validate(); err != nil {
		return fmt.Errorf("validate document: %w", err)
	}

	// Convert document to JSON
	docJSON, err := doc.ToJSON()
	if err != nil {
		return fmt.Errorf("marshal document: %w", err)
	}

	// Build index name with prefix
	indexName := r.elasticsearch.GetIndexName(doc.IndexName)

	// Create index request
	req := esapi.IndexRequest{
		Index:      indexName,
		DocumentID: doc.ID,
		Body:       bytes.NewReader(docJSON),
		Refresh:    "wait_for",
	}

	// Execute request
	res, err := req.Do(ctx, r.elasticsearch.GetClient())
	if err != nil {
		return fmt.Errorf("index document request failed: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("index document failed: %s", res.Status())
	}

	r.logger.WithFields(logrus.Fields{
		"document_id": doc.ID,
		"index":       indexName,
		"type":        doc.Type,
		"title":       doc.Title,
	}).Debug("Document indexed successfully")

	return nil
}

// BulkIndexDocuments indexes multiple documents in a bulk operation
func (r *SearchRepository) BulkIndexDocuments(ctx context.Context, docs []*domain.SearchDocument) (*domain.BulkResult, error) {
	if !r.elasticsearch.IsEnabled() {
		r.logger.Debug("Elasticsearch is disabled, skipping bulk document indexing")
		return &domain.BulkResult{Success: true}, nil
	}

	if len(docs) == 0 {
		return &domain.BulkResult{Success: true}, nil
	}

	start := time.Now()
	var body strings.Builder

	operations := make([]domain.BulkOperation, 0, len(docs))

	// Build bulk request body
	for _, doc := range docs {
		if err := doc.Validate(); err != nil {
			return nil, fmt.Errorf("validate document %s: %w", doc.ID, err)
		}

		indexName := r.elasticsearch.GetIndexName(doc.IndexName)

		// Add operation metadata
		meta := map[string]interface{}{
			"index": map[string]interface{}{
				"_index": indexName,
				"_id":    doc.ID,
			},
		}
		metaJSON, _ := json.Marshal(meta)
		body.Write(metaJSON)
		body.WriteByte('\n')

		// Add document source
		docJSON, err := doc.ToJSON()
		if err != nil {
			return nil, fmt.Errorf("marshal document %s: %w", doc.ID, err)
		}
		body.Write(docJSON)
		body.WriteByte('\n')

		operations = append(operations, domain.BulkOperation{
			Operation: domain.BulkOperationIndex,
			Index:     indexName,
			ID:        doc.ID,
			Document:  doc,
		})
	}

	// Execute bulk request
	req := esapi.BulkRequest{
		Body:    strings.NewReader(body.String()),
		Refresh: "wait_for",
	}

	res, err := req.Do(ctx, r.elasticsearch.GetClient())
	if err != nil {
		return nil, fmt.Errorf("bulk index request failed: %w", err)
	}
	defer res.Body.Close()

	// Parse bulk response
	var bulkResponse struct {
		Took   int                      `json:"took"`
		Errors bool                     `json:"errors"`
		Items  []map[string]interface{} `json:"items"`
	}

	if err := json.NewDecoder(res.Body).Decode(&bulkResponse); err != nil {
		return nil, fmt.Errorf("decode bulk response: %w", err)
	}

	// Build result
	result := &domain.BulkResult{
		Success:    !bulkResponse.Errors,
		Took:       time.Duration(bulkResponse.Took) * time.Millisecond,
		Total:      len(docs),
		Successful: 0,
		Failed:     0,
		Items:      make([]domain.BulkItemResult, 0, len(bulkResponse.Items)),
		Errors:     make([]domain.BulkError, 0),
	}

	// Process response items
	for _, item := range bulkResponse.Items {
		for operation, details := range item {
			detail := details.(map[string]interface{})
			status := int(detail["status"].(float64))

			itemResult := domain.BulkItemResult{
				Index:     detail["_index"].(string),
				ID:        detail["_id"].(string),
				Operation: operation,
				Status:    status,
			}

			if status >= 200 && status < 300 {
				result.Successful++
			} else {
				result.Failed++
				if errorDetail, exists := detail["error"]; exists {
					errorMsg := ""
					if errorMap, ok := errorDetail.(map[string]interface{}); ok {
						if reason, exists := errorMap["reason"]; exists {
							errorMsg = reason.(string)
						}
					}
					itemResult.Error = errorMsg

					result.Errors = append(result.Errors, domain.BulkError{
						Index:     itemResult.Index,
						ID:        itemResult.ID,
						Operation: operation,
						Error:     errorMsg,
						Status:    status,
					})
				}
			}

			result.Items = append(result.Items, itemResult)
		}
	}

	r.logger.WithFields(logrus.Fields{
		"total":      result.Total,
		"successful": result.Successful,
		"failed":     result.Failed,
		"took":       result.Took,
		"duration":   time.Since(start),
	}).Debug("Bulk index operation completed")

	return result, nil
}

// SearchDocuments searches for documents based on query parameters
func (r *SearchRepository) SearchDocuments(ctx context.Context, query *domain.SearchQuery) (*domain.SearchResult, error) {
	if !r.elasticsearch.IsEnabled() {
		r.logger.Debug("Elasticsearch is disabled, returning empty search results")
		return &domain.SearchResult{Documents: []domain.SearchDocument{}}, nil
	}

	if err := query.Validate(); err != nil {
		return nil, fmt.Errorf("validate query: %w", err)
	}

	start := time.Now()

	// Build Elasticsearch query
	esQuery := r.buildElasticsearchQuery(query)
	queryJSON, err := json.Marshal(esQuery)
	if err != nil {
		return nil, fmt.Errorf("marshal query: %w", err)
	}

	// Build index names with prefix
	indices := make([]string, len(query.Indices))
	for i, index := range query.Indices {
		indices[i] = r.elasticsearch.GetIndexName(index)
	}
	if len(indices) == 0 {
		indices = []string{r.elasticsearch.GetIndexName("*")}
	}

	// Create search request
	req := esapi.SearchRequest{
		Index: indices,
		Body:  bytes.NewReader(queryJSON),
	}

	// Execute search request
	res, err := req.Do(ctx, r.elasticsearch.GetClient())
	if err != nil {
		return nil, fmt.Errorf("search request failed: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		return nil, fmt.Errorf("search failed: %s", res.Status())
	}

	// Parse search response
	var searchResponse struct {
		Took int `json:"took"`
		Hits struct {
			Total struct {
				Value int64 `json:"value"`
			} `json:"total"`
			MaxScore float64 `json:"max_score"`
			Hits     []struct {
				Index     string                `json:"_index"`
				ID        string                `json:"_id"`
				Score     float64               `json:"_score"`
				Source    domain.SearchDocument `json:"_source"`
				Highlight map[string][]string   `json:"highlight,omitempty"`
			} `json:"hits"`
		} `json:"hits"`
		Aggregations map[string]interface{} `json:"aggregations,omitempty"`
		Suggest      map[string]interface{} `json:"suggest,omitempty"`
	}

	if err := json.NewDecoder(res.Body).Decode(&searchResponse); err != nil {
		return nil, fmt.Errorf("decode search response: %w", err)
	}

	// Build result
	result := &domain.SearchResult{
		TotalHits:    searchResponse.Hits.Total.Value,
		MaxScore:     searchResponse.Hits.MaxScore,
		TimeTaken:    time.Since(start),
		Documents:    make([]domain.SearchDocument, len(searchResponse.Hits.Hits)),
		Aggregations: searchResponse.Aggregations,
		Highlights:   make(map[string][]string),
	}

	// Process hits
	for i, hit := range searchResponse.Hits.Hits {
		doc := hit.Source
		doc.ID = hit.ID
		doc.Score = hit.Score
		result.Documents[i] = doc

		// Process highlights
		if hit.Highlight != nil {
			for field, highlights := range hit.Highlight {
				key := fmt.Sprintf("%s:%s", hit.ID, field)
				result.Highlights[key] = highlights
			}
		}
	}

	r.logger.WithFields(logrus.Fields{
		"query":      query.Query,
		"total_hits": result.TotalHits,
		"returned":   len(result.Documents),
		"max_score":  result.MaxScore,
		"time_taken": result.TimeTaken,
	}).Debug("Search completed")

	return result, nil
}

// GetDocument retrieves a specific document by ID and index
func (r *SearchRepository) GetDocument(ctx context.Context, index, id string) (*domain.SearchDocument, error) {
	if !r.elasticsearch.IsEnabled() {
		r.logger.Debug("Elasticsearch is disabled, cannot retrieve document")
		return nil, fmt.Errorf("Elasticsearch is disabled")
	}

	indexName := r.elasticsearch.GetIndexName(index)

	req := esapi.GetRequest{
		Index:      indexName,
		DocumentID: id,
	}

	res, err := req.Do(ctx, r.elasticsearch.GetClient())
	if err != nil {
		return nil, fmt.Errorf("get document request failed: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		if res.StatusCode == 404 {
			return nil, fmt.Errorf("document not found")
		}
		return nil, fmt.Errorf("get document failed: %s", res.Status())
	}

	var getResponse struct {
		Index  string                `json:"_index"`
		ID     string                `json:"_id"`
		Found  bool                  `json:"found"`
		Source domain.SearchDocument `json:"_source"`
	}

	if err := json.NewDecoder(res.Body).Decode(&getResponse); err != nil {
		return nil, fmt.Errorf("decode get response: %w", err)
	}

	if !getResponse.Found {
		return nil, fmt.Errorf("document not found")
	}

	doc := getResponse.Source
	doc.ID = getResponse.ID
	return &doc, nil
}

// DeleteDocument deletes a document by ID and index
func (r *SearchRepository) DeleteDocument(ctx context.Context, index, id string) error {
	if !r.elasticsearch.IsEnabled() {
		r.logger.Debug("Elasticsearch is disabled, skipping document deletion")
		return nil
	}

	indexName := r.elasticsearch.GetIndexName(index)

	req := esapi.DeleteRequest{
		Index:      indexName,
		DocumentID: id,
		Refresh:    "wait_for",
	}

	res, err := req.Do(ctx, r.elasticsearch.GetClient())
	if err != nil {
		return fmt.Errorf("delete document request failed: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		if res.StatusCode == 404 {
			r.logger.WithFields(logrus.Fields{
				"index": indexName,
				"id":    id,
			}).Debug("Document not found for deletion")
			return nil // Not an error if document doesn't exist
		}
		return fmt.Errorf("delete document failed: %s", res.Status())
	}

	r.logger.WithFields(logrus.Fields{
		"index": indexName,
		"id":    id,
	}).Debug("Document deleted successfully")

	return nil
}

// CreateIndex creates an index with mapping
func (r *SearchRepository) CreateIndex(ctx context.Context, indexName string, mapping map[string]interface{}) error {
	if !r.elasticsearch.IsEnabled() {
		r.logger.Debug("Elasticsearch is disabled, skipping index creation")
		return nil
	}

	fullIndexName := r.elasticsearch.GetIndexName(indexName)

	// Check if index exists
	existsReq := esapi.IndicesExistsRequest{Index: []string{fullIndexName}}
	existsRes, err := existsReq.Do(ctx, r.elasticsearch.GetClient())
	if err != nil {
		return fmt.Errorf("check index existence failed: %w", err)
	}
	existsRes.Body.Close()

	if existsRes.StatusCode == 200 {
		r.logger.WithField("index", fullIndexName).Debug("Index already exists")
		return nil
	}

	// Create index
	var body strings.Builder
	if mapping != nil {
		mappingJSON, err := json.Marshal(map[string]interface{}{
			"mappings": mapping,
		})
		if err != nil {
			return fmt.Errorf("marshal mapping: %w", err)
		}
		body.Write(mappingJSON)
	}

	createReq := esapi.IndicesCreateRequest{
		Index: fullIndexName,
		Body:  strings.NewReader(body.String()),
	}

	createRes, err := createReq.Do(ctx, r.elasticsearch.GetClient())
	if err != nil {
		return fmt.Errorf("create index request failed: %w", err)
	}
	defer createRes.Body.Close()

	if createRes.IsError() {
		return fmt.Errorf("create index failed: %s", createRes.Status())
	}

	r.logger.WithField("index", fullIndexName).Info("Index created successfully")
	return nil
}

// DeleteIndex deletes an index
func (r *SearchRepository) DeleteIndex(ctx context.Context, indexName string) error {
	if !r.elasticsearch.IsEnabled() {
		r.logger.Debug("Elasticsearch is disabled, skipping index deletion")
		return nil
	}

	fullIndexName := r.elasticsearch.GetIndexName(indexName)

	req := esapi.IndicesDeleteRequest{Index: []string{fullIndexName}}
	res, err := req.Do(ctx, r.elasticsearch.GetClient())
	if err != nil {
		return fmt.Errorf("delete index request failed: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		if res.StatusCode == 404 {
			r.logger.WithField("index", fullIndexName).Debug("Index not found for deletion")
			return nil
		}
		return fmt.Errorf("delete index failed: %s", res.Status())
	}

	r.logger.WithField("index", fullIndexName).Info("Index deleted successfully")
	return nil
}

// GetIndexStats returns statistics for an index
func (r *SearchRepository) GetIndexStats(ctx context.Context, indexName string) (*domain.IndexStats, error) {
	if !r.elasticsearch.IsEnabled() {
		return nil, fmt.Errorf("Elasticsearch is disabled")
	}

	fullIndexName := r.elasticsearch.GetIndexName(indexName)

	req := esapi.IndicesStatsRequest{Index: []string{fullIndexName}}
	res, err := req.Do(ctx, r.elasticsearch.GetClient())
	if err != nil {
		return nil, fmt.Errorf("get index stats request failed: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		return nil, fmt.Errorf("get index stats failed: %s", res.Status())
	}

	var statsResponse struct {
		Indices map[string]struct {
			Total struct {
				Docs struct {
					Count int64 `json:"count"`
				} `json:"docs"`
				Store struct {
					SizeInBytes int64 `json:"size_in_bytes"`
				} `json:"store"`
			} `json:"total"`
		} `json:"indices"`
	}

	if err := json.NewDecoder(res.Body).Decode(&statsResponse); err != nil {
		return nil, fmt.Errorf("decode stats response: %w", err)
	}

	indexStats, exists := statsResponse.Indices[fullIndexName]
	if !exists {
		return nil, fmt.Errorf("index %s not found in stats", fullIndexName)
	}

	return &domain.IndexStats{
		IndexName:     indexName,
		DocumentCount: indexStats.Total.Docs.Count,
		SizeInBytes:   indexStats.Total.Store.SizeInBytes,
		UpdatedAt:     time.Now(),
		Health:        "unknown", // Would need additional call to get health
	}, nil
}

// buildElasticsearchQuery builds an Elasticsearch query DSL from SearchQuery
func (r *SearchRepository) buildElasticsearchQuery(query *domain.SearchQuery) map[string]interface{} {
	esQuery := map[string]interface{}{
		"from": query.Pagination.Offset,
		"size": query.Pagination.Limit,
	}

	// Build query clause
	queryClause := map[string]interface{}{}

	if query.Query != "" {
		if query.FuzzyEnabled {
			queryClause = map[string]interface{}{
				"multi_match": map[string]interface{}{
					"query":     query.Query,
					"fields":    []string{"title^2", "content", "tags"},
					"fuzziness": query.FuzzyDistance,
				},
			}
		} else {
			queryClause = map[string]interface{}{
				"multi_match": map[string]interface{}{
					"query":  query.Query,
					"fields": []string{"title^2", "content", "tags"},
					"type":   "best_fields",
				},
			}
		}
	} else {
		queryClause = map[string]interface{}{
			"match_all": map[string]interface{}{},
		}
	}

	// Add filters
	filters := []map[string]interface{}{}

	if len(query.Types) > 0 {
		types := make([]string, len(query.Types))
		for i, t := range query.Types {
			types[i] = t.String()
		}
		filters = append(filters, map[string]interface{}{
			"terms": map[string]interface{}{"type": types},
		})
	}

	if len(query.Status) > 0 {
		statuses := make([]string, len(query.Status))
		for i, s := range query.Status {
			statuses[i] = s.String()
		}
		filters = append(filters, map[string]interface{}{
			"terms": map[string]interface{}{"status": statuses},
		})
	}

	if len(query.Categories) > 0 {
		filters = append(filters, map[string]interface{}{
			"terms": map[string]interface{}{"category": query.Categories},
		})
	}

	if len(query.Tags) > 0 {
		filters = append(filters, map[string]interface{}{
			"terms": map[string]interface{}{"tags": query.Tags},
		})
	}

	if query.DateFrom != nil || query.DateTo != nil {
		dateRange := map[string]interface{}{}
		if query.DateFrom != nil {
			dateRange["gte"] = query.DateFrom.Format(time.RFC3339)
		}
		if query.DateTo != nil {
			dateRange["lte"] = query.DateTo.Format(time.RFC3339)
		}
		filters = append(filters, map[string]interface{}{
			"range": map[string]interface{}{"created_at": dateRange},
		})
	}

	// Combine query and filters
	if len(filters) > 0 {
		esQuery["query"] = map[string]interface{}{
			"bool": map[string]interface{}{
				"must":   queryClause,
				"filter": filters,
			},
		}
	} else {
		esQuery["query"] = queryClause
	}

	// Add sorting
	if len(query.SortBy) > 0 {
		sort := make([]map[string]interface{}, len(query.SortBy))
		for i, sortField := range query.SortBy {
			sort[i] = map[string]interface{}{
				sortField.Field: map[string]interface{}{
					"order": sortField.Order.String(),
				},
			}
		}
		esQuery["sort"] = sort
	}

	// Add highlighting
	if query.Highlight {
		esQuery["highlight"] = map[string]interface{}{
			"fields": map[string]interface{}{
				"title":   map[string]interface{}{},
				"content": map[string]interface{}{},
			},
		}
	}

	// Add minimum score
	if query.MinScore > 0 {
		esQuery["min_score"] = query.MinScore
	}

	return esQuery
}
