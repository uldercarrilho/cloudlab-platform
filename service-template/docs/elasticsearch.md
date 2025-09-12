# Elasticsearch Integration Guide

This document explains how to use the Elasticsearch integration for search functionality in the service template.

## Overview

The service template includes comprehensive Elasticsearch integration that provides:

- **Connection Management**: Robust Elasticsearch cluster connection with health checks
- **Document Indexing**: Full-text indexing with bulk operations support
- **Advanced Search**: Multi-field search with filters, sorting, and aggregations
- **Index Management**: Dynamic index creation and management with mapping support
- **Health Monitoring**: Integration with service health checks and cluster statistics

## Configuration

### YAML Configuration

```yaml
database:
  elasticsearch:
    enabled: true
    hosts:
      - "http://localhost:9200"
      - "http://elasticsearch-2:9200"
    username: "elastic"
    password: "your-password"
    cloud_id: ""  # For Elastic Cloud
    api_key: ""   # For API key authentication
    certificate: ""
    certificate_key: ""
    ca_certificate: ""
    skip_verify: false
    max_retries: 3
    retry_backoff: "100ms"
    max_retry_backoff: "30s"
    timeout: "30s"
    keep_alive: "30s"
    max_idle_conns: 10
    health_check: true
    index_prefix: "myapp"
    sniff: false
    gzip: true
```

### Environment Variables

All configuration options can be overridden with environment variables using the `SERVICE_DATABASE_ELASTICSEARCH_` prefix:

```bash
SERVICE_DATABASE_ELASTICSEARCH_ENABLED=true
SERVICE_DATABASE_ELASTICSEARCH_HOST=http://elasticsearch.example.com:9200
SERVICE_DATABASE_ELASTICSEARCH_USERNAME=elastic
SERVICE_DATABASE_ELASTICSEARCH_PASSWORD=production-secret
SERVICE_DATABASE_ELASTICSEARCH_INDEX_PREFIX=production
```

### Configuration Options

| Option | Description | Default |
|--------|-------------|---------|
| `enabled` | Enable/disable Elasticsearch integration | `false` |
| `hosts` | List of Elasticsearch cluster hosts | `["http://localhost:9200"]` |
| `username` | Username for basic authentication | `""` |
| `password` | Password for basic authentication | `""` |
| `cloud_id` | Elastic Cloud deployment ID | `""` |
| `api_key` | API key for authentication | `""` |
| `max_retries` | Maximum number of retries for requests | `3` |
| `timeout` | Request timeout | `"30s"` |
| `index_prefix` | Prefix for all index names | `"cloudlab"` |
| `sniff` | Enable cluster node discovery | `false` |
| `gzip` | Enable request compression | `true` |

## Usage Examples

### Basic Document Operations

```go
package main

import (
    "context"
    "time"
    
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/domain"
    "github.com/uldercarrilho/cloudlab/platform/service-template/internal/repositories"
)

func basicOperations(searchRepo *repositories.SearchRepository) {
    ctx := context.Background()
    
    // Create a document
    doc := &domain.SearchDocument{
        ID:        "article-123",
        IndexName: "articles",
        Type:      domain.DocumentTypeArticle,
        Title:     "Introduction to Elasticsearch",
        Content:   "Elasticsearch is a powerful search engine...",
        Tags:      []string{"elasticsearch", "search", "tutorial"},
        Category:  "technology",
        Status:    domain.DocumentStatusPublished,
        AuthorID:  "user-456",
        AuthorName: "John Doe",
        CreatedAt: time.Now(),
        UpdatedAt: time.Now(),
        Language:  "en",
    }
    
    // Index the document
    err := searchRepo.IndexDocument(ctx, doc)
    if err != nil {
        log.Fatal(err)
    }
    
    // Retrieve the document
    retrieved, err := searchRepo.GetDocument(ctx, "articles", "article-123")
    if err != nil {
        log.Fatal(err)
    }
    
    // Delete the document
    err = searchRepo.DeleteDocument(ctx, "articles", "article-123")
    if err != nil {
        log.Fatal(err)
    }
}
```

### Bulk Indexing

```go
func bulkIndexing(searchRepo *repositories.SearchRepository) {
    ctx := context.Background()
    
    // Prepare multiple documents
    docs := []*domain.SearchDocument{
        {
            ID:        "article-1",
            IndexName: "articles",
            Type:      domain.DocumentTypeArticle,
            Title:     "First Article",
            Content:   "Content of first article...",
            // ... other fields
        },
        {
            ID:        "article-2", 
            IndexName: "articles",
            Type:      domain.DocumentTypeArticle,
            Title:     "Second Article",
            Content:   "Content of second article...",
            // ... other fields
        },
    }
    
    // Bulk index documents
    result, err := searchRepo.BulkIndexDocuments(ctx, docs)
    if err != nil {
        log.Fatal(err)
    }
    
    log.Printf("Indexed %d documents successfully, %d failed", 
               result.Successful, result.Failed)
    
    // Check for errors
    for _, error := range result.Errors {
        log.Printf("Error indexing document %s: %s", error.ID, error.Error)
    }
}
```

### Advanced Search

```go
func advancedSearch(searchRepo *repositories.SearchRepository) {
    ctx := context.Background()
    
    // Build search query
    query := &domain.SearchQuery{
        Query:     "elasticsearch tutorial",
        Indices:   []string{"articles", "blogs"},
        Types:     []domain.DocumentType{domain.DocumentTypeArticle, domain.DocumentTypeBlog},
        Categories: []string{"technology", "programming"},
        Tags:      []string{"elasticsearch"},
        Status:    []domain.DocumentStatus{domain.DocumentStatusPublished},
        Language:  "en",
        DateFrom:  &time.Time{}, // Filter by date range
        DateTo:    &time.Time{},
        SortBy: []domain.SortField{
            {Field: "_score", Order: domain.SortOrderDesc},
            {Field: "created_at", Order: domain.SortOrderDesc},
        },
        Pagination: domain.Pagination{
            Offset: 0,
            Limit:  10,
        },
        Highlight:       true,
        FuzzyEnabled:    true,
        FuzzyDistance:   1,
        MinScore:        0.5,
        AnalyzeWildcard: true,
    }
    
    // Execute search
    result, err := searchRepo.SearchDocuments(ctx, query)
    if err != nil {
        log.Fatal(err)
    }
    
    log.Printf("Found %d documents in %v", result.TotalHits, result.TimeTaken)
    
    // Process results
    for _, doc := range result.Documents {
        log.Printf("Document: %s (score: %.2f)", doc.Title, doc.Score)
        
        // Get highlights for this document
        highlights := doc.GetHighlight(result.Highlights)
        for field, highlight := range highlights {
            log.Printf("  Highlight in %s: %v", field, highlight)
        }
    }
}
```

### Search with Filters

```go
func filteredSearch(searchRepo *repositories.SearchRepository) {
    ctx := context.Background()
    
    // Search for published articles in specific categories
    query := &domain.SearchQuery{
        Query:      "machine learning",
        Types:      []domain.DocumentType{domain.DocumentTypeArticle},
        Status:     []domain.DocumentStatus{domain.DocumentStatusPublished},
        Categories: []string{"technology", "ai", "data-science"},
        AuthorIDs:  []string{"author-123", "author-456"},
        Filters: map[string]interface{}{
            "min_reading_time": 5,
            "max_reading_time": 30,
        },
        SortBy: []domain.SortField{
            {Field: "created_at", Order: domain.SortOrderDesc},
        },
        Pagination: domain.Pagination{
            Offset: 0,
            Limit:  20,
        },
        Highlight: true,
    }
    
    result, err := searchRepo.SearchDocuments(ctx, query)
    if err != nil {
        log.Fatal(err)
    }
    
    for _, doc := range result.Documents {
        log.Printf("Article: %s by %s", doc.Title, doc.AuthorName)
    }
}
```

### Index Management

```go
func indexManagement(searchRepo *repositories.SearchRepository) {
    ctx := context.Background()
    
    // Define index mapping
    mapping := map[string]interface{}{
        "properties": map[string]interface{}{
            "title": map[string]interface{}{
                "type": "text",
                "analyzer": "standard",
                "boost": 2.0,
            },
            "content": map[string]interface{}{
                "type": "text",
                "analyzer": "standard",
            },
            "tags": map[string]interface{}{
                "type": "keyword",
            },
            "created_at": map[string]interface{}{
                "type": "date",
                "format": "strict_date_optional_time||epoch_millis",
            },
            "status": map[string]interface{}{
                "type": "keyword",
            },
        },
    }
    
    // Create index with mapping
    err := searchRepo.CreateIndex(ctx, "articles", mapping)
    if err != nil {
        log.Fatal(err)
    }
    
    // Get index statistics
    stats, err := searchRepo.GetIndexStats(ctx, "articles")
    if err != nil {
        log.Fatal(err)
    }
    
    log.Printf("Index stats: %d documents, %d bytes", 
               stats.DocumentCount, stats.SizeInBytes)
    
    // Delete index (be careful!)
    // err = searchRepo.DeleteIndex(ctx, "articles")
}
```

## Domain Models

### SearchDocument

The `SearchDocument` struct represents a document that can be indexed and searched:

```go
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
    Score       float64                `json:"score,omitempty"`
}
```

### SearchQuery

The `SearchQuery` struct provides comprehensive search capabilities:

```go
type SearchQuery struct {
    Query          string                 `json:"query"`
    Indices        []string               `json:"indices"`
    Types          []DocumentType         `json:"types"`
    Categories     []string               `json:"categories"`
    Tags           []string               `json:"tags"`
    Status         []DocumentStatus       `json:"status"`
    DateFrom       *time.Time             `json:"date_from,omitempty"`
    DateTo         *time.Time             `json:"date_to,omitempty"`
    SortBy         []SortField            `json:"sort_by"`
    Pagination     Pagination             `json:"pagination"`
    Highlight      bool                   `json:"highlight"`
    FuzzyEnabled   bool                   `json:"fuzzy_enabled"`
    FuzzyDistance  int                    `json:"fuzzy_distance"`
    MinScore       float64                `json:"min_score"`
    // ... other fields
}
```

### Document Types

Available document types:

- `DocumentTypeArticle` - Blog articles and content
- `DocumentTypeProduct` - Product information
- `DocumentTypeUser` - User profiles  
- `DocumentTypeEvent` - Event information
- `DocumentTypePage` - Static pages
- `DocumentTypeComment` - User comments
- `DocumentTypeCategory` - Categories and taxonomies
- `DocumentTypeTag` - Tags and labels

### Document Status

Available document statuses:

- `DocumentStatusDraft` - Unpublished drafts
- `DocumentStatusPublished` - Published documents
- `DocumentStatusArchived` - Archived content
- `DocumentStatusDeleted` - Soft-deleted documents
- `DocumentStatusPending` - Pending review

## Integration with Service

### Health Checks

Elasticsearch health is automatically included in service health checks:

```bash
curl http://localhost:8080/health/readiness
```

Response includes Elasticsearch status:
```json
{
  "status": "ready",
  "checks": {
    "database": "ok",
    "elasticsearch_hosts": "1 host(s)",
    "elasticsearch_prefix": "myapp",
    "elasticsearch_cluster": "available",
    "elasticsearch_compression": "enabled"
  },
  "timestamp": "2024-01-15T10:30:00Z"
}
```

### Graceful Degradation

When Elasticsearch is disabled or unavailable:

- Search operations return empty results without errors
- Indexing operations are skipped silently
- Health checks don't fail the service
- Application continues to function

## Performance Considerations

### Connection Pool

Configure connection pooling for optimal performance:

```yaml
database:
  elasticsearch:
    max_idle_conns: 20      # Based on expected concurrent requests
    timeout: "10s"          # Adjust based on query complexity
    keep_alive: "60s"       # Keep connections alive longer
```

### Index Optimization

1. **Use appropriate field types**:
   ```json
   {
     "title": {"type": "text", "analyzer": "standard"},
     "status": {"type": "keyword"},
     "created_at": {"type": "date"}
   }
   ```

2. **Configure analyzers for your use case**
3. **Use index prefixes to separate environments**
4. **Implement index rotation for time-series data**

### Search Optimization

1. **Use filters for exact matches** (faster than queries)
2. **Limit result size** with pagination
3. **Use minimum score** to filter low-relevance results
4. **Enable highlighting** only when needed
5. **Cache frequent searches** at application level

## Monitoring

### Metrics

The integration provides metrics through health endpoints:

- Cluster health status
- Number of active connections
- Query performance statistics
- Index size and document counts

### Logging

All Elasticsearch operations are logged with structured fields:

```go
logger.WithFields(logrus.Fields{
    "query":       query.Query,
    "total_hits":  result.TotalHits,
    "time_taken":  result.TimeTaken,
}).Debug("Search completed")
```

## Troubleshooting

### Connection Issues

1. **Check Elasticsearch cluster health**:
   ```bash
   curl http://localhost:9200/_cluster/health
   ```

2. **Verify network connectivity and DNS resolution**

3. **Check authentication credentials**

4. **Review connection timeout settings**

### Search Issues

1. **Verify index exists and has data**:
   ```bash
   curl http://localhost:9200/myapp_articles/_count
   ```

2. **Check index mapping** for field types

3. **Test queries directly** against Elasticsearch API

4. **Review query syntax and filters**

### Performance Issues

1. **Monitor cluster resources** (CPU, memory, disk)
2. **Optimize index mappings** and settings
3. **Review query patterns** and add appropriate filters
4. **Consider index sharding** strategy

## Best Practices

### Security

1. **Use authentication** in production environments
2. **Enable TLS encryption** for data in transit
3. **Restrict network access** to Elasticsearch cluster
4. **Implement proper index access controls**

### Data Management

1. **Design index structure** before implementation
2. **Use consistent naming conventions**
3. **Implement backup strategies**
4. **Plan for index lifecycle management**

### Development

1. **Use environment-specific index prefixes**
2. **Test with realistic data volumes**
3. **Monitor query performance**
4. **Implement proper error handling**

## Migration Guide

### From Other Search Solutions

1. **Analyze existing search requirements**
2. **Design Elasticsearch index structure**
3. **Implement data migration scripts**
4. **Test search functionality thoroughly**
5. **Plan gradual rollout strategy**

### Schema Changes

1. **Version your index mappings**
2. **Use aliases for zero-downtime updates**
3. **Test mapping changes on sample data**
4. **Document breaking changes**

## Resources

- [Elasticsearch Go Client Documentation](https://github.com/elastic/go-elasticsearch)
- [Elasticsearch Query DSL Guide](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl.html)
- [Elasticsearch Mapping Documentation](https://www.elastic.co/guide/en/elasticsearch/reference/current/mapping.html)
- [Search Template Configuration](../configs/config.example.yaml)

## Support

For issues related to Elasticsearch integration:

1. Check service logs for error details
2. Verify Elasticsearch cluster health
3. Review configuration settings
4. Test with minimal queries to isolate issues
5. Consult Elasticsearch documentation for advanced features
