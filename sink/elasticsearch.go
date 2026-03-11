package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"gobeam/config"
	"gobeam/models"
)

// ElasticsearchSink writes fraud results to Elasticsearch.
type ElasticsearchSink struct {
	cfg    *config.Config
	client *http.Client
	mu     sync.Mutex
	buffer []*models.FraudResult
}

// NewElasticsearchSink creates a new ES writer.
func NewElasticsearchSink(cfg *config.Config) *ElasticsearchSink {
	return &ElasticsearchSink{
		cfg: cfg,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
		buffer: make([]*models.FraudResult, 0, 100),
	}
}

// EnsureIndex creates the Elasticsearch index with proper mapping if it doesn't exist.
func (es *ElasticsearchSink) EnsureIndex(ctx context.Context) error {
	mapping := `{
		"settings": {
			"number_of_shards": 1,
			"number_of_replicas": 0
		},
		"mappings": {
			"properties": {
				"txn_id":      { "type": "keyword" },
				"sender_id":   { "type": "keyword" },
				"receiver_id": { "type": "keyword" },
				"amount":      { "type": "float" },
				"ewma":        { "type": "float" },
				"deviation":   { "type": "float" },
				"fraud_flag":  { "type": "boolean" },
				"timestamp":   { "type": "date" },
				"detected_at": { "type": "date" }
			}
		}
	}`

	url := fmt.Sprintf("%s/%s", es.cfg.ElasticURL, es.cfg.ElasticIndex)

	// Check if index exists
	resp, err := es.client.Head(url)
	if err != nil {
		return fmt.Errorf("check index: %w", err)
	}
	resp.Body.Close()

	if resp.StatusCode == 200 {
		log.Printf("[Elasticsearch] Index '%s' already exists", es.cfg.ElasticIndex)
		return nil
	}

	// Create index
	req, err := http.NewRequestWithContext(ctx, "PUT", url, bytes.NewBufferString(mapping))
	if err != nil {
		return fmt.Errorf("create index request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err = es.client.Do(req)
	if err != nil {
		return fmt.Errorf("create index: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("create index failed (%d): %s", resp.StatusCode, string(body))
	}

	log.Printf("[Elasticsearch] Created index '%s'", es.cfg.ElasticIndex)
	return nil
}

// Write sends a single fraud result to Elasticsearch.
func (es *ElasticsearchSink) Write(ctx context.Context, result *models.FraudResult) error {
	data, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("marshal result: %w", err)
	}

	url := fmt.Sprintf("%s/%s/_doc/%s", es.cfg.ElasticURL, es.cfg.ElasticIndex, result.TxnID)

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := es.client.Do(req)
	if err != nil {
		return fmt.Errorf("ES write: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("ES write failed (%d): %s", resp.StatusCode, string(body))
	}

	return nil
}

// WriteBatch sends multiple results using Elasticsearch bulk API.
func (es *ElasticsearchSink) WriteBatch(ctx context.Context, results []*models.FraudResult) error {
	if len(results) == 0 {
		return nil
	}

	var buf bytes.Buffer
	for _, r := range results {
		meta := fmt.Sprintf(`{"index":{"_index":"%s","_id":"%s"}}`, es.cfg.ElasticIndex, r.TxnID)
		buf.WriteString(meta)
		buf.WriteByte('\n')
		data, err := json.Marshal(r)
		if err != nil {
			return fmt.Errorf("marshal: %w", err)
		}
		buf.Write(data)
		buf.WriteByte('\n')
	}

	url := fmt.Sprintf("%s/_bulk", es.cfg.ElasticURL)
	req, err := http.NewRequestWithContext(ctx, "POST", url, &buf)
	if err != nil {
		return fmt.Errorf("bulk request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-ndjson")

	resp, err := es.client.Do(req)
	if err != nil {
		return fmt.Errorf("bulk write: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("bulk write failed (%d): %s", resp.StatusCode, string(body))
	}

	return nil
}

// BufferAndFlush adds a result to a buffer and flushes when buffer is full.
func (es *ElasticsearchSink) BufferAndFlush(ctx context.Context, result *models.FraudResult) error {
	es.mu.Lock()
	es.buffer = append(es.buffer, result)

	if len(es.buffer) >= 50 {
		batch := make([]*models.FraudResult, len(es.buffer))
		copy(batch, es.buffer)
		es.buffer = es.buffer[:0]
		es.mu.Unlock()
		return es.WriteBatch(ctx, batch)
	}

	es.mu.Unlock()
	return nil
}

// Flush forces a write of any buffered results.
func (es *ElasticsearchSink) Flush(ctx context.Context) error {
	es.mu.Lock()
	if len(es.buffer) == 0 {
		es.mu.Unlock()
		return nil
	}
	batch := make([]*models.FraudResult, len(es.buffer))
	copy(batch, es.buffer)
	es.buffer = es.buffer[:0]
	es.mu.Unlock()
	return es.WriteBatch(ctx, batch)
}
