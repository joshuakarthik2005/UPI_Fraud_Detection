package models

import "time"

// Transaction represents a UPI transaction event.
type Transaction struct {
	TxnID      string    `json:"txn_id"`
	SenderID   string    `json:"sender_id"`
	ReceiverID string    `json:"receiver_id"`
	Amount     float64   `json:"amount"`
	Timestamp  time.Time `json:"timestamp"`
}

// FraudResult represents a fraud detection result written to Elasticsearch.
type FraudResult struct {
	TxnID      string    `json:"txn_id"`
	SenderID   string    `json:"sender_id"`
	ReceiverID string    `json:"receiver_id"`
	Amount     float64   `json:"amount"`
	EWMA       float64   `json:"ewma"`
	Deviation  float64   `json:"deviation"`
	FraudFlag  bool      `json:"fraud_flag"`
	Timestamp  time.Time `json:"timestamp"`
	DetectedAt time.Time `json:"detected_at"`
}

// PipelineStats holds live pipeline metrics.
type PipelineStats struct {
	TotalProcessed   int64   `json:"total_processed"`
	FraudDetected    int64   `json:"fraud_detected"`
	ProcessingRatePS float64 `json:"processing_rate_ps"`
	AvgLatencyMs     float64 `json:"avg_latency_ms"`
	UptimeSeconds    float64 `json:"uptime_seconds"`
	BeamPipelineRuns int64   `json:"beam_pipeline_runs"`
}
