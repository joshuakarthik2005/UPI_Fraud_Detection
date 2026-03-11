package pipeline

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"gobeam/config"
	"gobeam/models"
	"gobeam/sink"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/x/beamx"
	"github.com/segmentio/kafka-go"
)

const (
	beamBatchSize    = 50
	beamBatchTimeout = 500 * time.Millisecond
)

// Pipeline orchestrates the Apache Beam fraud detection stream processing flow.
type Pipeline struct {
	cfg    *config.Config
	esSink *sink.ElasticsearchSink
	reader *kafka.Reader
	stats  *Stats
}

// Stats holds real-time pipeline metrics.
type Stats struct {
	totalProcessed   int64
	fraudDetected    int64
	startTime        time.Time
	latencySum       int64
	latencyCount     int64
	beamRuns         int64
	recentFrauds     []*models.FraudResult
	recentFraudsLock sync.RWMutex
}

// NewPipeline creates a new Beam-backed pipeline instance.
func NewPipeline(cfg *config.Config) *Pipeline {
	// Initialise shared Beam engines (EWMA + Fraud Detector)
	InitBeamEngines(cfg)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{cfg.KafkaBroker},
		Topic:          cfg.KafkaTopic,
		GroupID:        "fraud-detection-pipeline",
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafka.LastOffset,
	})

	return &Pipeline{
		cfg:    cfg,
		esSink: sink.NewElasticsearchSink(cfg),
		reader: reader,
		stats: &Stats{
			startTime:    time.Now(),
			recentFrauds: make([]*models.FraudResult, 0, 100),
		},
	}
}

// GetStats returns current pipeline statistics.
func (p *Pipeline) GetStats() models.PipelineStats {
	total := atomic.LoadInt64(&p.stats.totalProcessed)
	fraud := atomic.LoadInt64(&p.stats.fraudDetected)
	uptime := time.Since(p.stats.startTime).Seconds()
	rate := float64(total) / uptime
	latencyCount := atomic.LoadInt64(&p.stats.latencyCount)
	var avgLatency float64
	if latencyCount > 0 {
		avgLatency = float64(atomic.LoadInt64(&p.stats.latencySum)) / float64(latencyCount)
	}

	return models.PipelineStats{
		TotalProcessed:   total,
		FraudDetected:    fraud,
		ProcessingRatePS: float64(int(rate*100)) / 100,
		AvgLatencyMs:     float64(int(avgLatency*100)) / 100,
		UptimeSeconds:    float64(int(uptime*100)) / 100,
		BeamPipelineRuns: atomic.LoadInt64(&p.stats.beamRuns),
	}
}

// GetRecentFrauds returns the most recent fraud detections.
func (p *Pipeline) GetRecentFrauds(limit int) []*models.FraudResult {
	p.stats.recentFraudsLock.RLock()
	defer p.stats.recentFraudsLock.RUnlock()

	n := len(p.stats.recentFrauds)
	if limit > n {
		limit = n
	}
	// Return the most recent
	result := make([]*models.FraudResult, limit)
	copy(result, p.stats.recentFrauds[n-limit:])
	// Reverse for newest-first
	for i, j := 0, len(result)-1; i < j; i, j = i+1, j-1 {
		result[i], result[j] = result[j], result[i]
	}
	return result
}

// GetEWMAStates returns all current EWMA states.
func (p *Pipeline) GetEWMAStates() map[string]float64 {
	if beamEWMA != nil {
		return beamEWMA.GetAllStates()
	}
	return nil
}

// Start begins the Apache Beam fraud detection pipeline.
func (p *Pipeline) Start(ctx context.Context) error {
	log.Println("[BeamPipeline] Initializing Elasticsearch index...")
	if err := p.esSink.EnsureIndex(ctx); err != nil {
		log.Printf("[BeamPipeline] Warning: ES index setup failed: %v (will retry on writes)", err)
	}

	log.Println("[BeamPipeline] Starting Apache Beam fraud detection pipeline")
	log.Printf("[BeamPipeline] Config: α=%.2f | threshold=%.1f×EWMA | window=%v | batch=%d",
		p.cfg.EWMAAlpha, p.cfg.FraudThresholdMultiplier, p.cfg.WindowSize, beamBatchSize)

	// Periodic flush for ES buffer
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := p.esSink.Flush(ctx); err != nil {
					log.Printf("[BeamPipeline] ES flush error: %v", err)
				}
			}
		}
	}()

	// ─── Main processing loop: batch read → Beam pipeline → sink ───
	for {
		if ctx.Err() != nil {
			break
		}

		// Read a batch of Kafka messages
		batch := p.readBatch(ctx, beamBatchSize, beamBatchTimeout)
		if len(batch) == 0 {
			continue
		}

		start := time.Now()

		// Build and execute an Apache Beam pipeline for this batch
		pipeline, scope := beam.NewPipelineWithRoot()
		rawMessages := beam.CreateList(scope, batch)
		BuildBeamPipeline(scope, rawMessages)

		if err := beamx.Run(ctx, pipeline); err != nil {
			log.Printf("[BeamPipeline] Beam execution error: %v", err)
			continue
		}

		atomic.AddInt64(&p.stats.beamRuns, 1)
		batchLatency := time.Since(start)

		// Drain results collected by the Beam sink DoFn
		results := beamResults.Drain()

		for _, result := range results {
			if err := p.esSink.BufferAndFlush(ctx, result); err != nil {
				log.Printf("[BeamPipeline] ES write error: %v", err)
			}

			atomic.AddInt64(&p.stats.totalProcessed, 1)

			// Per-message latency approximation
			perMsg := float64(batchLatency.Microseconds()) / float64(len(results)) / 1000.0
			atomic.AddInt64(&p.stats.latencySum, int64(perMsg*1000))
			atomic.AddInt64(&p.stats.latencyCount, 1)

			if result.FraudFlag {
				atomic.AddInt64(&p.stats.fraudDetected, 1)
				log.Printf("[FRAUD] 🚨 %s → %s | ₹%.2f (EWMA: ₹%.2f, %.1f× deviation)",
					result.SenderID, result.ReceiverID, result.Amount, result.EWMA,
					result.Amount/result.EWMA)

				p.stats.recentFraudsLock.Lock()
				p.stats.recentFrauds = append(p.stats.recentFrauds, result)
				if len(p.stats.recentFrauds) > 500 {
					p.stats.recentFrauds = p.stats.recentFrauds[len(p.stats.recentFrauds)-500:]
				}
				p.stats.recentFraudsLock.Unlock()
			}
		}

		if len(results) > 0 {
			log.Printf("[BeamPipeline] Batch #%d: %d messages processed in %v (frauds: %d)",
				atomic.LoadInt64(&p.stats.beamRuns), len(results), batchLatency,
				atomic.LoadInt64(&p.stats.fraudDetected))
		}
	}

	log.Println("[BeamPipeline] Shutting down...")
	_ = p.esSink.Flush(context.Background())
	return p.reader.Close()
}

// readBatch reads up to maxSize messages from Kafka within the given timeout.
func (p *Pipeline) readBatch(ctx context.Context, maxSize int, timeout time.Duration) [][]byte {
	batch := make([][]byte, 0, maxSize)
	deadline := time.After(timeout)

	for len(batch) < maxSize {
		select {
		case <-ctx.Done():
			return batch
		case <-deadline:
			return batch
		default:
			readCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			msg, err := p.reader.ReadMessage(readCtx)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return batch
				}
				if len(batch) > 0 {
					return batch
				}
				continue
			}
			batch = append(batch, msg.Value)
		}
	}

	return batch
}
