package pipeline

import (
	"encoding/json"
	"reflect"
	"sync"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/register"

	"gobeam/config"
	"gobeam/models"
)

func init() {
	register.Function2x0(beamParseFn)
	register.Function2x0(beamEWMAFraudFn)
	register.Function1x0(beamCollectFn)
	register.Emitter1[models.Transaction]()
	register.Emitter1[models.FraudResult]()
	beam.RegisterType(reflect.TypeOf((*models.Transaction)(nil)).Elem())
	beam.RegisterType(reflect.TypeOf((*models.FraudResult)(nil)).Elem())
}

// ─────────────────────────────────────────────────────────────
//  SHARED ENGINES (Direct runner — single process)
// ─────────────────────────────────────────────────────────────

var (
	beamEWMA     *EWMAEngine
	beamDetector *FraudDetector
	beamResults  beamResultBuffer
)

type beamResultBuffer struct {
	mu      sync.Mutex
	results []*models.FraudResult
}

func (b *beamResultBuffer) Add(r *models.FraudResult) {
	b.mu.Lock()
	b.results = append(b.results, r)
	b.mu.Unlock()
}

func (b *beamResultBuffer) Drain() []*models.FraudResult {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.results
	b.results = nil
	return out
}

// InitBeamEngines initialises the shared EWMA and fraud-detection engines
// used by Beam DoFns running on the Direct runner.
func InitBeamEngines(cfg *config.Config) {
	beamEWMA = NewEWMAEngine(cfg)
	beamDetector = NewFraudDetector(cfg)
}

// ─────────────────────────────────────────────────────────────
//  BEAM DoFns (functional style, registered with register.*)
// ─────────────────────────────────────────────────────────────

// beamParseFn — Apache Beam ParDo: Parse raw Kafka bytes → Transaction.
func beamParseFn(raw []byte, emit func(models.Transaction)) {
	var txn models.Transaction
	if err := json.Unmarshal(raw, &txn); err != nil {
		return // skip unparseable messages
	}
	if txn.TxnID == "" || txn.SenderID == "" {
		return // skip incomplete records
	}
	emit(txn)
}

// beamEWMAFraudFn — Apache Beam ParDo: EWMA computation + fraud evaluation.
func beamEWMAFraudFn(txn models.Transaction, emit func(models.FraudResult)) {
	ewmaVal := beamEWMA.Update(&txn)
	result := beamDetector.Evaluate(&txn, ewmaVal)
	emit(*result)
}

// beamCollectFn — Apache Beam ParDo: collect results for downstream processing.
func beamCollectFn(result models.FraudResult) {
	r := result // local copy
	beamResults.Add(&r)
}
