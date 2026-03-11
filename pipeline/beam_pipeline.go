package pipeline

import (
	"github.com/apache/beam/sdks/v2/go/pkg/beam"
)

// BuildBeamPipeline constructs the Apache Beam pipeline graph for fraud detection.
//
// Pipeline graph:
//
//	Raw Messages (PCollection<[]byte>)
//	    │
//	    ▼  ParDo — ParseTransaction
//	Transactions (PCollection<Transaction>)
//	    │
//	    ▼  ParDo — EWMA + FraudDetection
//	FraudResults (PCollection<FraudResult>)
//	    │
//	    ▼  ParDo — CollectResults (sink)
//	    ⊥
func BuildBeamPipeline(s beam.Scope, rawMessages beam.PCollection) {
	s = s.Scope("FraudDetectionPipeline")

	// Stage 1: Parse raw Kafka bytes into Transaction structs
	transactions := beam.ParDo(s.Scope("ParseTransaction"), beamParseFn, rawMessages)

	// Stage 2+3: Compute EWMA per sender and evaluate fraud detection rules
	fraudResults := beam.ParDo(s.Scope("EWMAFraudDetection"), beamEWMAFraudFn, transactions)

	// Stage 4: Collect results for ES sink and dashboard stats
	beam.ParDo0(s.Scope("CollectResults"), beamCollectFn, fraudResults)
}
