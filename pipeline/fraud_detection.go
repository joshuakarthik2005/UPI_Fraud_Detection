package pipeline

import (
	"time"

	"gobeam/config"
	"gobeam/models"
)

// FraudDetector evaluates transactions against EWMA thresholds.
type FraudDetector struct {
	cfg *config.Config
}

// NewFraudDetector creates a new fraud detection engine.
func NewFraudDetector(cfg *config.Config) *FraudDetector {
	return &FraudDetector{cfg: cfg}
}

// Evaluate checks if a transaction is fraudulent based on EWMA.
// Rule: if amount > EWMA × threshold → fraud
func (fd *FraudDetector) Evaluate(txn *models.Transaction, ewma float64) *models.FraudResult {
	threshold := ewma * fd.cfg.FraudThresholdMultiplier
	isFraud := txn.Amount > threshold && ewma > 0
	deviation := txn.Amount - ewma

	return &models.FraudResult{
		TxnID:      txn.TxnID,
		SenderID:   txn.SenderID,
		ReceiverID: txn.ReceiverID,
		Amount:     txn.Amount,
		EWMA:       float64(int(ewma*100)) / 100,
		Deviation:  float64(int(deviation*100)) / 100,
		FraudFlag:  isFraud,
		Timestamp:  txn.Timestamp,
		DetectedAt: time.Now().UTC(),
	}
}
