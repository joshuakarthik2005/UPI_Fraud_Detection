package tests

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"gobeam/config"
	"gobeam/models"
	"gobeam/pipeline"
)

// ============================================================
//  EWMA TESTS
// ============================================================

func TestEWMAFirstTransaction(t *testing.T) {
	cfg := config.DefaultConfig()
	engine := pipeline.NewEWMAEngine(cfg)

	txn := &models.Transaction{
		TxnID:     "txn_001",
		SenderID:  "user_001",
		Amount:    300.0,
		Timestamp: time.Now(),
	}

	ewma := engine.Update(txn)

	if ewma != 300.0 {
		t.Errorf("First EWMA should equal transaction amount. Got %.2f, want 300.00", ewma)
	}
}

func TestEWMASequence(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EWMAAlpha = 0.3
	engine := pipeline.NewEWMAEngine(cfg)

	amounts := []float64{200, 300, 250, 280}
	now := time.Now()

	var lastEWMA float64
	for i, amt := range amounts {
		txn := &models.Transaction{
			TxnID:     "txn_seq",
			SenderID:  "user_001",
			Amount:    amt,
			Timestamp: now.Add(time.Duration(i) * time.Second),
		}
		lastEWMA = engine.Update(txn)
	}

	// Manual calculation:
	// EWMA1 = 200
	// EWMA2 = 0.3*300 + 0.7*200 = 90 + 140 = 230
	// EWMA3 = 0.3*250 + 0.7*230 = 75 + 161 = 236
	// EWMA4 = 0.3*280 + 0.7*236 = 84 + 165.2 = 249.2
	expected := 249.2
	if math.Abs(lastEWMA-expected) > 0.1 {
		t.Errorf("EWMA sequence incorrect. Got %.2f, want %.2f", lastEWMA, expected)
	}
}

func TestEWMAMultipleUsers(t *testing.T) {
	cfg := config.DefaultConfig()
	engine := pipeline.NewEWMAEngine(cfg)
	now := time.Now()

	// User A
	engine.Update(&models.Transaction{SenderID: "A", Amount: 100, Timestamp: now})
	// User B
	engine.Update(&models.Transaction{SenderID: "B", Amount: 500, Timestamp: now})
	// User A again
	ewmaA := engine.Update(&models.Transaction{SenderID: "A", Amount: 200, Timestamp: now.Add(time.Second)})
	ewmaB, _ := engine.GetEWMA("B")

	// A: EWMA1=100, EWMA2 = 0.3*200 + 0.7*100 = 130
	if math.Abs(ewmaA-130) > 0.1 {
		t.Errorf("User A EWMA = %.2f, want 130.00", ewmaA)
	}
	// B: only one txn
	if ewmaB != 500.0 {
		t.Errorf("User B EWMA = %.2f, want 500.00", ewmaB)
	}
}

func TestEWMAWindowEviction(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.WindowSize = 5 * time.Minute
	engine := pipeline.NewEWMAEngine(cfg)

	now := time.Now()
	// Old transaction
	engine.Update(&models.Transaction{SenderID: "user_001", Amount: 100, Timestamp: now.Add(-10 * time.Minute)})
	// Recent transaction
	ewma := engine.Update(&models.Transaction{SenderID: "user_001", Amount: 300, Timestamp: now})

	// The EWMA computation still applies the formula, but old txns get evicted from window
	t.Logf("EWMA after window eviction: %.2f", ewma)
}

// ============================================================
//  FRAUD DETECTION TESTS
// ============================================================

func TestFraudDetection_FlagsFraud(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.FraudThresholdMultiplier = 3.0
	detector := pipeline.NewFraudDetector(cfg)

	txn := &models.Transaction{
		TxnID:      "txn_fraud",
		SenderID:   "user_001",
		ReceiverID: "merchant_001",
		Amount:     8000,
		Timestamp:  time.Now(),
	}

	// EWMA of 260 → threshold = 780 → 8000 > 780 → fraud
	result := detector.Evaluate(txn, 260)

	if !result.FraudFlag {
		t.Error("Expected fraud flag to be true for 8000 with EWMA 260")
	}
	if result.Deviation != 7740 {
		t.Errorf("Deviation = %.2f, want 7740.00", result.Deviation)
	}
}

func TestFraudDetection_NormalTransaction(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.FraudThresholdMultiplier = 3.0
	detector := pipeline.NewFraudDetector(cfg)

	txn := &models.Transaction{
		TxnID:      "txn_normal",
		SenderID:   "user_002",
		ReceiverID: "merchant_002",
		Amount:     350,
		Timestamp:  time.Now(),
	}

	// EWMA of 300 → threshold = 900 → 350 < 900 → normal
	result := detector.Evaluate(txn, 300)

	if result.FraudFlag {
		t.Error("Expected fraud flag to be false for 350 with EWMA 300")
	}
}

func TestFraudDetection_BoundaryCase(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.FraudThresholdMultiplier = 3.0
	detector := pipeline.NewFraudDetector(cfg)

	txn := &models.Transaction{
		TxnID:   "txn_boundary",
		SenderID: "user_003",
		Amount:  900, // exactly at threshold
		Timestamp: time.Now(),
	}

	// EWMA of 300 → threshold = 900 → 900 is NOT > 900 → not fraud
	result := detector.Evaluate(txn, 300)
	if result.FraudFlag {
		t.Error("Boundary case: amount == threshold should NOT be fraud")
	}
}

func TestFraudDetection_ZeroEWMA(t *testing.T) {
	cfg := config.DefaultConfig()
	detector := pipeline.NewFraudDetector(cfg)

	txn := &models.Transaction{
		SenderID: "new_user",
		Amount:   5000,
		Timestamp: time.Now(),
	}

	// EWMA of 0 should not flag fraud (first transaction)
	result := detector.Evaluate(txn, 0)
	if result.FraudFlag {
		t.Error("Zero EWMA should not flag fraud")
	}
}

// ============================================================
//  PARSE TESTS
// ============================================================

func TestParseTransaction_Valid(t *testing.T) {
	raw := `{"txn_id":"t1","sender_id":"s1","receiver_id":"r1","amount":250.50,"timestamp":"2026-03-09T10:00:00Z"}`
	txn, err := pipeline.ParseTransaction([]byte(raw))
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if txn.TxnID != "t1" {
		t.Errorf("TxnID = %s, want t1", txn.TxnID)
	}
	if txn.Amount != 250.50 {
		t.Errorf("Amount = %.2f, want 250.50", txn.Amount)
	}
}

func TestParseTransaction_InvalidJSON(t *testing.T) {
	_, err := pipeline.ParseTransaction([]byte("not json"))
	if err == nil {
		t.Error("Expected error for invalid JSON")
	}
}

func TestParseTransaction_MissingFields(t *testing.T) {
	_, err := pipeline.ParseTransaction([]byte(`{"amount": 100}`))
	if err == nil {
		t.Error("Expected error for missing required fields")
	}
}

// ============================================================
//  INTEGRATION: EWMA + FRAUD DETECTION
// ============================================================

func TestEndToEnd_FraudScenario(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EWMAAlpha = 0.3
	cfg.FraudThresholdMultiplier = 3.0

	engine := pipeline.NewEWMAEngine(cfg)
	detector := pipeline.NewFraudDetector(cfg)
	now := time.Now()

	// Build up normal behaviour
	normalAmounts := []float64{200, 300, 250, 280, 320, 290, 310, 270, 260, 300}
	for i, amt := range normalAmounts {
		txn := &models.Transaction{
			SenderID:  "user_test",
			Amount:    amt,
			Timestamp: now.Add(time.Duration(i) * time.Minute),
		}
		ewma := engine.Update(txn)
		result := detector.Evaluate(txn, ewma)
		if result.FraudFlag {
			t.Errorf("Normal txn %d (₹%.0f) wrongly flagged as fraud (EWMA: %.2f)", i, amt, ewma)
		}
	}

	// Now inject a fraudulent transaction
	fraudTxn := &models.Transaction{
		TxnID:     "txn_fraud_test",
		SenderID:  "user_test",
		Amount:    15000,
		Timestamp: now.Add(11 * time.Minute),
	}
	ewma := engine.Update(fraudTxn)
	result := detector.Evaluate(fraudTxn, ewma)

	if !result.FraudFlag {
		t.Errorf("Fraud txn (₹15000) not detected! EWMA=%.2f, threshold=%.2f",
			ewma, ewma*cfg.FraudThresholdMultiplier)
	}

	t.Logf("✓ Fraud detected: Amount=₹%.0f, EWMA=₹%.2f, Deviation=₹%.2f",
		result.Amount, result.EWMA, result.Deviation)
}

// ============================================================
//  MODEL SERIALIZATION
// ============================================================

func TestFraudResultJSON(t *testing.T) {
	result := models.FraudResult{
		TxnID:     "txn_001",
		SenderID:  "user_001",
		Amount:    15000,
		EWMA:      260,
		Deviation: 14740,
		FraudFlag: true,
		Timestamp: time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC),
	}

	data, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("Marshal error: %v", err)
	}

	var decoded models.FraudResult
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal error: %v", err)
	}

	if decoded.FraudFlag != true {
		t.Error("FraudFlag not preserved")
	}
	if decoded.Amount != 15000 {
		t.Errorf("Amount = %.2f, want 15000", decoded.Amount)
	}
}
