package mockupi

import (
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"
)

// ─────────────────────────────────────────────────────────────
//  DATA STRUCTURES
// ─────────────────────────────────────────────────────────────

// UPIAccount represents a mock UPI account.
type UPIAccount struct {
	ID      string  `json:"id"`      // e.g. "user1@mockupi"
	Name    string  `json:"name"`    // e.g. "Rahul Sharma"
	Balance float64 `json:"balance"` // current balance in ₹
	Type    string  `json:"type"`    // "user" or "merchant"
}

// UPITransaction represents a single UPI transfer with fraud analysis.
type UPITransaction struct {
	ID         string    `json:"id"`
	Sender     string    `json:"sender"`
	Receiver   string    `json:"receiver"`
	Amount     float64   `json:"amount"`
	Status     string    `json:"status"`      // "success", "failed", "blocked"
	FraudFlag  bool      `json:"fraud_flag"`
	FraudLevel string    `json:"fraud_level"` // "none", "warning", "critical"
	EWMA       float64   `json:"ewma"`
	Deviation  float64   `json:"deviation"`
	RiskScore  float64   `json:"risk_score"`
	Rules      []string  `json:"rules"`
	Message    string    `json:"message"`
	Timestamp  time.Time `json:"timestamp"`
}

// FraudAlert represents a generated fraud alert.
type FraudAlert struct {
	ID        int       `json:"id"`
	TxnID     string    `json:"txn_id"`
	Sender    string    `json:"sender"`
	Receiver  string    `json:"receiver"`
	Amount    float64   `json:"amount"`
	EWMA      float64   `json:"ewma"`
	Deviation float64   `json:"deviation"`
	RiskScore float64   `json:"risk_score"`
	Rules     []string  `json:"rules"`
	AlertType string    `json:"alert_type"`
	Severity  string    `json:"severity"` // "warning", "critical"
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
}

// SimulationConfig controls the concurrent simulation parameters.
type SimulationConfig struct {
	NumUsers    int  `json:"num_users"`
	TxnsPerUser int  `json:"txns_per_user"`
	IncludeFraud bool `json:"include_fraud"`
}

// SimulationResult holds the outcome of a concurrent simulation.
type SimulationResult struct {
	TotalTransactions int              `json:"total_transactions"`
	SuccessCount      int              `json:"success_count"`
	FailedCount       int              `json:"failed_count"`
	FraudDetected     int              `json:"fraud_detected"`
	AlertsGenerated   int              `json:"alerts_generated"`
	Duration          string           `json:"duration"`
	Transactions      []UPITransaction `json:"transactions"`
}

// ─────────────────────────────────────────────────────────────
//  EWMA ENGINE (standalone, no Kafka dependency)
// ─────────────────────────────────────────────────────────────

type txnRecord struct {
	amount    float64
	receiver  string
	timestamp time.Time
}

type senderProfile struct {
	ewma      float64
	ewmaVar   float64            // EWMA of squared deviations (for std-dev)
	count     int
	recent    []txnRecord        // sliding window of recent txns
	receivers map[string]int     // receiver → cumulative txn count
}

type fraudResult struct {
	isFraud   bool
	level     string   // "none", "warning", "critical"
	score     float64  // 0.0 – 1.0 composite risk score
	rules     []string // human-readable rule names that fired
	alertType string
}

// ─────────────────────────────────────────────────────────────
//  MOCK UPI SYSTEM
// ─────────────────────────────────────────────────────────────

// MockUPISystem is the main engine for the mock UPI demo.
type MockUPISystem struct {
	mu           sync.Mutex
	accounts     map[string]*UPIAccount
	transactions []UPITransaction
	alerts       []FraudAlert
	profiles     map[string]*senderProfile
	txnCounter   int
	alertCounter int

	// EWMA / fraud detection config
	alpha     float64 // EWMA smoothing factor (0.3)
	threshold float64 // fraud threshold multiplier (3.0×)
}

// NewMockUPISystem creates a fresh mock UPI system with pre-loaded accounts.
func NewMockUPISystem() *MockUPISystem {
	sys := &MockUPISystem{
		accounts:     make(map[string]*UPIAccount),
		transactions: make([]UPITransaction, 0, 256),
		alerts:       make([]FraudAlert, 0, 64),
		profiles:     make(map[string]*senderProfile),
		alpha:        0.3,
		threshold:    3.0,
	}
	sys.seedAccounts()
	return sys
}

// seedAccounts creates the initial mock UPI accounts.
func (s *MockUPISystem) seedAccounts() {
	users := []struct{ id, name string }{
		{"user1@mockupi", "Rahul Sharma"},
		{"user2@mockupi", "Priya Patel"},
		{"user3@mockupi", "Amit Kumar"},
		{"user4@mockupi", "Sneha Reddy"},
		{"user5@mockupi", "Vikram Singh"},
	}
	merchants := []struct{ id, name string }{
		{"merchant1@mockupi", "QuickMart Store"},
		{"merchant2@mockupi", "FoodExpress"},
		{"merchant3@mockupi", "TechGadgets Online"},
	}

	for _, u := range users {
		s.accounts[u.id] = &UPIAccount{
			ID: u.id, Name: u.name, Balance: 50000, Type: "user",
		}
	}
	for _, m := range merchants {
		s.accounts[m.id] = &UPIAccount{
			ID: m.id, Name: m.name, Balance: 100000, Type: "merchant",
		}
	}
}

// ─────────────────────────────────────────────────────────────
//  PUBLIC API
// ─────────────────────────────────────────────────────────────

// GetAccounts returns all accounts (users first, then merchants).
func (s *MockUPISystem) GetAccounts() []*UPIAccount {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]*UPIAccount, 0, len(s.accounts))
	for _, a := range s.accounts {
		if a.Type == "user" {
			result = append(result, a)
		}
	}
	for _, a := range s.accounts {
		if a.Type == "merchant" {
			result = append(result, a)
		}
	}
	return result
}

// Transfer executes a UPI transfer and runs fraud detection.
func (s *MockUPISystem) Transfer(senderID, receiverID string, amount float64) UPITransaction {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.txnCounter++
	txnID := fmt.Sprintf("TXN_%06d", s.txnCounter)
	now := time.Now()

	// Validate accounts
	sender, sOk := s.accounts[senderID]
	receiver, rOk := s.accounts[receiverID]

	if !sOk || !rOk {
		txn := UPITransaction{
			ID: txnID, Sender: senderID, Receiver: receiverID, Amount: amount,
			Status: "failed", FraudFlag: false, FraudLevel: "none",
			Message: "❌ Invalid UPI ID — account not found", Timestamp: now,
		}
		s.transactions = append(s.transactions, txn)
		return txn
	}

	if senderID == receiverID {
		txn := UPITransaction{
			ID: txnID, Sender: senderID, Receiver: receiverID, Amount: amount,
			Status: "failed", FraudFlag: false, FraudLevel: "none",
			Message: "❌ Cannot transfer to yourself", Timestamp: now,
		}
		s.transactions = append(s.transactions, txn)
		return txn
	}

	if amount <= 0 {
		txn := UPITransaction{
			ID: txnID, Sender: senderID, Receiver: receiverID, Amount: amount,
			Status: "failed", FraudFlag: false, FraudLevel: "none",
			Message: "❌ Amount must be positive", Timestamp: now,
		}
		s.transactions = append(s.transactions, txn)
		return txn
	}

	// --- Multi-rule fraud detection engine ---
	profile := s.getOrCreateProfile(senderID)
	prevEWMA := profile.ewma
	prevCount := profile.count

	// Run all fraud rules BEFORE updating the profile
	fr := s.checkFraud(senderID, receiverID, amount, sender.Balance, profile)

	// Update sender profile with this transaction
	s.updateProfile(senderID, receiverID, amount)

	deviation := amount - prevEWMA
	displayEWMA := math.Round(prevEWMA*100) / 100
	if prevCount < 3 {
		displayEWMA = math.Round(s.getProfileEWMA(senderID)*100) / 100
	}

	isFraud := fr.isFraud
	fraudLevel := fr.level
	alertType := fr.alertType

	// Check balance
	if sender.Balance < amount {
		txn := UPITransaction{
			ID: txnID, Sender: senderID, Receiver: receiverID, Amount: amount,
			Status: "failed", FraudFlag: isFraud, FraudLevel: fraudLevel,
			EWMA: displayEWMA, Deviation: math.Round(deviation*100) / 100,
			RiskScore: math.Round(fr.score*100) / 100, Rules: fr.rules,
			Message: fmt.Sprintf("❌ Insufficient balance (₹%.0f available)", sender.Balance),
			Timestamp: now,
		}
		s.transactions = append(s.transactions, txn)
		if isFraud {
			s.generateAlert(txn, alertType)
		}
		return txn
	}

	// If fraud is critical → BLOCK the transaction
	if fraudLevel == "critical" {
		rulesSummary := joinRules(fr.rules)
		txn := UPITransaction{
			ID: txnID, Sender: senderID, Receiver: receiverID, Amount: amount,
			Status: "blocked", FraudFlag: true, FraudLevel: "critical",
			EWMA: displayEWMA, Deviation: math.Round(deviation*100) / 100,
			RiskScore: math.Round(fr.score*100) / 100, Rules: fr.rules,
			Message: fmt.Sprintf("🚨 BLOCKED — Risk %.0f%% [%s]", fr.score*100, rulesSummary),
			Timestamp: now,
		}
		s.transactions = append(s.transactions, txn)
		s.generateAlert(txn, alertType)
		return txn
	}

	// Execute transfer
	sender.Balance -= amount
	receiver.Balance += amount

	status := "success"
	msg := fmt.Sprintf("✅ ₹%.0f sent to %s", amount, receiver.Name)

	if isFraud {
		rulesSummary := joinRules(fr.rules)
		msg = fmt.Sprintf("⚠️ ₹%.0f sent to %s — flagged (risk %.0f%%) [%s]", amount, receiver.Name, fr.score*100, rulesSummary)
	}

	txn := UPITransaction{
		ID: txnID, Sender: senderID, Receiver: receiverID, Amount: amount,
		Status: status, FraudFlag: isFraud, FraudLevel: fraudLevel,
		EWMA: displayEWMA, Deviation: math.Round(deviation*100) / 100,
		RiskScore: math.Round(fr.score*100) / 100, Rules: fr.rules,
		Message: msg, Timestamp: now,
	}
	s.transactions = append(s.transactions, txn)

	if isFraud {
		s.generateAlert(txn, alertType)
	}

	return txn
}

// GetTransactions returns all transactions (newest first).
func (s *MockUPISystem) GetTransactions() []UPITransaction {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]UPITransaction, len(s.transactions))
	copy(result, s.transactions)
	for i, j := 0, len(result)-1; i < j; i, j = i+1, j-1 {
		result[i], result[j] = result[j], result[i]
	}
	return result
}

// GetAlerts returns all fraud alerts (newest first).
func (s *MockUPISystem) GetAlerts() []FraudAlert {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]FraudAlert, len(s.alerts))
	copy(result, s.alerts)
	for i, j := 0, len(result)-1; i < j; i, j = i+1, j-1 {
		result[i], result[j] = result[j], result[i]
	}
	return result
}

// Reset resets the entire system to initial state.
func (s *MockUPISystem) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accounts = make(map[string]*UPIAccount)
	s.transactions = make([]UPITransaction, 0, 256)
	s.alerts = make([]FraudAlert, 0, 64)
	s.profiles = make(map[string]*senderProfile)
	s.txnCounter = 0
	s.alertCounter = 0
	s.seedAccounts()
}

// RunSimulation executes a concurrent transaction simulation.
func (s *MockUPISystem) RunSimulation(cfg SimulationConfig) SimulationResult {
	start := time.Now()

	if cfg.NumUsers <= 0 {
		cfg.NumUsers = 5
	}
	if cfg.TxnsPerUser <= 0 {
		cfg.TxnsPerUser = 20
	}

	// Get user and merchant accounts
	users := make([]string, 0)
	merchants := make([]string, 0)
	s.mu.Lock()
	for id, a := range s.accounts {
		if a.Type == "user" {
			users = append(users, id)
		} else {
			merchants = append(merchants, id)
		}
	}
	s.mu.Unlock()

	if len(users) == 0 || len(merchants) == 0 {
		return SimulationResult{Duration: "0s"}
	}

	if cfg.NumUsers > len(users) {
		cfg.NumUsers = len(users)
	}
	activeUsers := users[:cfg.NumUsers]

	// Concurrent simulation: each user gets their own goroutine
	var wg sync.WaitGroup
	allTxns := make([][]UPITransaction, cfg.NumUsers)

	for i, userID := range activeUsers {
		wg.Add(1)
		go func(idx int, uid string) {
			defer wg.Done()
			txns := make([]UPITransaction, 0, cfg.TxnsPerUser)

			for j := 0; j < cfg.TxnsPerUser; j++ {
				receiver := merchants[rand.Intn(len(merchants))]
				var amount float64

				if cfg.IncludeFraud && rand.Float64() < 0.20 {
					// 20% chance: varied fraud patterns
					switch rand.Intn(5) {
					case 0: // Large spike → EWMA Spike + Statistical Outlier
						amount = 15000 + rand.Float64()*35000
					case 1: // Suspicious round amount
						rounds := []float64{10000, 15000, 20000, 25000, 50000}
						amount = rounds[rand.Intn(len(rounds))]
					case 2: // Moderate anomaly (~3-8× normal avg)
						amount = 2000 + rand.Float64()*4000
					case 3: // Rapid burst to same receiver → velocity + repeated receiver
						receiver = merchants[0]
						amount = 100 + rand.Float64()*500
					case 4: // Near-balance drain attempt
						amount = 40000 + rand.Float64()*8000
					}
				} else {
					// Normal transaction
					amount = 100 + rand.Float64()*900
				}
				amount = math.Round(amount*100) / 100

				txn := s.Transfer(uid, receiver, amount)
				txns = append(txns, txn)

				time.Sleep(time.Millisecond * time.Duration(5+rand.Intn(15)))
			}

			allTxns[idx] = txns
		}(i, userID)
	}

	wg.Wait()
	elapsed := time.Since(start)

	// Aggregate results
	var totalTxns, successCount, failedCount, fraudCount int
	var flatTxns []UPITransaction
	for _, batch := range allTxns {
		for _, txn := range batch {
			totalTxns++
			switch txn.Status {
			case "success":
				successCount++
			case "failed", "blocked":
				failedCount++
			}
			if txn.FraudFlag {
				fraudCount++
			}
			flatTxns = append(flatTxns, txn)
		}
	}

	s.mu.Lock()
	alertCount := len(s.alerts)
	s.mu.Unlock()

	return SimulationResult{
		TotalTransactions: totalTxns,
		SuccessCount:      successCount,
		FailedCount:       failedCount,
		FraudDetected:     fraudCount,
		AlertsGenerated:   alertCount,
		Duration:          elapsed.String(),
		Transactions:      flatTxns,
	}
}

// ─────────────────────────────────────────────────────────────
//  INTERNAL HELPERS
// ─────────────────────────────────────────────────────────────

const maxRecentTxns = 20

func joinRules(rules []string) string {
	s := ""
	for i, r := range rules {
		if i > 0 {
			s += ", "
		}
		s += r
	}
	return s
}

func (s *MockUPISystem) getOrCreateProfile(senderID string) *senderProfile {
	p, exists := s.profiles[senderID]
	if !exists {
		p = &senderProfile{
			recent:    make([]txnRecord, 0, maxRecentTxns),
			receivers: make(map[string]int),
		}
		s.profiles[senderID] = p
	}
	return p
}

func (s *MockUPISystem) getProfileEWMA(senderID string) float64 {
	p, exists := s.profiles[senderID]
	if !exists {
		return 0
	}
	return p.ewma
}

func (s *MockUPISystem) updateProfile(senderID, receiverID string, amount float64) {
	p := s.getOrCreateProfile(senderID)
	p.count++

	if p.count == 1 {
		p.ewma = amount
		p.ewmaVar = 0
	} else {
		diff := amount - p.ewma
		p.ewma = s.alpha*amount + (1-s.alpha)*p.ewma
		p.ewmaVar = s.alpha*(diff*diff) + (1-s.alpha)*p.ewmaVar
	}

	rec := txnRecord{amount: amount, receiver: receiverID, timestamp: time.Now()}
	if len(p.recent) >= maxRecentTxns {
		p.recent = p.recent[1:]
	}
	p.recent = append(p.recent, rec)
	p.receivers[receiverID]++
}

// checkFraud runs 8 fraud-detection rules and returns a composite result.
func (s *MockUPISystem) checkFraud(senderID, receiverID string, amount, balance float64, p *senderProfile) fraudResult {
	rules := make([]string, 0)
	score := 0.0

	// Rule 1: EWMA Spike — amount significantly exceeds moving average
	if p.count >= 3 && p.ewma > 0 {
		ratio := amount / p.ewma
		if ratio > 4.0 {
			rules = append(rules, "EWMA Spike (Extreme)")
			score += 0.45
		} else if ratio > 2.5 {
			rules = append(rules, "EWMA Spike")
			score += 0.25
		}
	}

	// Rule 2: Statistical Outlier — z-score from EWMA variance
	if p.count >= 5 && p.ewmaVar > 1 {
		stdDev := math.Sqrt(p.ewmaVar)
		zScore := (amount - p.ewma) / stdDev
		if zScore > 3.5 {
			rules = append(rules, "Statistical Outlier (z>3.5)")
			score += 0.4
		} else if zScore > 2.0 {
			rules = append(rules, "Statistical Outlier (z>2)")
			score += 0.2
		}
	}

	// Rule 3: Velocity — too many transactions in a short window
	now := time.Now()
	recentCount := 0
	cutoff2m := now.Add(-2 * time.Minute)
	for _, r := range p.recent {
		if r.timestamp.After(cutoff2m) {
			recentCount++
		}
	}
	if recentCount >= 8 {
		rules = append(rules, "High Velocity (8+ in 2min)")
		score += 0.35
	} else if recentCount >= 5 {
		rules = append(rules, "Elevated Velocity (5+ in 2min)")
		score += 0.15
	}

	// Rule 4: New Receiver + High Amount — first-time payee with above-average amount
	if p.count >= 3 && p.ewma > 0 {
		if _, known := p.receivers[receiverID]; !known && amount > p.ewma*1.5 {
			rules = append(rules, "New Receiver + High Amount")
			score += 0.2
		}
	}

	// Rule 5: Balance Drain — spending a large fraction of available balance
	if balance > 0 {
		drainPct := amount / balance
		if drainPct > 0.9 {
			rules = append(rules, "Balance Drain (>90%)")
			score += 0.35
		} else if drainPct > 0.7 {
			rules = append(rules, "Balance Drain (>70%)")
			score += 0.15
		}
	}

	// Rule 6: Repeated Receiver — rapid transfers to the same payee
	sameRecvCount := 0
	cutoff5m := now.Add(-5 * time.Minute)
	for _, r := range p.recent {
		if r.receiver == receiverID && r.timestamp.After(cutoff5m) {
			sameRecvCount++
		}
	}
	if sameRecvCount >= 4 {
		rules = append(rules, "Repeated Receiver (4+ in 5min)")
		score += 0.25
	}

	// Rule 7: Round Amount — exact multiples of ₹5,000 at or above ₹10,000
	if amount >= 10000 && math.Mod(amount, 5000) == 0 {
		rules = append(rules, "Suspicious Round Amount")
		score += 0.1
	}

	// Rule 8: Micro-Transaction Probe — suspiciously tiny amount after normal spending
	if p.count >= 3 && p.ewma > 500 && amount < 10 {
		rules = append(rules, "Micro-Transaction Probe")
		score += 0.2
	}

	// Cap at 1.0
	if score > 1.0 {
		score = 1.0
	}

	if score >= 0.55 {
		return fraudResult{isFraud: true, level: "critical", score: score, rules: rules, alertType: "Multi-Rule Fraud — Critical"}
	}
	if score >= 0.25 {
		return fraudResult{isFraud: true, level: "warning", score: score, rules: rules, alertType: "Multi-Rule Fraud — Warning"}
	}
	return fraudResult{level: "none", score: score, rules: rules}
}

// generateAlert creates a fraud alert from a suspicious transaction.
func (s *MockUPISystem) generateAlert(txn UPITransaction, alertType string) {
	s.alertCounter++

	severity := "warning"
	if txn.FraudLevel == "critical" {
		severity = "critical"
	}

	alert := FraudAlert{
		ID:        s.alertCounter,
		TxnID:     txn.ID,
		Sender:    txn.Sender,
		Receiver:  txn.Receiver,
		Amount:    txn.Amount,
		EWMA:      txn.EWMA,
		Deviation: txn.Deviation,
		RiskScore: txn.RiskScore,
		Rules:     txn.Rules,
		AlertType: alertType,
		Severity:  severity,
		Message:   txn.Message,
		Timestamp: txn.Timestamp,
	}

	s.alerts = append(s.alerts, alert)
}
