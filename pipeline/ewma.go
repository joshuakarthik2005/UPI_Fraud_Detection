package pipeline

import (
	"sync"
	"time"

	"gobeam/config"
	"gobeam/models"
)

// EWMAState holds the EWMA state for a single sender.
type EWMAState struct {
	Value        float64
	Count        int
	Transactions []timedAmount
}

type timedAmount struct {
	Amount    float64
	Timestamp time.Time
}

// EWMAEngine computes Exponentially Weighted Moving Average per sender
// using sliding window semantics.
type EWMAEngine struct {
	mu     sync.RWMutex
	states map[string]*EWMAState
	cfg    *config.Config
}

// NewEWMAEngine creates a new EWMA computation engine.
func NewEWMAEngine(cfg *config.Config) *EWMAEngine {
	return &EWMAEngine{
		states: make(map[string]*EWMAState),
		cfg:    cfg,
	}
}

// Update processes a new transaction and returns the updated EWMA for the sender.
// Formula: EWMA_t = α * current_amount + (1 − α) * previous_EWMA
func (e *EWMAEngine) Update(txn *models.Transaction) float64 {
	e.mu.Lock()
	defer e.mu.Unlock()

	state, exists := e.states[txn.SenderID]
	if !exists {
		state = &EWMAState{
			Value:        txn.Amount,
			Count:        0,
			Transactions: make([]timedAmount, 0),
		}
		e.states[txn.SenderID] = state
	}

	// Evict transactions outside the sliding window
	cutoff := txn.Timestamp.Add(-e.cfg.WindowSize)
	filtered := state.Transactions[:0]
	for _, ta := range state.Transactions {
		if ta.Timestamp.After(cutoff) {
			filtered = append(filtered, ta)
		}
	}
	state.Transactions = filtered

	// Add the new transaction
	state.Transactions = append(state.Transactions, timedAmount{
		Amount:    txn.Amount,
		Timestamp: txn.Timestamp,
	})
	state.Count++

	// Compute EWMA over the window
	if state.Count == 1 {
		state.Value = txn.Amount
	} else {
		state.Value = e.cfg.EWMAAlpha*txn.Amount + (1-e.cfg.EWMAAlpha)*state.Value
	}

	return state.Value
}

// GetEWMA returns the current EWMA for a sender (thread-safe read).
func (e *EWMAEngine) GetEWMA(senderID string) (float64, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	state, exists := e.states[senderID]
	if !exists {
		return 0, false
	}
	return state.Value, true
}

// GetAllStates returns a snapshot of all sender EWMA states.
func (e *EWMAEngine) GetAllStates() map[string]float64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	snapshot := make(map[string]float64, len(e.states))
	for k, v := range e.states {
		snapshot[k] = v.Value
	}
	return snapshot
}
