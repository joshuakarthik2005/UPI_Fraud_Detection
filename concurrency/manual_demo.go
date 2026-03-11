package concurrency

import (
	"fmt"
	"sync"
	"time"
)

// ManualDemo provides an interactive conflict resolution demo
// where individual client operations can be triggered manually.
type ManualDemo struct {
	mu       sync.Mutex
	store    *AccountStore
	eventLog []ManualEvent
}

// ManualEvent records a single manual operation and its outcome.
type ManualEvent struct {
	ID           int       `json:"id"`
	ClientID     string    `json:"client_id"`
	Action       string    `json:"action"`
	Amount       int       `json:"amount"`
	Strategy     string    `json:"strategy"`
	Version      int       `json:"version"`
	OldBalance   int       `json:"old_balance"`
	NewBalance   int       `json:"new_balance"`
	Success      bool      `json:"success"`
	Message      string    `json:"message"`
	Timestamp    time.Time `json:"timestamp"`
}

// ManualState represents the current state of the manual demo.
type ManualState struct {
	Resource *Resource     `json:"resource"`
	Events   []ManualEvent `json:"events"`
}

// NewManualDemo creates a new interactive demo instance.
func NewManualDemo() *ManualDemo {
	return &ManualDemo{
		store:    NewAccountStoreWithBalance(10000),
		eventLog: make([]ManualEvent, 0),
	}
}

// GetState returns the current resource state and event history.
func (d *ManualDemo) GetState() ManualState {
	d.mu.Lock()
	defer d.mu.Unlock()
	res, _ := d.store.GetResource("account_001")
	events := make([]ManualEvent, len(d.eventLog))
	copy(events, d.eventLog)
	return ManualState{
		Resource: res,
		Events:   events,
	}
}

// Reset resets the demo to initial state (balance=10000, version=1).
func (d *ManualDemo) Reset() ManualState {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.store.Reset(10000)
	d.eventLog = d.eventLog[:0]
	res, _ := d.store.GetResource("account_001")
	return ManualState{
		Resource: res,
		Events:   d.eventLog,
	}
}

// ClientUpdate performs a manual update for a specific client
// using the version control strategy (optimistic concurrency).
// The client must supply the version they read — stale versions are rejected.
func (d *ManualDemo) ClientUpdate(clientID string, amount int, clientVersion int) ManualEvent {
	d.mu.Lock()
	defer d.mu.Unlock()

	res, _ := d.store.GetResource("account_001")
	oldBal := res.Balance
	currentVersion := res.Version

	ok, _ := d.store.VersionedUpdate("account_001", clientID, amount, clientVersion)

	var event ManualEvent
	if ok {
		newRes, _ := d.store.GetResource("account_001")
		event = ManualEvent{
			ID:         len(d.eventLog) + 1,
			ClientID:   clientID,
			Action:     "UPDATE",
			Amount:     amount,
			Strategy:   "version_control",
			Version:    clientVersion,
			OldBalance: oldBal,
			NewBalance: newRes.Balance,
			Success:    true,
			Message:    fmt.Sprintf("✓ Debit accepted. Version %d → %d. Balance: ₹%d → ₹%d", clientVersion, newRes.Version, oldBal, newRes.Balance),
			Timestamp:  time.Now(),
		}
	} else {
		event = ManualEvent{
			ID:         len(d.eventLog) + 1,
			ClientID:   clientID,
			Action:     "UPDATE",
			Amount:     amount,
			Strategy:   "version_control",
			Version:    clientVersion,
			OldBalance: oldBal,
			NewBalance: oldBal,
			Success:    false,
			Message:    fmt.Sprintf("✗ CONFLICT! %s tried version %d but current is %d. Debit rejected — must re-read first.", clientID, clientVersion, currentVersion),
			Timestamp:  time.Now(),
		}
	}

	d.eventLog = append(d.eventLog, event)
	return event
}

// ClientRead returns the current resource state for a client (simulates a read).
func (d *ManualDemo) ClientRead(clientID string) ManualEvent {
	d.mu.Lock()
	defer d.mu.Unlock()

	res, _ := d.store.GetResource("account_001")

	event := ManualEvent{
		ID:         len(d.eventLog) + 1,
		ClientID:   clientID,
		Action:     "READ",
		Amount:     0,
		Strategy:   "version_control",
		Version:    res.Version,
		OldBalance: res.Balance,
		NewBalance: res.Balance,
		Success:    true,
		Message:    fmt.Sprintf("📖 %s reads: Balance = ₹%d, Version = %d", clientID, res.Balance, res.Version),
		Timestamp:  time.Now(),
	}

	d.eventLog = append(d.eventLog, event)
	return event
}
