package concurrency

import (
	"fmt"
	"sync"
	"time"
)

// Resource represents a shared UPI account with version control.
type Resource struct {
	Name          string    `json:"name"`
	Balance       int       `json:"balance"`
	Version       int       `json:"version"`
	LastUpdatedBy string    `json:"last_updated_by"`
	LastUpdatedAt time.Time `json:"last_updated_at"`
}

// OperationLog records a single client operation for audit/consistency proof.
type OperationLog struct {
	ClientID     string    `json:"client_id"`
	ResourceID   string    `json:"resource_id"`
	Action       string    `json:"action"`
	Amount       int       `json:"amount"`
	OldValue     int       `json:"old_value"`
	NewValue     int       `json:"new_value"`
	Version      int       `json:"version"`
	Success      bool      `json:"success"`
	Timestamp    time.Time `json:"timestamp"`
	Strategy     string    `json:"strategy"`
	ConflictInfo string    `json:"conflict_info,omitempty"`
}

// AccountStore is a shared resource store demonstrating concurrency strategies.
type AccountStore struct {
	mu        sync.RWMutex
	resources map[string]*Resource
	logs      []OperationLog
	logMu     sync.Mutex
}

// NewAccountStore creates a new store with initial resources.
func NewAccountStore() *AccountStore {
	store := &AccountStore{
		resources: make(map[string]*Resource),
		logs:      make([]OperationLog, 0, 256),
	}
	// Initialize a default shared UPI account
	store.resources["account_001"] = &Resource{
		Name:          "UPI Account",
		Balance:       10000,
		Version:       1,
		LastUpdatedBy: "system",
		LastUpdatedAt: time.Now(),
	}
	return store
}

// NewAccountStoreWithBalance creates a store with a custom initial balance.
func NewAccountStoreWithBalance(balance int) *AccountStore {
	store := &AccountStore{
		resources: make(map[string]*Resource),
		logs:      make([]OperationLog, 0, 256),
	}
	store.resources["account_001"] = &Resource{
		Name:          "UPI Account",
		Balance:       balance,
		Version:       1,
		LastUpdatedBy: "system",
		LastUpdatedAt: time.Now(),
	}
	return store
}

// appendLog adds an operation to the audit trail (thread-safe).
func (s *AccountStore) appendLog(log OperationLog) {
	s.logMu.Lock()
	s.logs = append(s.logs, log)
	s.logMu.Unlock()
}

// GetLogs returns a copy of all operation logs.
func (s *AccountStore) GetLogs() []OperationLog {
	s.logMu.Lock()
	defer s.logMu.Unlock()
	result := make([]OperationLog, len(s.logs))
	copy(result, s.logs)
	return result
}

// Read returns the current state of a resource (thread-safe with RLock).
func (s *AccountStore) Read(resourceID, clientID string) (*Resource, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.resources[resourceID]
	if !ok {
		return nil, fmt.Errorf("resource %s not found", resourceID)
	}
	// Return a copy
	snapshot := *r
	s.appendLog(OperationLog{
		ClientID:   clientID,
		ResourceID: resourceID,
		Action:     "READ",
		OldValue:   r.Balance,
		NewValue:   r.Balance,
		Version:    r.Version,
		Success:    true,
		Timestamp:  time.Now(),
		Strategy:   "read",
	})
	return &snapshot, nil
}

// ──────────────────────────────────────────────────────────────
//  UNSAFE UPDATE — demonstrates race condition (NO LOCKING)
// ──────────────────────────────────────────────────────────────

// UnsafeUpdate modifies balance without any synchronization.
// This deliberately causes race conditions when called concurrently.
func (s *AccountStore) UnsafeUpdate(resourceID, clientID string, delta int) error {
	r, ok := s.resources[resourceID]
	if !ok {
		return fmt.Errorf("resource %s not found", resourceID)
	}

	// Deliberate race: read → pause → write with no lock
	oldBal := r.Balance
	// Simulate processing delay to increase race window
	time.Sleep(time.Microsecond * 10)
	newBal := oldBal + delta
	r.Balance = newBal
	r.LastUpdatedBy = clientID
	r.LastUpdatedAt = time.Now()

	s.appendLog(OperationLog{
		ClientID:     clientID,
		ResourceID:   resourceID,
		Action:       "UPDATE",
		Amount:       delta,
		OldValue:     oldBal,
		NewValue:     newBal,
		Version:      r.Version,
		Success:      true,
		Timestamp:    time.Now(),
		Strategy:     "unsafe",
		ConflictInfo: "no synchronization — potential race condition",
	})
	return nil
}

// ──────────────────────────────────────────────────────────────
//  LAST-WRITE-WINS (LWW)
// ──────────────────────────────────────────────────────────────

// LWWUpdate applies the update using Last-Write-Wins: the latest
// timestamp always overwrites. Uses a mutex for safe map access
// but the resolution strategy is purely timestamp-based.
func (s *AccountStore) LWWUpdate(resourceID, clientID string, delta int, ts time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.resources[resourceID]
	if !ok {
		return fmt.Errorf("resource %s not found", resourceID)
	}

	oldBal := r.Balance

	// LWW: only apply if this timestamp is newer
	if ts.Before(r.LastUpdatedAt) {
		s.appendLog(OperationLog{
			ClientID:     clientID,
			ResourceID:   resourceID,
			Action:       "UPDATE",
			Amount:       delta,
			OldValue:     oldBal,
			NewValue:     oldBal,
			Version:      r.Version,
			Success:      false,
			Timestamp:    ts,
			Strategy:     "lww",
			ConflictInfo: fmt.Sprintf("rejected: timestamp %v is older than %v", ts.Format("15:04:05.000"), r.LastUpdatedAt.Format("15:04:05.000")),
		})
		return fmt.Errorf("LWW conflict: update timestamp older than current")
	}

	newBal := oldBal + delta
	r.Balance = newBal
	r.Version++
	r.LastUpdatedBy = clientID
	r.LastUpdatedAt = ts

	s.appendLog(OperationLog{
		ClientID:     clientID,
		ResourceID:   resourceID,
		Action:       "UPDATE",
		Amount:       delta,
		OldValue:     oldBal,
		NewValue:     newBal,
		Version:      r.Version,
		Success:      true,
		Timestamp:    ts,
		Strategy:     "lww",
		ConflictInfo: fmt.Sprintf("accepted: latest write at %v", ts.Format("15:04:05.000")),
	})
	return nil
}

// ──────────────────────────────────────────────────────────────
//  MUTEX LOCKING
// ──────────────────────────────────────────────────────────────

// LockedUpdate applies a balance change under exclusive mutex lock.
// Only one client can modify the resource at a time; others block.
func (s *AccountStore) LockedUpdate(resourceID, clientID string, delta int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.resources[resourceID]
	if !ok {
		return fmt.Errorf("resource %s not found", resourceID)
	}

	oldBal := r.Balance
	newBal := oldBal + delta
	r.Balance = newBal
	r.Version++
	r.LastUpdatedBy = clientID
	r.LastUpdatedAt = time.Now()

	s.appendLog(OperationLog{
		ClientID:     clientID,
		ResourceID:   resourceID,
		Action:       "UPDATE",
		Amount:       delta,
		OldValue:     oldBal,
		NewValue:     newBal,
		Version:      r.Version,
		Success:      true,
		Timestamp:    time.Now(),
		Strategy:     "lock",
		ConflictInfo: fmt.Sprintf("mutex acquired by %s", clientID),
	})
	return nil
}

// ──────────────────────────────────────────────────────────────
//  OPTIMISTIC VERSION CONTROL
// ──────────────────────────────────────────────────────────────

// VersionedUpdate applies an update only if the supplied version
// matches the current resource version. Stale versions are rejected.
func (s *AccountStore) VersionedUpdate(resourceID, clientID string, delta int, expectedVersion int) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.resources[resourceID]
	if !ok {
		return false, fmt.Errorf("resource %s not found", resourceID)
	}

	oldBal := r.Balance

	if r.Version != expectedVersion {
		s.appendLog(OperationLog{
			ClientID:     clientID,
			ResourceID:   resourceID,
			Action:       "UPDATE",
			Amount:       delta,
			OldValue:     oldBal,
			NewValue:     oldBal,
			Version:      r.Version,
			Success:      false,
			Timestamp:    time.Now(),
			Strategy:     "version",
			ConflictInfo: fmt.Sprintf("REJECTED: expected version %d but current is %d", expectedVersion, r.Version),
		})
		return false, nil
	}

	newBal := oldBal + delta
	r.Balance = newBal
	r.Version++
	r.LastUpdatedBy = clientID
	r.LastUpdatedAt = time.Now()

	s.appendLog(OperationLog{
		ClientID:     clientID,
		ResourceID:   resourceID,
		Action:       "UPDATE",
		Amount:       delta,
		OldValue:     oldBal,
		NewValue:     newBal,
		Version:      r.Version,
		Success:      true,
		Timestamp:    time.Now(),
		Strategy:     "version",
		ConflictInfo: fmt.Sprintf("accepted: version %d → %d", expectedVersion, r.Version),
	})
	return true, nil
}

// ──────────────────────────────────────────────────────────────
//  READ HELPERS
// ──────────────────────────────────────────────────────────────

// GetResource returns a snapshot of a resource (thread-safe).
func (s *AccountStore) GetResource(resourceID string) (*Resource, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.resources[resourceID]
	if !ok {
		return nil, fmt.Errorf("resource %s not found", resourceID)
	}
	snapshot := *r
	return &snapshot, nil
}

// GetResourceUnsafe returns a resource snapshot without locking (for race demos).
func (s *AccountStore) GetResourceUnsafe(resourceID string) (*Resource, error) {
	r, ok := s.resources[resourceID]
	if !ok {
		return nil, fmt.Errorf("resource %s not found", resourceID)
	}
	snapshot := *r
	return &snapshot, nil
}

// Reset resets the store to initial state.
func (s *AccountStore) Reset(balance int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resources["account_001"] = &Resource{
		Name:          "UPI Account",
		Balance:       balance,
		Version:       1,
		LastUpdatedBy: "system",
		LastUpdatedAt: time.Now(),
	}
	s.logMu.Lock()
	s.logs = s.logs[:0]
	s.logMu.Unlock()
}
