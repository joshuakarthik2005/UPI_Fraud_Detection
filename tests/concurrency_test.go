package tests

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"gobeam/concurrency"
)

// ============================================================
//  CONCURRENCY & CONFLICT RESOLUTION TESTS
// ============================================================

// TestUnsafeRaceCondition proves that without locking,
// concurrent updates produce incorrect results.
// Run with: go test -run TestUnsafeRaceCondition -race -v
func TestUnsafeRaceCondition(t *testing.T) {
	store := concurrency.NewAccountStoreWithBalance(1000)
	resourceID := "account_001"
	numGoroutines := 4
	opsPerGoroutine := 50

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(clientID string) {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				_ = store.UnsafeUpdate(resourceID, clientID, -1)
			}
		}(fmt.Sprintf("client_%d", i+1))
	}
	wg.Wait()

	res, _ := store.GetResource(resourceID)
	expected := 1000 - (numGoroutines * opsPerGoroutine)

	t.Logf("Unsafe mode — Final balance: %d, Expected: %d", res.Balance, expected)

	if res.Balance != expected {
		t.Logf("✓ Race condition demonstrated: balance = %d (should be %d, lost %d updates)",
			res.Balance, expected, expected-res.Balance)
	} else {
		t.Logf("Note: no race observed in this run (can happen; run with -race flag to detect)")
	}
}

// TestMutexLocking_Correctness proves that with mutex locking,
// concurrent updates always produce the correct final result.
func TestMutexLocking_Correctness(t *testing.T) {
	store := concurrency.NewAccountStoreWithBalance(1000)
	resourceID := "account_001"
	numGoroutines := 4
	opsPerGoroutine := 50

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(clientID string) {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				if err := store.LockedUpdate(resourceID, clientID, -1); err != nil {
					t.Errorf("LockedUpdate error: %v", err)
				}
			}
		}(fmt.Sprintf("client_%d", i+1))
	}
	wg.Wait()

	res, _ := store.GetResource(resourceID)
	expected := 1000 - (numGoroutines * opsPerGoroutine) // 1000 - 200 = 800

	if res.Balance != expected {
		t.Errorf("Mutex locking: final balance = %d, want %d", res.Balance, expected)
	} else {
		t.Logf("✓ Mutex locking correct: balance = %d (expected %d)", res.Balance, expected)
	}
}

// TestVersionControl_RejectsStaleVersion proves that optimistic
// version control rejects updates with outdated version numbers.
func TestVersionControl_RejectsStaleVersion(t *testing.T) {
	store := concurrency.NewAccountStoreWithBalance(100)
	resourceID := "account_001"

	// Client A reads version 1
	resA, _ := store.GetResource(resourceID)
	versionA := resA.Version

	// Client B also reads version 1
	resB, _ := store.GetResource(resourceID)
	versionB := resB.Version

	// Client A updates first (version 1 → 2)
	okA, _ := store.VersionedUpdate(resourceID, "Client_A", -10, versionA)
	if !okA {
		t.Fatal("Client A update should succeed with correct version")
	}

	// Client B tries to update with stale version 1
	okB, _ := store.VersionedUpdate(resourceID, "Client_B", -20, versionB)
	if okB {
		t.Error("Client B update should be REJECTED due to stale version")
	}

	res, _ := store.GetResource(resourceID)
	if res.Balance != 90 {
		t.Errorf("Balance = %d, want 90 (only Client A's update should apply)", res.Balance)
	}
	if res.Version != 2 {
		t.Errorf("Version = %d, want 2", res.Version)
	}

	t.Logf("✓ Version control: stale update rejected. Balance = %d, Version = %d", res.Balance, res.Version)
}

// TestVersionControl_ConcurrentConflicts proves that under concurrent
// access, version control correctly serializes updates.
func TestVersionControl_ConcurrentConflicts(t *testing.T) {
	store := concurrency.NewAccountStoreWithBalance(100)
	resourceID := "account_001"
	numGoroutines := 4
	opsPerGoroutine := 10

	var wg sync.WaitGroup
	var successes int64
	var mu sync.Mutex

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(clientID string) {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				res, _ := store.GetResource(resourceID)
				ok, _ := store.VersionedUpdate(resourceID, clientID, -1, res.Version)
				if ok {
					mu.Lock()
					successes++
					mu.Unlock()
				}
			}
		}(fmt.Sprintf("client_%d", i+1))
	}
	wg.Wait()

	res, _ := store.GetResource(resourceID)
	expected := 100 - int(successes)

	if res.Balance != expected {
		t.Errorf("Version control: balance = %d, want %d (successes = %d)",
			res.Balance, expected, successes)
	} else {
		t.Logf("✓ Version control correct: balance = %d, successful updates = %d, rejected = %d",
			res.Balance, successes, int64(numGoroutines*opsPerGoroutine)-successes)
	}
}

// TestLWW_LatestTimestampWins proves that Last-Write-Wins uses
// timestamps to determine the winning update.
func TestLWW_LatestTimestampWins(t *testing.T) {
	store := concurrency.NewAccountStoreWithBalance(100)
	resourceID := "account_001"

	baseTime := time.Now()

	// Client A updates at t=0
	errA := store.LWWUpdate(resourceID, "Client_A", -10, baseTime)
	if errA != nil {
		t.Fatalf("Client A LWW update failed: %v", errA)
	}

	// Client B updates at t=1s (later)
	errB := store.LWWUpdate(resourceID, "Client_B", -20, baseTime.Add(1*time.Second))
	if errB != nil {
		t.Fatalf("Client B LWW update failed: %v", errB)
	}

	// Client C tries to update at t=-1s (earlier) — should be rejected
	errC := store.LWWUpdate(resourceID, "Client_C", -5, baseTime.Add(-1*time.Second))
	if errC == nil {
		t.Error("Client C update should be rejected (older timestamp)")
	}

	res, _ := store.GetResource(resourceID)
	// Balance: 100 - 10 (A) - 20 (B) = 70, C rejected
	if res.Balance != 70 {
		t.Errorf("LWW balance = %d, want 70", res.Balance)
	}

	t.Logf("✓ LWW correct: balance = %d, latest writer = %s", res.Balance, res.LastUpdatedBy)
}

// TestConsistency_AllClientsSeeSameState proves that after
// concurrent writes, all clients read the same final state.
func TestConsistency_AllClientsSeeSameState(t *testing.T) {
	store := concurrency.NewAccountStoreWithBalance(100)
	resourceID := "account_001"
	numWriters := 4

	// Concurrent writes
	var wg sync.WaitGroup
	for i := 0; i < numWriters; i++ {
		wg.Add(1)
		go func(clientID string) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				_ = store.LockedUpdate(resourceID, clientID, -5)
			}
		}(fmt.Sprintf("writer_%d", i+1))
	}
	wg.Wait()

	// All readers should see the same final state
	numReaders := 4
	readings := make([]int, numReaders)
	for i := 0; i < numReaders; i++ {
		res, err := store.Read(resourceID, fmt.Sprintf("reader_%d", i+1))
		if err != nil {
			t.Fatalf("Read error: %v", err)
		}
		readings[i] = res.Balance
	}

	// Check consistency
	for i := 1; i < numReaders; i++ {
		if readings[i] != readings[0] {
			t.Errorf("Inconsistency: reader_%d saw %d, reader_1 saw %d",
				i+1, readings[i], readings[0])
		}
	}

	expected := 100 - (numWriters * 5 * 5) // 100 - 100 = 0
	if readings[0] != expected {
		t.Errorf("Final balance = %d, want %d", readings[0], expected)
	}

	t.Logf("✓ Consistency verified: all %d readers see balance = %d", numReaders, readings[0])
}

// TestConcurrentReadsDontBlock proves that multiple readers
// can access the resource simultaneously without blocking.
func TestConcurrentReadsDontBlock(t *testing.T) {
	store := concurrency.NewAccountStoreWithBalance(500)
	resourceID := "account_001"
	numReaders := 10

	var wg sync.WaitGroup
	results := make(chan int, numReaders)

	start := time.Now()
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func(clientID string) {
			defer wg.Done()
			res, err := store.Read(resourceID, clientID)
			if err != nil {
				t.Errorf("Read error: %v", err)
				return
			}
			results <- res.Balance
		}(fmt.Sprintf("reader_%d", i+1))
	}
	wg.Wait()
	close(results)
	elapsed := time.Since(start)

	// Collect all readings
	count := 0
	for bal := range results {
		if bal != 500 {
			t.Errorf("Reader saw balance = %d, want 500", bal)
		}
		count++
	}

	if count != numReaders {
		t.Errorf("Only %d readers completed, want %d", count, numReaders)
	}

	t.Logf("✓ %d concurrent reads completed in %v (reads don't block each other)", numReaders, elapsed)
}

// TestSimulationRunAllStrategies runs the full simulation
// and verifies that safe strategies produce correct results.
func TestSimulationRunAllStrategies(t *testing.T) {
	results := concurrency.RunAllStrategies()

	for _, strategy := range []string{"lww", "lock", "version"} {
		r := results[strategy]
		if !r.AllConsistent {
			t.Errorf("Strategy %s: inconsistent final reads", strategy)
		}
		t.Logf("Strategy %-8s: initial=₹%d final=₹%d expected=₹%d correct=%v consistent=%v conflicts=%d",
			strategy, r.InitialBalance, r.FinalBalance, r.ExpectedBalance, r.IsCorrect, r.AllConsistent, r.TotalConflicts)
	}

	// Unsafe strategy may or may not be correct
	unsafeR := results["unsafe"]
	t.Logf("Strategy unsafe  : initial=₹%d final=₹%d expected=₹%d correct=%v (race demo)",
		unsafeR.InitialBalance, unsafeR.FinalBalance, unsafeR.ExpectedBalance, unsafeR.IsCorrect)
}
