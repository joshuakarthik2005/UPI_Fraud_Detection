package concurrency

import (
	"fmt"
	"log"
	"sync"
	"time"
)

// ClientResult holds the operations performed by a single client.
type ClientResult struct {
	ClientID   string         `json:"client_id"`
	Operations []OperationLog `json:"operations"`
	TotalOps   int            `json:"total_ops"`
	Successes  int            `json:"successes"`
	Failures   int            `json:"failures"`
}

// SimulationResult holds the outcome of a full concurrency simulation.
type SimulationResult struct {
	Strategy       string                  `json:"strategy"`
	InitialBalance int                     `json:"initial_balance"`
	FinalBalance   int                     `json:"final_balance"`
	ExpectedBalance int                    `json:"expected_balance"`
	IsCorrect      bool                    `json:"is_correct"`
	NumClients     int                     `json:"num_clients"`
	OpsPerClient   int                     `json:"ops_per_client"`
	TotalOps       int                     `json:"total_ops"`
	TotalSuccesses int                     `json:"total_successes"`
	TotalConflicts int                     `json:"total_conflicts"`
	ClientResults  map[string]*ClientResult `json:"client_results"`
	ConsistencyCheck []ConsistencyRead     `json:"consistency_check"`
	AllConsistent  bool                    `json:"all_consistent"`
	Duration       string                  `json:"duration"`
	Logs           []OperationLog          `json:"logs"`
}

// ConsistencyRead records what each client sees after all updates finish.
type ConsistencyRead struct {
	ClientID string `json:"client_id"`
	Balance  int    `json:"balance"`
	Version  int    `json:"version"`
}

// RunSimulation executes a concurrency scenario with the given strategy.
// strategy: "unsafe", "lww", "lock", "version"
func RunSimulation(strategy string, numClients, opsPerClient int) *SimulationResult {
	initialBalance := 10000
	store := NewAccountStoreWithBalance(initialBalance)
	resourceID := "account_001"
	debitAmount := -1000

	start := time.Now()
	var wg sync.WaitGroup

	clientResults := make(map[string]*ClientResult)
	var crMu sync.Mutex

	for i := 1; i <= numClients; i++ {
		wg.Add(1)
		clientID := fmt.Sprintf("Client_%d", i)

		crMu.Lock()
		clientResults[clientID] = &ClientResult{ClientID: clientID}
		crMu.Unlock()

		go func(cID string, clientNum int) {
			defer wg.Done()

			for op := 0; op < opsPerClient; op++ {
				var success bool

				switch strategy {
				case "unsafe":
					err := store.UnsafeUpdate(resourceID, cID, debitAmount)
					success = err == nil

				case "lww":
					// Each operation gets a unique timestamp; later ops have later timestamps
					ts := start.Add(time.Duration(clientNum*1000+op) * time.Millisecond)
					err := store.LWWUpdate(resourceID, cID, debitAmount, ts)
					success = err == nil

				case "lock":
					err := store.LockedUpdate(resourceID, cID, debitAmount)
					success = err == nil

				case "version":
					// Optimistic: read version, attempt update
					res, _ := store.GetResource(resourceID)
					ok, _ := store.VersionedUpdate(resourceID, cID, debitAmount, res.Version)
					success = ok
				}

				crMu.Lock()
				cr := clientResults[cID]
				cr.TotalOps++
				if success {
					cr.Successes++
				} else {
					cr.Failures++
				}
				crMu.Unlock()
			}
		}(clientID, i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	// Get final state
	finalRes, _ := store.GetResource(resourceID)

	// Calculate expected balance
	totalSuccesses := 0
	for _, cr := range clientResults {
		totalSuccesses += cr.Successes
	}
	expectedBalance := initialBalance + (totalSuccesses * debitAmount)

	// Consistency check: all clients read the resource after all writes
	consistencyChecks := make([]ConsistencyRead, 0, numClients)
	for i := 1; i <= numClients; i++ {
		cID := fmt.Sprintf("Client_%d", i)
		res, _ := store.Read(resourceID, cID)
		consistencyChecks = append(consistencyChecks, ConsistencyRead{
			ClientID: cID,
			Balance:  res.Balance,
			Version:  res.Version,
		})
	}

	// Check if all reads are consistent
	allConsistent := true
	if len(consistencyChecks) > 1 {
		first := consistencyChecks[0].Balance
		for _, cc := range consistencyChecks[1:] {
			if cc.Balance != first {
				allConsistent = false
				break
			}
		}
	}

	// Collect all logs
	allLogs := store.GetLogs()
	totalConflicts := 0
	for _, l := range allLogs {
		if !l.Success && l.Action == "UPDATE" {
			totalConflicts++
		}
	}

	// Populate per-client logs
	for _, l := range allLogs {
		if cr, ok := clientResults[l.ClientID]; ok {
			cr.Operations = append(cr.Operations, l)
		}
	}

	result := &SimulationResult{
		Strategy:         strategy,
		InitialBalance:   initialBalance,
		FinalBalance:     finalRes.Balance,
		ExpectedBalance:  expectedBalance,
		IsCorrect:        finalRes.Balance == expectedBalance,
		NumClients:       numClients,
		OpsPerClient:     opsPerClient,
		TotalOps:         numClients * opsPerClient,
		TotalSuccesses:   totalSuccesses,
		TotalConflicts:   totalConflicts,
		ClientResults:    clientResults,
		ConsistencyCheck: consistencyChecks,
		AllConsistent:    allConsistent,
		Duration:         elapsed.String(),
		Logs:             allLogs,
	}

	logSimulationSummary(result)
	return result
}

// RunAllStrategies executes all 4 strategies and returns a comparison.
func RunAllStrategies() map[string]*SimulationResult {
	numClients := 4
	opsPerClient := 5

	strategies := []string{"unsafe", "lww", "lock", "version"}
	results := make(map[string]*SimulationResult)

	for _, s := range strategies {
		log.Printf("[Concurrency] ─── Running strategy: %s ───", s)
		results[s] = RunSimulation(s, numClients, opsPerClient)
	}

	return results
}

func logSimulationSummary(r *SimulationResult) {
	status := "✓ CORRECT"
	if !status_correct(r) {
		status = "✗ INCORRECT (race condition!)"
	}

	log.Printf("[Concurrency] Strategy: %-8s | Initial: ₹%d | Final: ₹%d | Expected: ₹%d | %s | Conflicts: %d | Duration: %s",
		r.Strategy, r.InitialBalance, r.FinalBalance, r.ExpectedBalance, status, r.TotalConflicts, r.Duration)
}

func status_correct(r *SimulationResult) bool {
	if r.Strategy == "unsafe" {
		// Unsafe mode may or may not produce correct results
		return r.FinalBalance == r.ExpectedBalance
	}
	return r.IsCorrect
}
