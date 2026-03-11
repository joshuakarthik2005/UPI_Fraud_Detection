package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	_ "github.com/apache/beam/sdks/v2/go/pkg/beam/runners/direct"

	"gobeam/concurrency"
	"gobeam/config"
	"gobeam/mockupi"
	"gobeam/pipeline"
	"gobeam/producer"
)

func main() {
	// Initialise Apache Beam (registers DoFns, parses runner flags)
	beam.Init()

	cfg := config.DefaultConfig()
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	mode := "all"
	args := flag.Args()
	if len(args) > 0 {
		mode = args[0]
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle OS signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Printf("Received signal: %v. Shutting down...", sig)
		cancel()
	}()

	switch mode {
	case "producer":
		log.Println("=== Starting Transaction Generator ===")
		gen := producer.NewTransactionGenerator(cfg)
		if err := gen.Start(ctx); err != nil {
			log.Fatalf("Producer error: %v", err)
		}

	case "pipeline":
		log.Println("=== Starting Fraud Detection Pipeline ===")
		p := pipeline.NewPipeline(cfg)
		startDashboardAPI(p)
		if err := p.Start(ctx); err != nil {
			log.Fatalf("Pipeline error: %v", err)
		}

	case "concurrency":
		log.Println("╔══════════════════════════════════════════════════╗")
		log.Println("║   Concurrency & Conflict Resolution Demo        ║")
		log.Println("║   Race Conditions • Locking • Version Control   ║")
		log.Println("╚══════════════════════════════════════════════════╝")
		log.Println()
		results := concurrency.RunAllStrategies()
		log.Println()
		log.Println("═══ COMPARISON SUMMARY ═══")
		for _, s := range []string{"unsafe", "lww", "lock", "version"} {
			r := results[s]
			status := "✓ CORRECT"
			if !r.IsCorrect {
				status = "✗ RACE CONDITION"
			}
			consistency := "CONSISTENT"
			if !r.AllConsistent {
				consistency = "INCONSISTENT"
			}
			log.Printf("  %-8s │ Balance: ₹%d→₹%d (expected ₹%d) │ %s │ Conflicts: %d │ %s",
				s, r.InitialBalance, r.FinalBalance, r.ExpectedBalance, status, r.TotalConflicts, consistency)
		}

	case "all":
		log.Println("╔══════════════════════════════════════════════════╗")
		log.Println("║   Real-Time UPI Fraud Detection System          ║")
		log.Println("║   Apache Beam Architecture • Go Implementation  ║")
		log.Println("╚══════════════════════════════════════════════════╝")
		log.Println()

		p := pipeline.NewPipeline(cfg)

		// Start dashboard API server
		startDashboardAPI(p)

		// Start transaction generator in background
		gen := producer.NewTransactionGenerator(cfg)
		go func() {
			if err := gen.Start(ctx); err != nil && ctx.Err() == nil {
				log.Printf("Producer error: %v", err)
			}
		}()

		// Run pipeline (blocking)
		if err := p.Start(ctx); err != nil && ctx.Err() == nil {
			log.Fatalf("Pipeline error: %v", err)
		}

	default:
		log.Fatalf("Unknown mode: %s (use: producer, pipeline, concurrency, all)", mode)
	}
}

// Cached concurrency results for the dashboard
var (
	concurrencyResults     map[string]*concurrency.SimulationResult
	concurrencyResultsLock sync.RWMutex
	manualDemo             = concurrency.NewManualDemo()
	upiSystem              = mockupi.NewMockUPISystem()
)

// registerManualDemoAPI adds the interactive conflict demo endpoints to a mux.
func registerManualDemoAPI(mux *http.ServeMux) {
	// Get current state
	mux.HandleFunc("/api/manual/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		json.NewEncoder(w).Encode(manualDemo.GetState())
	})

	// Reset demo
	mux.HandleFunc("/api/manual/reset", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		json.NewEncoder(w).Encode(manualDemo.Reset())
	})

	// Client read
	mux.HandleFunc("/api/manual/read", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		clientID := r.URL.Query().Get("client")
		if clientID == "" {
			clientID = "Client_A"
		}
		event := manualDemo.ClientRead(clientID)
		json.NewEncoder(w).Encode(event)
	})

	// Client update
	mux.HandleFunc("/api/manual/update", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		clientID := r.URL.Query().Get("client")
		if clientID == "" {
			clientID = "Client_A"
		}
		amount := -10
		if a := r.URL.Query().Get("amount"); a != "" {
			if n, err := strconv.Atoi(a); err == nil {
				amount = n
			}
		}
		version := 1
		if v := r.URL.Query().Get("version"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				version = n
			}
		}
		event := manualDemo.ClientUpdate(clientID, amount, version)
		json.NewEncoder(w).Encode(event)
	})
}

func startDashboardAPI(p *pipeline.Pipeline) {
	mux := http.NewServeMux()

	// Serve dashboard static files
	mux.Handle("/", http.FileServer(http.Dir("dashboard")))

	// API: Pipeline stats
	mux.HandleFunc("/api/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		stats := p.GetStats()
		json.NewEncoder(w).Encode(stats)
	})

	// API: Recent fraud alerts
	mux.HandleFunc("/api/frauds", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		limit := 50
		if l := r.URL.Query().Get("limit"); l != "" {
			if n, err := strconv.Atoi(l); err == nil && n > 0 && n <= 500 {
				limit = n
			}
		}
		frauds := p.GetRecentFrauds(limit)
		json.NewEncoder(w).Encode(frauds)
	})

	// API: EWMA states for all senders
	mux.HandleFunc("/api/ewma", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		states := p.GetEWMAStates()
		json.NewEncoder(w).Encode(states)
	})

	// API: Run concurrency simulation
	mux.HandleFunc("/api/concurrency/run", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		results := concurrency.RunAllStrategies()
		concurrencyResultsLock.Lock()
		concurrencyResults = results
		concurrencyResultsLock.Unlock()
		json.NewEncoder(w).Encode(results)
	})

	// Register manual conflict demo API
	registerManualDemoAPI(mux)

	// Register mock UPI API
	registerMockUPIAPI(mux)

	// API: Get cached concurrency results
	mux.HandleFunc("/api/concurrency/results", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		concurrencyResultsLock.RLock()
		defer concurrencyResultsLock.RUnlock()
		if concurrencyResults == nil {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]string{"error": "No simulation run yet. Call /api/concurrency/run first."})
			return
		}
		json.NewEncoder(w).Encode(concurrencyResults)
	})

	go func() {
		addr := ":8088"
		log.Printf("[Dashboard] Web UI         → http://localhost%s", addr)
		log.Printf("[Dashboard] API            → http://localhost%s/api/stats", addr)
		log.Printf("[Dashboard] Concurrency UI → http://localhost%s/concurrency.html", addr)
		log.Printf("[Dashboard] Mock UPI Demo  → http://localhost%s/upi_demo.html", addr)
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Printf("[Dashboard] Server error: %v", err)
		}
	}()
}

// registerMockUPIAPI adds the Mock UPI endpoints.
func registerMockUPIAPI(mux *http.ServeMux) {
	// List all accounts
	mux.HandleFunc("/api/upi/accounts", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		json.NewEncoder(w).Encode(upiSystem.GetAccounts())
	})

	// Execute a transfer
	mux.HandleFunc("/api/upi/transfer", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		sender := r.URL.Query().Get("sender")
		receiver := r.URL.Query().Get("receiver")
		amountStr := r.URL.Query().Get("amount")
		amount := 0.0
		if a, err := strconv.ParseFloat(amountStr, 64); err == nil {
			amount = a
		}
		txn := upiSystem.Transfer(sender, receiver, amount)
		json.NewEncoder(w).Encode(txn)
	})

	// Get all transactions
	mux.HandleFunc("/api/upi/transactions", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		json.NewEncoder(w).Encode(upiSystem.GetTransactions())
	})

	// Get fraud alerts
	mux.HandleFunc("/api/upi/alerts", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		json.NewEncoder(w).Encode(upiSystem.GetAlerts())
	})

	// Run concurrent simulation
	mux.HandleFunc("/api/upi/simulate", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		cfg := mockupi.SimulationConfig{
			NumUsers:     5,
			TxnsPerUser:  20,
			IncludeFraud: true,
		}
		if n := r.URL.Query().Get("users"); n != "" {
			if v, err := strconv.Atoi(n); err == nil && v > 0 {
				cfg.NumUsers = v
			}
		}
		if n := r.URL.Query().Get("txns"); n != "" {
			if v, err := strconv.Atoi(n); err == nil && v > 0 {
				cfg.TxnsPerUser = v
			}
		}
		result := upiSystem.RunSimulation(cfg)
		json.NewEncoder(w).Encode(result)
	})

	// Reset the system
	mux.HandleFunc("/api/upi/reset", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		upiSystem.Reset()
		json.NewEncoder(w).Encode(map[string]string{"status": "reset complete"})
	})
}
