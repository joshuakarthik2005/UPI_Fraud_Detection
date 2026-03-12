package config

import (
	"os"
	"time"
)

// Config holds all system configuration parameters.
type Config struct {
	// Kafka settings
	KafkaBroker string
	KafkaTopic  string

	// Elasticsearch settings
	ElasticURL   string
	ElasticIndex string

	// EWMA parameters
	EWMAAlpha float64

	// Fraud detection
	FraudThresholdMultiplier float64

	// Windowing
	WindowSize time.Duration
	WindowSlide time.Duration

	// Transaction generator
	GeneratorInterval time.Duration
	FraudProbability  float64
	NormalAmountMin   float64
	NormalAmountMax   float64
	FraudAmountMin    float64
	FraudAmountMax    float64
}

// DefaultConfig returns the recommended configuration.
func DefaultConfig() *Config {
	kafkaBroker := os.Getenv("KAFKA_BROKER")
	if kafkaBroker == "" {
		kafkaBroker = "localhost:9092"
	}

	return &Config{
		KafkaBroker: kafkaBroker,
		KafkaTopic:  "upi-transactions",

		ElasticURL:   "http://localhost:9200",
		ElasticIndex: "fraud-transactions",

		EWMAAlpha: 0.3,

		FraudThresholdMultiplier: 3.0,

		WindowSize:  5 * time.Minute,
		WindowSlide: 1 * time.Minute,

		GeneratorInterval: 100 * time.Millisecond,
		FraudProbability:  0.05,
		NormalAmountMin:   200,
		NormalAmountMax:   500,
		FraudAmountMin:    5000,
		FraudAmountMax:    20000,
	}
}
