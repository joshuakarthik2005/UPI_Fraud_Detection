package producer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"gobeam/config"
	"gobeam/models"

	"github.com/segmentio/kafka-go"
)

// TransactionGenerator produces synthetic UPI transactions to Kafka.
type TransactionGenerator struct {
	writer *kafka.Writer
	cfg    *config.Config
	senders   []string
	receivers []string
}

// NewTransactionGenerator creates a new producer.
func NewTransactionGenerator(cfg *config.Config) *TransactionGenerator {
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.KafkaBroker),
		Topic:                  cfg.KafkaTopic,
		Balancer:               &kafka.LeastBytes{},
		BatchTimeout:           10 * time.Millisecond,
		AllowAutoTopicCreation: true,
	}

	senders := make([]string, 50)
	for i := range senders {
		senders[i] = fmt.Sprintf("user_%03d", i+1)
	}
	receivers := make([]string, 100)
	for i := range receivers {
		receivers[i] = fmt.Sprintf("merchant_%03d", i+1)
	}

	return &TransactionGenerator{
		writer:    writer,
		cfg:       cfg,
		senders:   senders,
		receivers: receivers,
	}
}

// generateTransaction creates a single random transaction.
func (g *TransactionGenerator) generateTransaction() models.Transaction {
	sender := g.senders[rand.Intn(len(g.senders))]
	receiver := g.receivers[rand.Intn(len(g.receivers))]

	var amount float64
	if rand.Float64() < g.cfg.FraudProbability {
		// Fraudulent transaction — large amount
		amount = g.cfg.FraudAmountMin + rand.Float64()*(g.cfg.FraudAmountMax-g.cfg.FraudAmountMin)
	} else {
		// Normal transaction
		amount = g.cfg.NormalAmountMin + rand.Float64()*(g.cfg.NormalAmountMax-g.cfg.NormalAmountMin)
	}

	return models.Transaction{
		TxnID:      fmt.Sprintf("txn_%d_%d", time.Now().UnixNano(), rand.Intn(10000)),
		SenderID:   sender,
		ReceiverID: receiver,
		Amount:     float64(int(amount*100)) / 100, // round to 2 decimals
		Timestamp:  time.Now().UTC(),
	}
}

// Start begins generating and sending transactions continuously.
func (g *TransactionGenerator) Start(ctx context.Context) error {
	log.Printf("[Producer] Starting transaction generator → Kafka topic: %s", g.cfg.KafkaTopic)
	log.Printf("[Producer] Interval: %v | Fraud probability: %.1f%%", g.cfg.GeneratorInterval, g.cfg.FraudProbability*100)

	ticker := time.NewTicker(g.cfg.GeneratorInterval)
	defer ticker.Stop()

	count := 0
	for {
		select {
		case <-ctx.Done():
			log.Printf("[Producer] Stopped. Total transactions sent: %d", count)
			return g.writer.Close()
		case <-ticker.C:
			txn := g.generateTransaction()
			data, err := json.Marshal(txn)
			if err != nil {
				log.Printf("[Producer] JSON marshal error: %v", err)
				continue
			}

			err = g.writer.WriteMessages(ctx, kafka.Message{
				Key:   []byte(txn.SenderID),
				Value: data,
			})
			if err != nil {
				log.Printf("[Producer] Kafka write error: %v", err)
				continue
			}

			count++
			if count%100 == 0 {
				log.Printf("[Producer] Sent %d transactions (latest: %s → %s ₹%.2f)",
					count, txn.SenderID, txn.ReceiverID, txn.Amount)
			}
		}
	}
}
