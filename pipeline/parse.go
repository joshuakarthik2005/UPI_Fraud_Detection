package pipeline

import (
	"encoding/json"
	"fmt"
	"gobeam/models"
)

// ParseTransaction converts raw Kafka message bytes into a Transaction struct.
func ParseTransaction(data []byte) (*models.Transaction, error) {
	var txn models.Transaction
	if err := json.Unmarshal(data, &txn); err != nil {
		return nil, fmt.Errorf("parse transaction: %w", err)
	}
	if txn.TxnID == "" || txn.SenderID == "" {
		return nil, fmt.Errorf("parse transaction: missing required fields")
	}
	return &txn, nil
}
