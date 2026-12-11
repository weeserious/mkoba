// Package events defines what goes over Kafka.
package events

import (
	"time"

	"github.com/google/uuid"
)

const TopicTransfers = "wallet.transfers.v1"

// TransferCompleted is published once per committed transfer. It carries
// both balances as they were right after the transfer, so a consumer never
// has to ask the ledger and doesn't care about delivery order.
type TransferCompleted struct {
	EventID     uuid.UUID `json:"event_id"`
	TransferID  uuid.UUID `json:"transfer_id"`
	Kind        string    `json:"kind"` // transfer | deposit
	From        uuid.UUID `json:"from_account"`
	To          uuid.UUID `json:"to_account"`
	Amount      int64     `json:"amount"`
	Currency    string    `json:"currency"`
	FromBalance int64     `json:"from_balance_after"`
	ToBalance   int64     `json:"to_balance_after"`
	At          time.Time `json:"at"`
}
