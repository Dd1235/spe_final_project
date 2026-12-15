// Package events defines the payment events published to Kafka and a small producer.
package events

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	TypeSucceeded = "payment.succeeded"
	TypeDeclined  = "payment.declined"
	// TypeCorrected carries a compensating entry; MerchantAmountMinor is the change to the balance.
	TypeCorrected = "payment.corrected"

	// Two-step payments. Only a capture moves money to the merchant.
	TypeAuthorized = "payment.authorized"
	TypeCaptured   = "payment.captured"
	TypeVoided     = "payment.voided"  // released by the merchant
	TypeExpired    = "payment.expired" // released because the hold timed out
)

// PaymentEvent is the payload stored in the outbox and published to payments.events.
type PaymentEvent struct {
	EventID             uuid.UUID `json:"event_id"`
	Type                string    `json:"type"`
	PaymentID           uuid.UUID `json:"payment_id"`
	CustomerID          string    `json:"customer_id"`
	MerchantID          string    `json:"merchant_id"`
	Currency            string    `json:"currency"`
	AmountMinor         int64     `json:"amount_minor"`
	FeeMinor            int64     `json:"fee_minor"`
	MerchantAmountMinor int64     `json:"merchant_amount_minor"`
	AppVersion          string    `json:"app_version"`
	CreatedAt           time.Time `json:"created_at"`
}

// Record turns an event into a Kafka record keyed by merchant, so one merchant's events stay
// in order on one partition.
func Record(topic string, e PaymentEvent) (*kgo.Record, error) {
	b, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	return RawRecord(topic, e.EventID.String(), e.MerchantID, e.AppVersion, b), nil
}

// RawRecord builds a record from an already-encoded payload (the outbox stores JSON).
func RawRecord(topic, eventID, merchantID, version string, payload []byte) *kgo.Record {
	return &kgo.Record{
		Topic: topic,
		Key:   []byte(merchantID),
		Value: payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_id", Value: []byte(eventID)},
			{Key: "app_version", Value: []byte(version)},
		},
	}
}

// NewClient returns a franz-go client with idempotent, acks=all production.
func NewClient(brokers []string, opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.RecordRetries(10),
	}
	return kgo.NewClient(append(base, opts...)...)
}

// Producer publishes single events synchronously. It is used only by the outbox ablation
// (ABLATE_OUTBOX), which publishes after the database commit instead of through the outbox.
type Producer struct {
	Client *kgo.Client
	Topic  string
}

// Publish sends e and waits for the broker's acknowledgement.
func (p *Producer) Publish(ctx context.Context, e PaymentEvent) error {
	r, err := Record(p.Topic, e)
	if err != nil {
		return err
	}
	return p.Client.ProduceSync(ctx, r).FirstErr()
}
