// Package ledger holds the accounting rules: which entries each business fact
// produces, and the guarantee that each fact is posted exactly once.
//
// Every function takes an open transaction and never commits it. The caller
// commits the postings together with its own queue update, and that shared
// commit is what makes processing exactly-once.
package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const (
	Captured = "payment.captured"
	Settled  = "payment.settled"
	Refunded = "payment.refunded"

	// MaxAmount keeps sums far away from overflowing a bigint.
	MaxAmount = 100_000_000_000 // 1 billion rupees, in paise
)

// Event is one fact reported by the payment provider.
type Event struct {
	ID         string `json:"id"`
	Kind       string `json:"type"`
	PaymentID  string `json:"payment_id"`
	RefundID   string `json:"refund_id,omitempty"`
	MerchantID string `json:"merchant_id"`
	Amount     int64  `json:"amount"`
	Currency   string `json:"currency"`
}

func (e Event) Validate() error {
	for name, v := range map[string]string{"id": e.ID, "payment_id": e.PaymentID, "merchant_id": e.MerchantID} {
		if v == "" || len(v) > 100 {
			return fmt.Errorf("%s must be 1 to 100 characters", name)
		}
	}
	switch e.Kind {
	case Captured, Settled:
	case Refunded:
		if e.RefundID == "" || len(e.RefundID) > 100 {
			return errors.New("refund_id must be 1 to 100 characters")
		}
	default:
		return fmt.Errorf("unknown event type %q", e.Kind)
	}
	if e.Currency != "INR" {
		return errors.New("only INR is supported")
	}
	if e.Amount <= 0 || e.Amount > MaxAmount {
		return errors.New("amount is out of range")
	}
	return nil
}

// BusinessKey identifies the fact itself, so a provider that re-sends it under
// a brand new event id still cannot get it posted twice.
func (e Event) BusinessKey() string {
	switch e.Kind {
	case Captured:
		return "capture:" + e.PaymentID
	case Settled:
		return "settle:" + e.PaymentID
	default:
		return "refund:" + e.RefundID
	}
}

// Fee is 2%, rounded half up to a whole paisa.
func Fee(amount int64) int64 { return (amount*200 + 5000) / 10000 }

type Outcome int

const (
	Posted    Outcome = iota
	Duplicate         // this fact is already in the ledger
	Parked            // depends on a capture that has not arrived yet
	Rejected          // contradicts what the ledger already knows
)

// Hook is called at named points so tests and the chaos mode can crash there.
type Hook func(point string)

type entry struct {
	account string
	amount  int64 // positive = debit, negative = credit
}

func MerchantAccount(id string) string { return "merchant:" + id }

// Apply posts one provider event inside tx.
func Apply(ctx context.Context, tx pgx.Tx, e Event, hook Hook) (Outcome, string, error) {
	// Serialise work on one payment. Without this a refund could look for its
	// capture, miss it, and park itself just after the capture had finished
	// waking parked events, and then wait for ever.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", e.PaymentID); err != nil {
		return 0, "", err
	}

	var merchant string
	var captured, refunded int64
	err := tx.QueryRow(ctx, "SELECT merchant_id, captured, refunded FROM payments WHERE id = $1", e.PaymentID).
		Scan(&merchant, &captured, &refunded)
	known := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return 0, "", err
	}
	if known && merchant != e.MerchantID {
		return Rejected, "payment belongs to another merchant", nil
	}

	var prior int64
	err = tx.QueryRow(ctx, "SELECT amount FROM ledger_tx WHERE business_key = $1", e.BusinessKey()).Scan(&prior)
	if err == nil {
		if prior != e.Amount {
			return Rejected, fmt.Sprintf("already posted with a different amount (%d)", prior), nil
		}
		return Duplicate, "already posted under another event id", nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, "", err
	}

	if e.Kind != Captured && !known {
		return Parked, "waiting for the capture of " + e.PaymentID, nil
	}

	m := MerchantAccount(e.MerchantID)
	switch e.Kind {
	case Captured:
		if _, err := tx.Exec(ctx, "INSERT INTO accounts (id, kind, balance) VALUES ($1, 'liability', 0) ON CONFLICT DO NOTHING", m); err != nil {
			return 0, "", err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO payments (id, merchant_id, captured) VALUES ($1, $2, $3)", e.PaymentID, e.MerchantID, e.Amount); err != nil {
			return 0, "", err
		}
		fee := Fee(e.Amount)
		err = post(ctx, tx, e.BusinessKey(), "capture", e.PaymentID, e.Amount, hook,
			entry{"gateway_clearing", e.Amount}, entry{m, -(e.Amount - fee)}, entry{"fee_revenue", -fee})
		if err != nil {
			return 0, "", err
		}
		_, err = tx.Exec(ctx, "UPDATE inbox SET status = 'pending', next_attempt_at = now() WHERE payment_id = $1 AND status = 'parked'", e.PaymentID)
		return Posted, "", err

	case Settled:
		if e.Amount != captured {
			return Rejected, "settled amount differs from the captured amount", nil
		}
		return Posted, "", post(ctx, tx, e.BusinessKey(), "settle", e.PaymentID, e.Amount, hook,
			entry{"bank", e.Amount}, entry{"gateway_clearing", -e.Amount})

	default: // Refunded
		if refunded+e.Amount > captured {
			return Rejected, "refunds would exceed the captured amount", nil
		}
		if _, err := tx.Exec(ctx, "UPDATE payments SET refunded = refunded + $2 WHERE id = $1", e.PaymentID, e.Amount); err != nil {
			return 0, "", err
		}
		return Posted, "", post(ctx, tx, e.BusinessKey(), "refund", e.PaymentID, e.Amount, hook,
			entry{m, e.Amount}, entry{"gateway_clearing", -e.Amount})
	}
}

// post writes one ledger transaction. Zero-value entries are dropped (the fee
// on a tiny payment). The database checks at commit that the rest sum to zero.
func post(ctx context.Context, tx pgx.Tx, key, kind, reference string, amount int64, hook Hook, entries ...entry) error {
	var id int64
	err := tx.QueryRow(ctx, "INSERT INTO ledger_tx (business_key, kind, reference, amount) VALUES ($1, $2, $3, $4) RETURNING id",
		key, kind, reference, amount).Scan(&id)
	if err != nil {
		return err
	}
	for i, e := range entries {
		if e.amount == 0 {
			continue
		}
		if _, err := tx.Exec(ctx, "INSERT INTO entries (tx_id, account_id, amount) VALUES ($1, $2, $3)", id, e.account, e.amount); err != nil {
			return err
		}
		if i == 0 && hook != nil {
			hook("half_posted") // one side of the entry written, the other not
		}
	}
	for _, e := range entries {
		if _, err := tx.Exec(ctx, "UPDATE accounts SET balance = balance - $2 WHERE id = $1 AND balance IS NOT NULL AND $2 <> 0", e.account, e.amount); err != nil {
			return err
		}
	}
	return nil
}

var (
	ErrInsufficient = errors.New("insufficient balance")
	ErrKeyReused    = errors.New("idempotency key was already used with a different amount")
)

type Payout struct {
	ID         string `json:"id"`
	MerchantID string `json:"merchant_id"`
	Amount     int64  `json:"amount"`
	Status     string `json:"status"`
}

// RequestPayout reserves the money and queues the bank transfer in one
// transaction. Repeating a key returns the original payout.
func RequestPayout(ctx context.Context, tx pgx.Tx, id, merchant, key string, amount int64) (Payout, bool, error) {
	// Locking the balance row makes concurrent payouts for a merchant queue up,
	// so two of them can never both spend the same money.
	var balance int64
	err := tx.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = $1 FOR UPDATE", MerchantAccount(merchant)).Scan(&balance)
	if errors.Is(err, pgx.ErrNoRows) {
		return Payout{}, false, ErrInsufficient
	}
	if err != nil {
		return Payout{}, false, err
	}
	p := Payout{MerchantID: merchant}
	err = tx.QueryRow(ctx, "SELECT id, amount, status FROM payouts WHERE merchant_id = $1 AND idempotency_key = $2", merchant, key).
		Scan(&p.ID, &p.Amount, &p.Status)
	if err == nil {
		if p.Amount != amount {
			return Payout{}, false, ErrKeyReused
		}
		return p, false, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Payout{}, false, err
	}
	if balance < amount {
		return Payout{}, false, ErrInsufficient
	}
	if _, err := tx.Exec(ctx, "INSERT INTO payouts (id, merchant_id, idempotency_key, amount) VALUES ($1, $2, $3, $4)", id, merchant, key, amount); err != nil {
		return Payout{}, false, err
	}
	err = post(ctx, tx, "payout:"+id, "payout", id, amount, nil,
		entry{MerchantAccount(merchant), amount}, entry{"payouts_in_transit", -amount})
	return Payout{ID: id, MerchantID: merchant, Amount: amount, Status: "requested"}, true, err
}

// FinishPayout records the bank's answer. It does nothing if another worker
// already recorded it.
func FinishPayout(ctx context.Context, tx pgx.Tx, id string, paid bool, hook Hook) error {
	var merchant, status string
	var amount int64
	err := tx.QueryRow(ctx, "SELECT merchant_id, amount, status FROM payouts WHERE id = $1 FOR UPDATE", id).Scan(&merchant, &amount, &status)
	if err != nil {
		return err
	}
	if status != "requested" {
		return nil
	}
	newStatus := "paid"
	if paid {
		err = post(ctx, tx, "payout-paid:"+id, "payout paid", id, amount, hook,
			entry{"payouts_in_transit", amount}, entry{"bank", -amount})
	} else {
		newStatus = "declined"
		err = post(ctx, tx, "payout-declined:"+id, "payout declined", id, amount, hook,
			entry{"payouts_in_transit", amount}, entry{MerchantAccount(merchant), -amount})
	}
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "UPDATE payouts SET status = $2 WHERE id = $1", id, newStatus)
	return err
}
