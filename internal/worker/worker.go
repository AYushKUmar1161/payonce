// Package worker is the process that turns queued events into ledger postings
// and carries payouts to the bank. It is built to be killed at any instant.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ayushkumar1161/payonce/internal/ledger"
	"github.com/ayushkumar1161/payonce/internal/store"
)

// CrashPoints are the places chaos mode can end the process. The exit code is
// 101 plus the index, which is how the supervisor knows where a worker died.
var CrashPoints = []struct{ Name, Meaning string }{
	{"after_claim", "after claiming an event, before posting"},
	{"half_posted", "with one side of a double entry written"},
	{"before_commit", "after posting, just before commit"},
	{"after_commit", "just after commit"},
	{"before_bank", "before calling the bank"},
	{"after_bank", "after the bank paid, before recording it"},
}

var (
	eventPoints  = []string{"after_claim", "half_posted", "before_commit", "after_commit"}
	payoutPoints = []string{"before_bank", "after_bank", "half_posted", "before_commit", "after_commit"}
)

const (
	concurrency = 4
	maxAttempts = 12
	bankTimeout = 3 * time.Second
	// The lease must outlive a bank call, or two workers would routinely call
	// the bank for the same payout. That would be safe, only wasteful.
	payoutLease = 5 * time.Second
)

type chaos struct {
	rate float64
	only string
}

type worker struct {
	db      *pgxpool.Pool
	bankURL string
	client  *http.Client
	chaos   atomic.Pointer[chaos]
}

// Run works until ctx ends. Configuration comes from the environment because
// the supervisor starts workers as separate processes.
func Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The supervisor holds our stdin open. If it dies the pipe closes, and we
	// must not live on as an orphan.
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		cancel()
	}()

	db, err := store.Open(ctx, os.Getenv("DATABASE_URL"), concurrency+3)
	if err != nil {
		if ctx.Err() != nil {
			return nil // told to stop while still starting up
		}
		return err
	}
	defer db.Close()
	w := &worker{db: db, bankURL: os.Getenv("PAYONCE_BANK_URL"), client: &http.Client{Timeout: bankTimeout}}
	w.chaos.Store(&chaos{})
	w.readChaos(ctx)

	var wg sync.WaitGroup
	loop := func(step func(context.Context) (bool, error)) {
		defer wg.Done()
		for ctx.Err() == nil {
			worked, err := step(ctx)
			if err != nil && ctx.Err() == nil {
				log.Printf("worker %d: %v", os.Getpid(), err)
				sleep(ctx, 200*time.Millisecond)
			} else if !worked {
				sleep(ctx, time.Duration(20+rand.IntN(30))*time.Millisecond)
			}
		}
	}
	wg.Add(concurrency + 1)
	for range concurrency {
		go loop(w.processEvent)
	}
	go loop(w.processPayout)

	for ctx.Err() == nil {
		sleep(ctx, 250*time.Millisecond)
		w.readChaos(ctx)
	}
	wg.Wait()
	return nil
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func (w *worker) readChaos(ctx context.Context) {
	var c chaos
	if err := w.db.QueryRow(ctx, "SELECT crash_rate, coalesce(only_point, '') FROM chaos").Scan(&c.rate, &c.only); err == nil {
		w.chaos.Store(&c)
	} else if ctx.Err() == nil {
		log.Printf("worker %d: reading chaos settings: %v", os.Getpid(), err)
	}
}

// plan decides up front whether this job will kill the process, and where.
func (w *worker) plan(points []string) ledger.Hook {
	c := w.chaos.Load()
	if rand.Float64() >= c.rate {
		return func(string) {}
	}
	target := points[rand.IntN(len(points))]
	if c.only != "" {
		target = c.only
	}
	return func(point string) {
		if point == target {
			Crash(point)
		}
	}
}

// Crash ends the process on the spot: no deferred calls, no rollback, no
// goodbye to the database. Everything the other goroutines were doing dies too.
func Crash(point string) {
	for i, p := range CrashPoints {
		if p.Name == point {
			os.Exit(101 + i)
		}
	}
	panic("unknown crash point " + point)
}

// processEvent claims one event, posts it and marks it done in a single
// transaction. If the process dies anywhere in here, Postgres rolls the whole
// thing back, releases the claim, and another worker picks the event up.
func (w *worker) processEvent(ctx context.Context) (bool, error) {
	crash := w.plan(eventPoints)
	tx, err := w.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	var e ledger.Event
	var key string
	err = tx.QueryRow(ctx, `
		SELECT event_id, kind, payment_id, merchant_id, amount, business_key FROM inbox
		WHERE status = 'pending' AND next_attempt_at <= now()
		ORDER BY next_attempt_at, seq LIMIT 1 FOR UPDATE SKIP LOCKED`).
		Scan(&e.ID, &e.Kind, &e.PaymentID, &e.MerchantID, &e.Amount, &key)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if e.Kind == ledger.Refunded {
		e.RefundID = strings.TrimPrefix(key, "refund:")
	}
	crash("after_claim")

	outcome, note, err := ledger.Apply(ctx, tx, e, crash)
	if err == nil {
		status := map[ledger.Outcome]string{
			ledger.Posted: "done", ledger.Duplicate: "done", ledger.Parked: "parked", ledger.Rejected: "rejected",
		}[outcome]
		_, err = tx.Exec(ctx, `
			UPDATE inbox SET status = $2, note = nullif($3, ''), was_parked = was_parked OR $2 = 'parked',
				processed_at = CASE WHEN $2 = 'parked' THEN NULL ELSE clock_timestamp() END
			WHERE event_id = $1`, e.ID, status, note)
	}
	if err == nil {
		crash("before_commit")
		err = tx.Commit(ctx)
	}
	if err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return true, errors.Join(fmt.Errorf("event %s: %w", e.ID, err), w.backOff(ctx, e.ID, err))
	}
	crash("after_commit")
	return true, nil
}

// backOff schedules a retry after an error that was not a crash. An event that
// keeps failing is set aside as rejected so it cannot block the queue.
func (w *worker) backOff(ctx context.Context, eventID string, cause error) error {
	_, err := w.db.Exec(ctx, `
		UPDATE inbox SET attempts = attempts + 1, note = $2,
			status = CASE WHEN attempts + 1 >= $3 THEN 'rejected' ELSE status END,
			next_attempt_at = now() + least(power(2, attempts) * interval '100 milliseconds', interval '1 minute')
		WHERE event_id = $1 AND status = 'pending'`, eventID, cause.Error(), maxAttempts)
	return err
}

// processPayout cannot be one transaction, because the bank is not in our
// database. Instead it takes a lease, calls the bank with the payout id as the
// idempotency key, and records the answer. Dying after the bank has paid is the
// dangerous case: the lease runs out, the call is repeated with the same key,
// and the bank answers with the original transfer instead of paying again.
func (w *worker) processPayout(ctx context.Context) (bool, error) {
	crash := w.plan(payoutPoints)
	var id string
	var amount int64
	err := w.db.QueryRow(ctx, `
		UPDATE payouts SET attempts = attempts + 1, next_attempt_at = now() + $1
		WHERE id = (SELECT id FROM payouts WHERE status = 'requested' AND next_attempt_at <= now()
			ORDER BY next_attempt_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id, amount`, payoutLease).Scan(&id, &amount)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	crash("before_bank")
	paid, err := w.callBank(ctx, id, amount)
	if err != nil {
		// Unknown outcome: the bank may or may not have paid. Never guess,
		// ask again with the same key once the lease runs out.
		return true, nil
	}
	crash("after_bank")

	tx, err := w.db.Begin(ctx)
	if err != nil {
		return true, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if err := ledger.FinishPayout(ctx, tx, id, paid, crash); err != nil {
		return true, fmt.Errorf("payout %s: %w", id, err)
	}
	crash("before_commit")
	if err := tx.Commit(ctx); err != nil {
		return true, err
	}
	crash("after_commit")
	return true, nil
}

func (w *worker) callBank(ctx context.Context, key string, amount int64) (bool, error) {
	body := fmt.Sprintf(`{"amount":%d}`, amount)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.bankURL+"/transfers", strings.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	res, err := w.client.Do(req)
	if err != nil {
		return false, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return false, fmt.Errorf("bank answered %s", res.Status)
	}
	var out struct {
		Outcome string `json:"outcome"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<16)).Decode(&out); err != nil {
		return false, err
	}
	switch out.Outcome {
	case "paid":
		return true, nil
	case "declined":
		return false, nil
	}
	return false, fmt.Errorf("bank answered with unknown outcome %q", out.Outcome)
}
