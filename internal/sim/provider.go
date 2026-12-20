// Package sim plays the outside world: a payment provider with an unreliable
// delivery network, merchants asking for payouts, and a bank.
package sim

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log"
	mrand "math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ayushkumar1161/payonce/internal/api"
	"github.com/ayushkumar1161/payonce/internal/ledger"
)

// Traffic is what the dashboard can adjust.
type Traffic struct {
	Running       bool    `json:"running"`
	Rate          int     `json:"rate"`           // payments per second
	DuplicateRate float64 `json:"duplicate_rate"` // chance that an event is delivered again
	Shuffle       bool    `json:"shuffle"`        // deliver in random order
}

func (t Traffic) Validate() error {
	if t.Rate < 1 || t.Rate > 200 || !(t.DuplicateRate >= 0 && t.DuplicateRate <= 0.9) {
		return fmt.Errorf("rate must be 1 to 200 and duplicate_rate 0 to 0.9")
	}
	return nil
}

var Merchants = []string{"chai_point", "kirana_king", "bookworm", "pixel_repair", "sari_studio"}

type delivery struct {
	eventID string
	body    []byte
}

type Sim struct {
	DB      *pgxpool.Pool
	BaseURL string
	Secret  string
	APIKey  string

	mu       sync.Mutex
	traffic  Traffic
	queue    chan delivery
	client   *http.Client
	inFlight atomic.Int64
	wg       sync.WaitGroup
}

const senders = 64

func (s *Sim) Start(ctx context.Context, initial Traffic) {
	s.traffic = initial
	s.queue = make(chan delivery, 1024)
	s.client = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: senders}}
	for range senders {
		s.wg.Go(func() { s.send(ctx) })
	}
	s.wg.Go(func() { s.resume(ctx) })
	s.wg.Go(func() { s.tick(ctx) })
}

func (s *Sim) Wait() { s.wg.Wait() }

func (s *Sim) Traffic() Traffic {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.traffic
}

func (s *Sim) SetTraffic(t Traffic) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.traffic = t
}

// InFlight is the number of deliveries scheduled but not yet acknowledged.
func (s *Sim) InFlight() int64 { return s.inFlight.Load() }

// tick produces steady traffic while it is switched on.
func (s *Sim) tick(ctx context.Context) {
	const step = 100 * time.Millisecond
	t := time.NewTicker(step)
	defer t.Stop()
	var owed float64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		tr := s.Traffic()
		if !tr.Running {
			owed = 0
			continue
		}
		owed += float64(tr.Rate) * step.Seconds()
		n := int(owed)
		owed -= float64(n)
		if n > 0 {
			if err := s.Payments(ctx, n, 3*time.Second); err != nil && ctx.Err() == nil {
				log.Printf("sim: %v", err)
			}
		}
		if mrand.Float64() < float64(tr.Rate)*step.Seconds()/20 {
			s.wg.Go(func() { s.RandomPayout(ctx) })
		}
	}
}

func id(prefix string) string { return prefix + strings.ToLower(rand.Text()[:16]) }

// Payments invents n payments with their settlements and refunds, writes them
// to the provider's own records, then schedules the webhook deliveries.
func (s *Sim) Payments(ctx context.Context, n int, spread time.Duration) error {
	tr := s.Traffic()
	type planned struct {
		d     delivery
		stage int
	}
	var all []planned
	var rows [][]any
	add := func(stage int, e ledger.Event) {
		e.ID, e.Currency = id("evt_"), "INR"
		body, _ := json.Marshal(e)
		all = append(all, planned{delivery{e.ID, body}, stage})
		rows = append(rows, []any{e.ID, e.BusinessKey(), e.Kind, e.Amount, body})
	}
	for range n {
		merchant := Merchants[mrand.IntN(len(Merchants))]
		amount := int64(100 + mrand.IntN(500_000)) // 1 to 5,001 rupees
		base := ledger.Event{PaymentID: id("pay_"), MerchantID: merchant, Amount: amount}
		capture := base
		capture.Kind = ledger.Captured
		add(0, capture)
		if mrand.IntN(100) < 85 {
			settle := base
			settle.Kind = ledger.Settled
			add(1, settle)
		}
		left := amount
		for refunds := 0; refunds < 2 && left > 1 && mrand.IntN(100) < 20; refunds++ {
			refund := base
			refund.Kind, refund.RefundID = ledger.Refunded, id("rf_")
			refund.Amount = 1 + mrand.Int64N(left)
			left -= refund.Amount
			add(2, refund)
		}
	}
	_, err := s.DB.CopyFrom(ctx, pgx.Identifier{"provider", "events"},
		[]string{"event_id", "business_key", "kind", "amount", "body"}, pgx.CopyFromRows(rows))
	if err != nil {
		return err
	}
	for _, p := range all {
		wait := time.Duration(p.stage) * spread / 3
		if tr.Shuffle {
			wait = mrand.N(spread)
		}
		s.schedule(ctx, p.d, wait)
		for mrand.Float64() < tr.DuplicateRate {
			wait += mrand.N(spread)
			s.schedule(ctx, p.d, wait)
		}
	}
	return nil
}

func (s *Sim) schedule(ctx context.Context, d delivery, after time.Duration) {
	s.inFlight.Add(1)
	time.AfterFunc(after, func() {
		select {
		case s.queue <- d:
		case <-ctx.Done():
		}
	})
}

// resume re-sends what a previous run never got acknowledged, as a real
// provider would.
func (s *Sim) resume(ctx context.Context) {
	rows, err := s.DB.Query(ctx, "SELECT event_id, body FROM provider.events WHERE NOT acked")
	if err != nil {
		return
	}
	var ds []delivery
	var d delivery
	if _, err := pgx.ForEachRow(rows, []any{&d.eventID, &d.body}, func() error {
		ds = append(ds, delivery{d.eventID, bytes.Clone(d.body)})
		return nil
	}); err != nil {
		log.Printf("sim: %v", err)
	}
	for _, d := range ds {
		s.schedule(ctx, d, 0)
	}
}

// send delivers until it gets a 200, backing off between tries.
func (s *Sim) send(ctx context.Context) {
	for {
		var d delivery
		select {
		case <-ctx.Done():
			return
		case d = <-s.queue:
		}
		for try := 0; ; try++ {
			status, err := s.post(ctx, "/webhooks/provider", d.body, map[string]string{
				api.SignatureHeader: api.Sign(s.Secret, time.Now(), d.body),
			})
			if err == nil && status == http.StatusOK {
				break
			}
			if ctx.Err() != nil {
				return
			}
			if try == 5 {
				log.Printf("sim: delivery of %s keeps failing: status %d, %v", d.eventID, status, err)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(min(50*time.Millisecond<<min(try, 6), 2*time.Second)):
			}
		}
		if _, err := s.DB.Exec(ctx, "UPDATE provider.events SET acked = true WHERE event_id = $1 AND NOT acked", d.eventID); err != nil && ctx.Err() == nil {
			log.Printf("sim: %v", err)
		}
		s.inFlight.Add(-1)
	}
}

func (s *Sim) post(ctx context.Context, path string, body []byte, headers map[string]string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.BaseURL+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.StatusCode, nil
}

// RandomPayout asks for part of a merchant's balance, and sends the same
// request twice at once, like an impatient client.
func (s *Sim) RandomPayout(ctx context.Context) {
	merchant := Merchants[mrand.IntN(len(Merchants))]
	var balance int64
	if err := s.DB.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = $1", ledger.MerchantAccount(merchant)).Scan(&balance); err != nil || balance < 10_000 {
		return
	}
	body := fmt.Appendf(nil, `{"merchant_id":%q,"amount":%d}`, merchant, 1+mrand.Int64N(balance/3))
	headers := map[string]string{"Authorization": "Bearer " + s.APIKey, "Idempotency-Key": rand.Text()}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { _, _ = s.post(ctx, "/v1/payouts", body, headers) })
	}
	wg.Wait()
}
