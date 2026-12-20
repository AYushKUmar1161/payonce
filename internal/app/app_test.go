package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ayushkumar1161/payonce/internal/api"
	"github.com/ayushkumar1161/payonce/internal/audit"
	"github.com/ayushkumar1161/payonce/internal/ledger"
	"github.com/ayushkumar1161/payonce/internal/sim"
	"github.com/ayushkumar1161/payonce/internal/store"
	"github.com/ayushkumar1161/payonce/internal/worker"
)

const secret, apiKey = "test-secret", "test-key"

var serverURL string

// The test binary doubles as the worker program, so the workers in these tests
// are real processes that really die.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "worker" {
		if err := worker.Run(context.Background()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	url, release, err := store.Server(os.Getenv("DATABASE_URL"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	serverURL = url
	code := m.Run()
	release()
	os.Exit(code)
}

func start(t *testing.T, workers int, crash float64) *App {
	t.Helper()
	ctx := context.Background()
	name := fmt.Sprintf("payonce_test_%d", time.Now().UnixNano())
	dsn, err := store.CreateDatabase(ctx, serverURL, name, false)
	if err != nil {
		t.Fatal(err)
	}
	a, err := Start(ctx, Config{
		DSN: dsn, Addr: "127.0.0.1:0", Workers: workers, WorkerCommand: []string{os.Args[0], "worker"},
		WebhookSecret: secret, APIKey: apiKey, CrashRate: crash,
		Traffic: sim.Traffic{Rate: 1, DuplicateRate: 0.4, Shuffle: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		a.Stop()
		if err := store.DropDatabase(ctx, serverURL, name); err != nil {
			t.Log(err)
		}
	})
	return a
}

func exec(t *testing.T, a *App, sql string, args ...any) {
	t.Helper()
	if _, err := a.DB.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func query[T any](t *testing.T, a *App, sql string, args ...any) (v T) {
	t.Helper()
	if err := a.DB.QueryRow(context.Background(), sql, args...).Scan(&v); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return v
}

func post(t *testing.T, url string, body []byte, headers ...string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Error(err)
		return 0, ""
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

// deliver sends a webhook. With genuine it is also in the provider's records.
func deliver(t *testing.T, a *App, e ledger.Event, genuine bool) int {
	t.Helper()
	e.Currency = "INR"
	body, _ := json.Marshal(e)
	if genuine {
		exec(t, a, "INSERT INTO provider.events VALUES ($1, $2, $3, $4, $5, true) ON CONFLICT DO NOTHING", e.ID, e.BusinessKey(), e.Kind, e.Amount, body)
	}
	status, _ := post(t, a.URL+"/webhooks/provider", body, api.SignatureHeader, api.Sign(secret, time.Now(), body))
	return status
}

func payout(t *testing.T, a *App, merchant, key string, amount int64) (int, string) {
	t.Helper()
	status, body := post(t, a.URL+"/v1/payouts", fmt.Appendf(nil, `{"merchant_id":%q,"amount":%d}`, merchant, amount),
		"Authorization", "Bearer "+apiKey, "Idempotency-Key", key)
	var p ledger.Payout
	_ = json.Unmarshal([]byte(body), &p)
	return status, p.ID
}

// drain waits until nothing is in flight and returns a passing audit.
func drain(t *testing.T, a *App) audit.Report {
	t.Helper()
	var r audit.Report
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		var err error
		if r, err = audit.Run(context.Background(), a.DB); err != nil {
			t.Fatal(err)
		}
		if !r.OK {
			t.Fatalf("audit failed: %+v", r.Checks)
		}
		if r.Settled() && query[int](t, a, "SELECT count(*) FROM inbox WHERE status = 'pending'") == 0 {
			return r
		}
	}
	t.Fatalf("did not drain: %d events and %d payouts left", r.EventsMissing, r.PayoutsPending)
	return r
}

func TestSurvivesConstantCrashes(t *testing.T) {
	a := start(t, 4, 0.03)
	r, err := a.Torture(context.Background(), 800, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if r.Failure != "" || r.Final.ProviderTotal != r.Final.LedgerTotal {
		t.Fatalf("%s: %+v", r.Failure, r.Final)
	}
	if r.Crashes == 0 || r.Duplicates == 0 || r.Parked == 0 {
		t.Fatalf("the run was too gentle to prove anything: %+v", r)
	}
	t.Logf("%d events, %d duplicates, %d out of order, %d workers lost", r.Events, r.Duplicates, r.Parked, r.Crashes)
}

func TestEveryCrashPoint(t *testing.T) {
	a := start(t, 1, 0)
	deliver(t, a, ledger.Event{ID: "seed", Kind: ledger.Captured, PaymentID: "seed", MerchantID: "m", Amount: 10_000_000}, true)
	drain(t, a)
	for _, point := range worker.CrashPoints {
		t.Run(point.Name, func(t *testing.T) {
			before, _ := a.Sup.Totals()
			exec(t, a, "UPDATE chaos SET crash_rate = 0.5, only_point = $1", point.Name)
			time.Sleep(400 * time.Millisecond) // workers re-read the setting every 250 ms
			for i := range 20 {
				deliver(t, a, ledger.Event{ID: fmt.Sprint(point.Name, i), Kind: ledger.Captured, PaymentID: fmt.Sprint(point.Name, i), MerchantID: "m", Amount: 5000}, true)
				payout(t, a, "m", fmt.Sprint(point.Name, i), 1000)
			}
			deadline := time.Now().Add(30 * time.Second)
			for {
				_, by := a.Sup.Totals()
				if by[point.Meaning] >= 2 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("fewer than two workers died at this point")
				}
				time.Sleep(50 * time.Millisecond)
			}
			exec(t, a, "UPDATE chaos SET crash_rate = 0, only_point = NULL")
			drain(t, a)
			after, _ := a.Sup.Totals()
			t.Logf("%d workers lost", after-before)
		})
	}
	if n := query[int](t, a, "SELECT count(*) FROM bank.transfers"); n != 20*len(worker.CrashPoints) {
		t.Errorf("bank made %d transfers, want %d", n, 20*len(worker.CrashPoints))
	}
	if n := query[int](t, a, "SELECT sum(requests - 1)::int FROM bank.transfers"); n == 0 {
		t.Error("no bank request was ever repeated, so its idempotency was not exercised")
	}
}

// However the network shuffles one payment's events, the books end up the same.
func TestArrivalOrderDoesNotMatter(t *testing.T) {
	a := start(t, 2, 0)
	var orders [][]int
	var permute func(done, left []int)
	permute = func(done, left []int) {
		if len(left) == 0 {
			orders = append(orders, done)
		}
		for i, v := range left {
			rest := append(append([]int{}, left[:i]...), left[i+1:]...)
			permute(append(append([]int{}, done...), v), rest)
		}
	}
	permute(nil, []int{0, 1, 2, 3})
	for i, order := range orders {
		pay, merchant := fmt.Sprint("pay", i), fmt.Sprint("m", i)
		events := []ledger.Event{
			{Kind: ledger.Captured, Amount: 10_000}, {Kind: ledger.Settled, Amount: 10_000},
			{Kind: ledger.Refunded, RefundID: pay + "a", Amount: 2500}, {Kind: ledger.Refunded, RefundID: pay + "b", Amount: 1500},
		}
		for _, k := range order {
			e := events[k]
			e.ID, e.PaymentID, e.MerchantID = fmt.Sprint(pay, "-", k), pay, merchant
			if s := deliver(t, a, e, true); s != 200 {
				t.Fatal(s)
			}
		}
	}
	drain(t, a)
	if n := query[int](t, a, "SELECT count(*) FROM accounts WHERE kind = 'liability' AND balance = 10000 - 200 - 4000"); n != 24 {
		t.Errorf("%d of 24 orders gave the right balance", n)
	}
}

func TestConcurrentPayoutsCannotOverdraw(t *testing.T) {
	a := start(t, 1, 0)
	deliver(t, a, ledger.Event{ID: "e", Kind: ledger.Captured, PaymentID: "p", MerchantID: "m", Amount: 10_000}, true) // 9,800 after the fee
	drain(t, a)
	var wg sync.WaitGroup
	var mu sync.Mutex
	got := map[int]int{}
	for i := range 40 {
		wg.Go(func() {
			s, _ := payout(t, a, "m", fmt.Sprint("k", i), 1000)
			mu.Lock()
			got[s]++
			mu.Unlock()
		})
	}
	wg.Wait()
	if got[201] != 9 || got[422] != 31 {
		t.Fatalf("got %v, want nine accepted and 31 refused", got)
	}
	drain(t, a)
}

func TestPayoutIdempotencyKey(t *testing.T) {
	a := start(t, 1, 0)
	deliver(t, a, ledger.Event{ID: "e", Kind: ledger.Captured, PaymentID: "p", MerchantID: "m", Amount: 100_000}, true)
	drain(t, a)
	var wg sync.WaitGroup
	var mu sync.Mutex
	ids, created := map[string]bool{}, 0
	for range 20 {
		wg.Go(func() {
			s, id := payout(t, a, "m", "same", 1000)
			mu.Lock()
			ids[id] = true
			if s == 201 {
				created++
			}
			mu.Unlock()
		})
	}
	wg.Wait()
	if len(ids) != 1 || created != 1 {
		t.Fatalf("20 identical requests made %d payouts (%v)", created, ids)
	}
	if s, _ := payout(t, a, "m", "same", 2000); s != 422 {
		t.Errorf("reusing the key for another amount: got %d, want 422", s)
	}
	if s, _ := post(t, a.URL+"/v1/payouts", []byte(`{}`), "Authorization", "Bearer wrong"); s != 401 {
		t.Errorf("wrong API key: got %d, want 401", s)
	}
}

func TestSuspiciousWebhooks(t *testing.T) {
	a := start(t, 1, 0)
	capture := ledger.Event{ID: "e1", Kind: ledger.Captured, PaymentID: "p", MerchantID: "m", Amount: 10_000}
	deliver(t, a, capture, true)
	drain(t, a)

	if s, _ := post(t, a.URL+"/webhooks/provider", []byte(`{}`), api.SignatureHeader, "t=1,v1=00"); s != 401 {
		t.Errorf("forged signature: got %d, want 401", s)
	}
	changed := capture
	changed.Amount = 99_999
	if s := deliver(t, a, changed, false); s != 409 {
		t.Errorf("same event id, different body: got %d, want 409", s)
	}

	again := capture
	again.ID = "e2" // the same fact under a new event id
	deliver(t, a, again, false)
	more := again
	more.ID, more.Amount = "e3", 20_000
	deliver(t, a, more, false)
	deliver(t, a, ledger.Event{ID: "e4", Kind: ledger.Refunded, RefundID: "r", PaymentID: "p", MerchantID: "m", Amount: 10_001}, false)
	deliver(t, a, ledger.Event{ID: "e5", Kind: ledger.Settled, PaymentID: "p", MerchantID: "someone_else", Amount: 10_000}, false)
	drain(t, a)
	for id, want := range map[string]string{"e2": "done", "e3": "rejected", "e4": "rejected", "e5": "rejected"} {
		if got := query[string](t, a, "SELECT status FROM inbox WHERE event_id = $1", id); got != want {
			t.Errorf("%s is %s, want %s", id, got, want)
		}
	}
	if n := query[int](t, a, "SELECT count(*) FROM ledger_tx"); n != 1 {
		t.Errorf("%d postings, want 1", n)
	}
}

// Starting a newer version on an older database must bring its schema up to date.
func TestMigrateUpgradesOldDatabase(t *testing.T) {
	a := start(t, 1, 0)
	exec(t, a, "ALTER TABLE chaos DROP COLUMN only_point")
	for range 2 { // running it again must be harmless
		if err := store.Migrate(context.Background(), a.DB); err != nil {
			t.Fatal(err)
		}
	}
	exec(t, a, "UPDATE chaos SET only_point = NULL")
}

func TestDatabaseRefusesBadPostings(t *testing.T) {
	a := start(t, 1, 0)
	deliver(t, a, ledger.Event{ID: "e", Kind: ledger.Captured, PaymentID: "p", MerchantID: "m", Amount: 10_000}, true)
	drain(t, a)
	for name, c := range map[string]struct{ sql, want string }{
		"one-sided entry":    {"INSERT INTO entries (tx_id, account_id, amount) SELECT id, 'bank', 5 FROM ledger_tx", "unbalanced"},
		"empty transaction":  {"INSERT INTO ledger_tx (business_key, kind, reference, amount) VALUES ('x', 'x', 'x', 5)", "unbalanced"},
		"edited entry":       {"UPDATE entries SET amount = amount + 1", "append-only"},
		"deleted entry":      {"DELETE FROM entries", "append-only"},
		"second posting":     {"INSERT INTO ledger_tx (business_key, kind, reference, amount) VALUES ('capture:p', 'x', 'x', 5)", "duplicate key"},
		"edited transaction": {"UPDATE ledger_tx SET amount = 1", "append-only"},
	} {
		if _, err := a.DB.Exec(context.Background(), c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want an error containing %q", name, err, c.want)
		}
	}
}

// An audit that cannot fail proves nothing. Break the books behind the
// database's back and check that each kind of damage is reported.
func TestAuditNoticesDamage(t *testing.T) {
	a := start(t, 1, 0)
	deliver(t, a, ledger.Event{ID: "e", Kind: ledger.Captured, PaymentID: "p", MerchantID: "m", Amount: 100_000}, true)
	drain(t, a)
	payout(t, a, "m", "k", 1000)
	drain(t, a)
	for _, table := range []string{"entries", "ledger_tx"} {
		exec(t, a, "ALTER TABLE "+table+" DISABLE TRIGGER USER")
	}
	for _, c := range []struct{ check, damage, undo string }{
		{"balanced", "UPDATE entries SET amount = amount + 1 WHERE id = 1", "UPDATE entries SET amount = amount - 1 WHERE id = 1"},
		{"cached", "UPDATE accounts SET balance = balance + 1 WHERE balance IS NOT NULL", "UPDATE accounts SET balance = balance - 1 WHERE balance IS NOT NULL"},
		{"provider", "UPDATE provider.events SET amount = amount + 1", "UPDATE provider.events SET amount = amount - 1"},
		{"bank", "UPDATE bank.transfers SET amount = amount + 1", "UPDATE bank.transfers SET amount = amount - 1"},
		{"stray", "INSERT INTO bank.transfers VALUES ('ghost', 5, 'paid')", "DELETE FROM bank.transfers WHERE idempotency_key = 'ghost'"},
	} {
		exec(t, a, c.damage)
		r, err := audit.Run(context.Background(), a.DB)
		if err != nil {
			t.Fatal(err)
		}
		caught := false
		for _, k := range r.Checks {
			caught = caught || k.ID == c.check && k.Bad > 0
		}
		if r.OK || !caught {
			t.Errorf("%s: damage went unnoticed", c.check)
		}
		exec(t, a, c.undo)
	}
	drain(t, a)
}
