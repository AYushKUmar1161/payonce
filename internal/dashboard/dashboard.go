// Package dashboard serves the page that shows the ledger working, and the
// controls that try to break it.
package dashboard

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"log"
	"mime"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ayushkumar1161/payonce/internal/api"
	"github.com/ayushkumar1161/payonce/internal/app"
	"github.com/ayushkumar1161/payonce/internal/audit"
	"github.com/ayushkumar1161/payonce/internal/sim"
	"github.com/ayushkumar1161/payonce/internal/supervisor"
)

//go:embed index.html
var page []byte

type snapshot struct {
	Demo      bool                `json:"demo"`
	Now       time.Time           `json:"now"`
	Audit     audit.Report        `json:"audit"`
	Workers   []supervisor.Status `json:"workers"`
	Crashes   []supervisor.Crash  `json:"crashes"`
	Killed    int                 `json:"killed"`
	Traffic   sim.Traffic         `json:"traffic"`
	CrashRate float64             `json:"crash_rate"`
	InFlight  int64               `json:"in_flight"`
	Counts    counts              `json:"counts"`
	Rate      []second            `json:"rate"`
	Recent    []recent            `json:"recent"`
}

type counts struct {
	Events         int64 `json:"events"`
	Deliveries     int64 `json:"deliveries"`
	Duplicates     int64 `json:"duplicates"`
	DuplicateValue int64 `json:"duplicate_value"`
	Reordered      int64 `json:"reordered"`
	Waiting        int64 `json:"waiting"`
	Parked         int64 `json:"parked"`
	Rejected       int64 `json:"rejected"`
	BankRepeats    int64 `json:"bank_repeats"`
}

type second struct {
	At int64 `json:"at"`
	N  int64 `json:"n"`
}

type recent struct {
	Kind      string    `json:"kind"`
	Reference string    `json:"reference"`
	Amount    int64     `json:"amount"`
	At        time.Time `json:"at"`
}

// Limits for a public demo, where strangers share one small server.
const (
	demoRate     = 10                     // payments per second: what a free host keeps up with
	demoBurst    = 100                    // payments per press of the burst button
	demoCrash    = 0.05                   // highest crash rate
	demoIdle     = 3 * time.Minute        // traffic stops this long after the last change
	demoEvents   = 30_000                 // then the ledger starts again
	demoViewers  = 200                    // open dashboards
	demoInFlight = 3000                   // deliveries on their way before a burst is refused
	demoPause    = 300 * time.Millisecond // between button presses, for everyone together
)

type server struct {
	app     *app.App
	demo    bool
	viewers atomic.Int64
	touched atomic.Int64 // unix nanoseconds of the last accepted button press
	mu      sync.RWMutex
	raw     []byte
}

// New returns the function that builds the dashboard for an app.
func New(demo bool) func(context.Context, *app.App) http.Handler {
	return func(ctx context.Context, a *app.App) http.Handler { return handler(ctx, a, demo) }
}

func handler(ctx context.Context, a *app.App, demo bool) http.Handler {
	s := &server{app: a, demo: demo}
	s.touched.Store(time.Now().Add(-demoPause).UnixNano()) // so the first press is not refused
	go s.refresh(ctx)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:; frame-ancestors 'self'")
		_, _ = w.Write(page)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := a.DB.Ping(r.Context()); err != nil {
			api.Fail(w, http.StatusServiceUnavailable, "database unreachable")
			return
		}
		api.JSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
	mux.HandleFunc("GET /demo/stream", s.stream)
	mux.HandleFunc("GET /demo/trace/{ref}", s.trace)
	mux.HandleFunc("POST /demo/traffic", s.traffic)
	mux.HandleFunc("POST /demo/burst", s.burst)
	mux.HandleFunc("POST /demo/kill", s.kill)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Requiring JSON makes browsers preflight cross-site requests, so
		// another website cannot press these buttons for the user.
		if ct, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); r.Method == http.MethodPost && ct != "application/json" {
			api.Fail(w, http.StatusUnsupportedMediaType, "send application/json")
			return
		}
		if r.Method == http.MethodPost && !s.mayPress() {
			api.Fail(w, http.StatusTooManyRequests, "Someone else just pressed a button. Try again in a second.")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// mayPress spaces out button presses in a public demo.
func (s *server) mayPress() bool {
	last, now := s.touched.Load(), time.Now().UnixNano()
	if s.demo && now-last < int64(demoPause) {
		return false
	}
	return s.touched.CompareAndSwap(last, now) || !s.demo
}

// tend keeps an unattended public demo small: it stops forgotten traffic and
// asks for an empty ledger once this one is full.
func (s *server) tend(snap snapshot) (full bool) {
	crowded := snap.Counts.Events > demoEvents
	idle := time.Since(time.Unix(0, s.touched.Load())) > demoIdle
	if snap.Traffic.Running && (crowded || idle) {
		t := snap.Traffic
		t.Running = false
		s.app.Sim.SetTraffic(t)
	}
	return crowded && !snap.Traffic.Running && (snap.InFlight == 0 || snap.Counts.Events > 2*demoEvents)
}

// refresh rebuilds the shared snapshot. One loop serves every viewer, and it
// slows itself down as the ledger grows so auditing never hogs the database.
func (s *server) refresh(ctx context.Context) {
	for ctx.Err() == nil {
		start := time.Now()
		snap, err := s.collect(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("dashboard: %v", err)
			}
		} else if b, err := json.Marshal(snap); err == nil {
			s.mu.Lock()
			s.raw = b
			s.mu.Unlock()
			if s.demo && s.tend(snap) {
				close(s.app.Full)
				return
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(max(500*time.Millisecond, 3*time.Since(start))):
		}
	}
}

func (s *server) collect(ctx context.Context) (snapshot, error) {
	db := s.app.DB
	snap := snapshot{}
	var err error
	if snap.Audit, err = audit.Run(ctx, db); err != nil {
		return snap, err
	}
	if err = db.QueryRow(ctx, "SELECT crash_rate FROM chaos").Scan(&snap.CrashRate); err != nil {
		return snap, err
	}
	c := &snap.Counts
	err = db.QueryRow(ctx, `SELECT count(*), coalesce(sum(deliveries), 0), coalesce(sum(deliveries - 1), 0),
			coalesce(sum((deliveries - 1) * amount), 0)::bigint, count(*) FILTER (WHERE was_parked),
			count(*) FILTER (WHERE status = 'pending'), count(*) FILTER (WHERE status = 'parked'),
			count(*) FILTER (WHERE status = 'rejected'),
			(SELECT coalesce(sum(requests - 1), 0) FROM bank.transfers)
		FROM inbox`).
		Scan(&c.Events, &c.Deliveries, &c.Duplicates, &c.DuplicateValue, &c.Reordered, &c.Waiting, &c.Parked, &c.Rejected, &c.BankRepeats)
	if err != nil {
		return snap, err
	}
	rows, err := db.Query(ctx, `WITH t AS (SELECT floor(extract(epoch FROM now()))::bigint AS s)
		SELECT g, count(i.event_id) FROM t, LATERAL generate_series(t.s - 60, t.s - 1) g
			LEFT JOIN (SELECT event_id, floor(extract(epoch FROM processed_at))::bigint AS s FROM inbox
				WHERE processed_at > now() - interval '62 seconds') i ON i.s = g
		GROUP BY g ORDER BY g`)
	if err != nil {
		return snap, err
	}
	if snap.Rate, err = pgx.CollectRows(rows, pgx.RowToStructByPos[second]); err != nil {
		return snap, err
	}
	rows, err = db.Query(ctx, "SELECT kind, reference, amount, created_at FROM ledger_tx ORDER BY id DESC LIMIT 12")
	if err != nil {
		return snap, err
	}
	if snap.Recent, err = pgx.CollectRows(rows, pgx.RowToStructByPos[recent]); err != nil {
		return snap, err
	}
	snap.Demo = s.demo
	snap.Now, snap.Traffic, snap.InFlight = time.Now(), s.app.Sim.Traffic(), s.app.Sim.InFlight()
	snap.Workers, snap.Crashes, snap.Killed = s.app.Sup.Snapshot()
	return snap, nil
}

func (s *server) stream(w http.ResponseWriter, r *http.Request) {
	defer s.viewers.Add(-1)
	if s.viewers.Add(1) > demoViewers && s.demo {
		api.Fail(w, http.StatusServiceUnavailable, "too many viewers")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no") // proxies must not hold events back
	w.Header().Set("Cache-Control", "no-store")
	rc := http.NewResponseController(w)
	for {
		s.mu.RLock()
		b := s.raw
		s.mu.RUnlock()
		if b != nil {
			if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(v); err != nil {
		api.Fail(w, http.StatusBadRequest, "body is not valid JSON")
		return false
	}
	return true
}

func (s *server) traffic(w http.ResponseWriter, r *http.Request) {
	var in struct {
		sim.Traffic
		CrashRate float64 `json:"crash_rate"`
	}
	if !decode(w, r, &in) {
		return
	}
	if s.demo {
		in.Rate, in.CrashRate = min(in.Rate, demoRate), min(in.CrashRate, demoCrash)
	}
	if err := in.Traffic.Validate(); err != nil || !(in.CrashRate >= 0 && in.CrashRate <= 0.5) {
		api.Fail(w, http.StatusBadRequest, "a setting is out of range")
		return
	}
	if err := s.app.SetCrashRate(r.Context(), in.CrashRate); err != nil {
		api.Fail(w, http.StatusInternalServerError, "could not save the crash rate")
		return
	}
	s.app.Sim.SetTraffic(in.Traffic)
	api.JSON(w, http.StatusOK, in)
}

func (s *server) burst(w http.ResponseWriter, r *http.Request) {
	n, limit := 500, int64(10_000)
	if s.demo {
		n, limit = demoBurst, demoInFlight
	}
	if s.app.Sim.InFlight() > limit {
		api.Fail(w, http.StatusTooManyRequests, "Let the current deliveries finish first.")
		return
	}
	// The deliveries must outlive this request.
	if err := s.app.Sim.Payments(context.WithoutCancel(r.Context()), n, 3*time.Second); err != nil {
		api.Fail(w, http.StatusInternalServerError, "could not create payments")
		return
	}
	api.JSON(w, http.StatusOK, map[string]int{"payments": n})
}

func (s *server) kill(w http.ResponseWriter, r *http.Request) {
	var in struct {
		All bool `json:"all"`
	}
	if !decode(w, r, &in) {
		return
	}
	api.JSON(w, http.StatusOK, map[string]int{"killed": s.app.Sup.Kill(in.All)})
}

// trace tells the whole story of one payment or payout.
func (s *server) trace(w http.ResponseWriter, r *http.Request) {
	ref := r.PathValue("ref")
	type event struct {
		ID          string     `json:"id"`
		Kind        string     `json:"kind"`
		Amount      int64      `json:"amount"`
		Status      string     `json:"status"`
		Deliveries  int        `json:"deliveries"`
		WasParked   bool       `json:"was_parked"`
		ReceivedAt  time.Time  `json:"received_at"`
		ProcessedAt *time.Time `json:"processed_at"`
	}
	type line struct {
		Tx      int64     `json:"tx"`
		Kind    string    `json:"kind"`
		At      time.Time `json:"at"`
		Account string    `json:"account"`
		Amount  int64     `json:"amount"`
	}
	out := struct {
		Reference    string  `json:"reference"`
		Events       []event `json:"events"`
		Lines        []line  `json:"lines"`
		BankRequests int     `json:"bank_requests"`
	}{Reference: ref}
	rows, err := s.app.DB.Query(r.Context(), `SELECT event_id, kind, amount, status, deliveries, was_parked, received_at, processed_at
		FROM inbox WHERE payment_id = $1 ORDER BY seq`, ref)
	if err == nil {
		out.Events, err = pgx.CollectRows(rows, pgx.RowToStructByPos[event])
	}
	if err == nil {
		rows, err = s.app.DB.Query(r.Context(), `SELECT t.id, t.kind, t.created_at, e.account_id, e.amount
			FROM ledger_tx t JOIN entries e ON e.tx_id = t.id WHERE t.reference = $1 ORDER BY t.id, e.id`, ref)
	}
	if err == nil {
		out.Lines, err = pgx.CollectRows(rows, pgx.RowToStructByPos[line])
	}
	if err == nil {
		err = s.app.DB.QueryRow(r.Context(), "SELECT coalesce(sum(requests), 0)::int FROM bank.transfers WHERE idempotency_key = $1", ref).Scan(&out.BankRequests)
	}
	if err != nil {
		log.Printf("dashboard: %v", err)
		api.Fail(w, http.StatusInternalServerError, "could not load the trace")
		return
	}
	if len(out.Lines) == 0 && len(out.Events) == 0 {
		api.Fail(w, http.StatusNotFound, "nothing found for "+ref)
		return
	}
	api.JSON(w, http.StatusOK, out)
}
