// Package app wires the parts together. The dashboard server, the torture run
// and the tests all start the same system through Start.
package app

import (
	"context"
	"net"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ayushkumar1161/payonce/internal/api"
	"github.com/ayushkumar1161/payonce/internal/sim"
	"github.com/ayushkumar1161/payonce/internal/store"
	"github.com/ayushkumar1161/payonce/internal/supervisor"
)

type Config struct {
	DSN           string
	Addr          string
	Workers       int
	WorkerCommand []string // how to start one worker process
	WebhookSecret string
	APIKey        string
	Traffic       sim.Traffic
	CrashRate     float64
	Dashboard     func(context.Context, *App) http.Handler // optional
}

type App struct {
	DB   *pgxpool.Pool
	Sim  *sim.Sim
	Sup  *supervisor.Supervisor
	URL  string
	Full chan struct{} // closed when a public demo wants an empty ledger
	stop func()
}

func Start(parent context.Context, cfg Config) (*App, error) {
	db, err := store.Open(parent, cfg.DSN, 40)
	if err != nil {
		return nil, err
	}
	if err := store.Migrate(parent, db); err != nil {
		db.Close()
		return nil, err
	}
	main, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		db.Close()
		return nil, err
	}
	bank, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		main.Close()
		db.Close()
		return nil, err
	}
	_, port, _ := net.SplitHostPort(main.Addr().String())
	a := &App{DB: db, URL: "http://127.0.0.1:" + port, Full: make(chan struct{})}
	if err := a.SetCrashRate(parent, cfg.CrashRate); err != nil {
		main.Close()
		bank.Close()
		db.Close()
		return nil, err
	}

	ctx, cancel := context.WithCancel(parent)
	a.Sim = &sim.Sim{DB: db, BaseURL: a.URL, Secret: cfg.WebhookSecret, APIKey: cfg.APIKey}
	a.Sup = supervisor.New(cfg.Workers, cfg.WorkerCommand, []string{
		"DATABASE_URL=" + cfg.DSN, "PAYONCE_BANK_URL=http://" + bank.Addr().String(),
	})

	mux := http.NewServeMux()
	(&api.API{DB: db, WebhookSecret: cfg.WebhookSecret, APIKey: cfg.APIKey}).Register(mux)
	a.Sup.Start(ctx)
	a.Sim.Start(ctx, cfg.Traffic)
	if cfg.Dashboard != nil {
		mux.Handle("/", cfg.Dashboard(ctx, a))
	}
	servers := []*http.Server{
		{Handler: mux, ReadHeaderTimeout: 5 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }},
		{Handler: sim.Bank(db), ReadHeaderTimeout: 5 * time.Second},
	}
	go servers[0].Serve(main)
	go servers[1].Serve(bank)

	a.stop = func() {
		cancel()
		a.Sup.Wait()
		a.Sim.Wait()
		for _, s := range servers {
			_ = s.Close()
		}
		db.Close()
	}
	return a, nil
}

func (a *App) Stop() { a.stop() }

func (a *App) SetCrashRate(ctx context.Context, rate float64) error {
	_, err := a.DB.Exec(ctx, "UPDATE chaos SET crash_rate = $1", rate)
	return err
}
