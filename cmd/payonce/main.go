// Command payonce runs the ledger with its dashboard, or a torture run.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/ayushkumar1161/payonce/internal/app"
	"github.com/ayushkumar1161/payonce/internal/dashboard"
	"github.com/ayushkumar1161/payonce/internal/sim"
	"github.com/ayushkumar1161/payonce/internal/store"
	"github.com/ayushkumar1161/payonce/internal/worker"
)

const usage = `usage: payonce <command> [flags]

  serve     run the API, the workers and the dashboard
  torture   run a fixed load while crashing workers, audit it, print a report

Set DATABASE_URL to use your own Postgres. Without it a private one is started.
`

func main() {
	log.SetFlags(log.Ltime)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	cmd := ""
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	var err error
	switch cmd {
	case "serve":
		err = serve(ctx, os.Args[2:])
	case "torture":
		err = torture(ctx, os.Args[2:])
	case "worker": // started by the supervisor
		// Ctrl+C reaches the whole process group. Ignore it here: the
		// supervisor decides when workers stop, by closing their stdin.
		signal.Ignore(os.Interrupt)
		err = worker.Run(context.Background())
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		log.Print("payonce: ", err)
		os.Exit(1)
	}
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func config(dsn string, workers int) (app.Config, error) {
	exe, err := os.Executable()
	return app.Config{
		DSN: dsn, Workers: workers, WorkerCommand: []string{exe, "worker"},
		WebhookSecret: env("PAYONCE_WEBHOOK_SECRET", "dev-webhook-secret"),
		APIKey:        env("PAYONCE_API_KEY", "dev-api-key"),
	}, err
}

func serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := "127.0.0.1:8090"
	if p := os.Getenv("PORT"); p != "" { // set by hosting platforms
		listen = ":" + p
	}
	addr := fs.String("addr", listen, "address to listen on")
	demo := fs.Bool("demo", false, "safe to expose publicly: limits the controls and resets the ledger as it fills")
	workers := fs.Int("workers", 4, "number of worker processes")
	fresh := fs.Bool("fresh", false, "start with an empty ledger (private Postgres only)")
	_ = fs.Parse(args)

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		server, release, err := store.Server("")
		if err != nil {
			return err
		}
		defer release()
		if dsn, err = store.CreateDatabase(ctx, server, "payonce", *fresh); err != nil {
			return err
		}
	} else if *fresh {
		return errors.New("-fresh would drop your database, so it only works without DATABASE_URL")
	}
	cfg, err := config(dsn, *workers)
	if err != nil {
		return err
	}
	cfg.Addr = *addr
	cfg.Traffic = sim.Traffic{Rate: 20, DuplicateRate: 0.3, Shuffle: true}
	cfg.Dashboard = dashboard.New(*demo)
	if *demo {
		// The development defaults are published in the source code.
		cfg.WebhookSecret = env("PAYONCE_WEBHOOK_SECRET", rand.Text())
		cfg.APIKey = env("PAYONCE_API_KEY", rand.Text())
	}
	for {
		a, err := app.Start(ctx, cfg)
		if err != nil {
			return err
		}
		log.Printf("PayOnce is running at %s", a.URL)
		select {
		case <-ctx.Done():
			log.Print("stopping")
			a.Stop()
			return nil
		case <-a.Full:
			log.Print("demo ledger is full, starting a new one")
			a.Stop()
			if err := store.Clear(ctx, dsn); err != nil {
				return err
			}
		}
	}
}

func torture(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("torture", flag.ExitOnError)
	payments := fs.Int("payments", 5000, "payments to push through")
	workers := fs.Int("workers", 4, "number of worker processes")
	crash := fs.Float64("crash", 0.01, "chance that a job kills its worker process")
	dup := fs.Float64("duplicates", 0.3, "chance that an event is delivered again")
	limit := fs.Duration("timeout", 10*time.Minute, "give up after this long")
	_ = fs.Parse(args)

	server, release, err := store.Server(os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer release()
	name := fmt.Sprintf("payonce_torture_%d", time.Now().UnixNano())
	dsn, err := store.CreateDatabase(ctx, server, name, false)
	if err != nil {
		return err
	}
	defer store.DropDatabase(context.WithoutCancel(ctx), server, name)

	cfg, err := config(dsn, *workers)
	if err != nil {
		return err
	}
	cfg.Addr = "127.0.0.1:0"
	cfg.CrashRate = *crash
	cfg.Traffic = sim.Traffic{Rate: 1, DuplicateRate: *dup, Shuffle: true}
	if err := cfg.Traffic.Validate(); err != nil {
		return err
	}
	a, err := app.Start(ctx, cfg)
	if err != nil {
		return err
	}
	defer a.Stop()
	r, err := a.Torture(ctx, *payments, *limit)
	if err != nil {
		return err
	}

	fmt.Printf(`
payments               %d
events posted          %d  (%.0f per second)
webhook deliveries     %d  (%d duplicates, %d events arrived before their capture)
time to post           p50 %s, p99 %s
payouts                %d  (%d repeat requests to the bank)
worker processes lost  %d
audits under load      %d

`, r.Payments, r.Events, float64(r.Events)/r.Elapsed.Seconds(), r.Deliveries, r.Duplicates, r.Parked,
		r.P50.Round(time.Millisecond), r.P99.Round(time.Millisecond), r.Payouts, r.RepeatBankRequests, r.Crashes, r.Audits)
	for _, k := range slices.Sorted(maps.Keys(r.CrashesBy)) {
		fmt.Printf("  %5d  %s\n", r.CrashesBy[k], k)
	}
	fmt.Println()
	for _, c := range r.Final.Checks {
		mark := "ok  "
		if c.Bad > 0 {
			mark = "FAIL"
		}
		fmt.Printf("  %s  %s (%d wrong)\n", mark, c.Title, c.Bad)
	}
	fmt.Printf("\n  provider reported %d paise, ledger posted %d paise, difference %d\n\n",
		r.Final.ProviderTotal, r.Final.LedgerTotal, r.Final.ProviderTotal-r.Final.LedgerTotal)
	if r.Failure != "" {
		return errors.New(r.Failure)
	}
	return nil
}
