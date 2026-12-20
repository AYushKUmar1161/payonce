package app

import (
	"context"
	"fmt"
	"time"

	"github.com/ayushkumar1161/payonce/internal/audit"
)

type Result struct {
	Payments, Events, Deliveries, Duplicates, Parked int64
	Payouts, RepeatBankRequests                      int64
	Crashes                                          int
	CrashesBy                                        map[string]int
	Audits                                           int // audits taken while the system was under attack
	Elapsed                                          time.Duration
	P50, P99                                         time.Duration // from first received to posted
	Final                                            audit.Report
	Failure                                          string
}

// Torture pushes payments through a running app as fast as it will take them
// while workers crash, audits continuously, then waits for everything to drain.
func (a *App) Torture(ctx context.Context, payments int, limit time.Duration) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	res := Result{Payments: int64(payments)}
	start := time.Now()

	genErr := make(chan error, 1)
	go func() {
		const batch = 250
		for sent := 0; sent < payments; sent += batch {
			if err := a.Sim.Payments(ctx, min(batch, payments-sent), time.Second); err != nil {
				genErr <- err
				return
			}
			for range 10 {
				a.Sim.RandomPayout(ctx)
			}
			// Keep the pipeline full without building an endless backlog.
			for a.Sim.InFlight() > 3000 && ctx.Err() == nil {
				time.Sleep(10 * time.Millisecond)
			}
		}
		genErr <- nil
	}()

	for generating := true; ; {
		select {
		case err := <-genErr:
			if err != nil {
				return res, err
			}
			generating = false
		default:
		}
		idle := !generating && a.Sim.InFlight() == 0
		r, err := audit.Run(ctx, a.DB)
		if err != nil {
			return res, fmt.Errorf("stopped after %s: %w", time.Since(start).Round(time.Second), err)
		}
		res.Audits++
		res.Final = r
		if !r.OK {
			res.Failure = "an audit failed"
			break
		}
		if idle && r.Settled() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	res.Elapsed = time.Since(start)

	var p50, p99 float64
	err := a.DB.QueryRow(ctx, `SELECT count(*), sum(deliveries), sum(deliveries - 1), count(*) FILTER (WHERE was_parked),
		percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM processed_at - received_at)),
		percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM processed_at - received_at)) FROM inbox`).
		Scan(&res.Events, &res.Deliveries, &res.Duplicates, &res.Parked, &p50, &p99)
	if err != nil {
		return res, err
	}
	res.P50, res.P99 = time.Duration(p50*1e9), time.Duration(p99*1e9)
	err = a.DB.QueryRow(ctx, `SELECT (SELECT count(*) FROM payouts), coalesce(sum(requests - 1), 0) FROM bank.transfers`).
		Scan(&res.Payouts, &res.RepeatBankRequests)
	if err != nil {
		return res, err
	}
	res.Crashes, res.CrashesBy = a.Sup.Totals()
	return res, nil
}
