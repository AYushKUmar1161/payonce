// Package audit checks the books from the outside. It shares no code with the
// posting logic: it recomputes everything from the raw entries and compares the
// result with what the provider and the bank say happened.
package audit

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Check must have Bad == 0 at every moment, even in the middle of a crash.
type Check struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Bad   int64  `json:"bad"`
}

type Account struct {
	ID     string `json:"id"`
	Kind   string `json:"kind"`
	Debit  int64  `json:"debit"`
	Credit int64  `json:"credit"`
}

type Report struct {
	At         time.Time `json:"at"`
	TookMS     int64     `json:"took_ms"`
	OK         bool      `json:"ok"`
	Difference int64     `json:"difference"` // all debits minus all credits
	Checks     []Check   `json:"checks"`
	Accounts   []Account `json:"accounts"`

	// Work still in progress. These are allowed to be above zero while events
	// are flowing, and must reach zero once everything has drained.
	EventsMissing  int64 `json:"events_missing"`
	PayoutsPending int64 `json:"payouts_pending"`

	ProviderTotal int64 `json:"provider_total"` // value of everything the provider reported
	LedgerTotal   int64 `json:"ledger_total"`   // value of that which is posted
}

// Settled reports whether nothing is left in flight.
func (r Report) Settled() bool { return r.EventsMissing == 0 && r.PayoutsPending == 0 }

var checks = []struct{ id, title, sql string }{
	{"balanced", "Every transaction has equal debits and credits",
		`SELECT count(*) FROM (SELECT 1 FROM ledger_tx t LEFT JOIN entries e ON e.tx_id = t.id
			GROUP BY t.id, t.amount
			HAVING count(e.id) < 2 OR sum(e.amount) <> 0
				OR sum(e.amount) FILTER (WHERE e.amount > 0) <> t.amount) x`},
	{"cached", "Merchant balances match their entries",
		`SELECT count(*) FROM accounts a
			LEFT JOIN (SELECT account_id, -sum(amount) AS s FROM entries GROUP BY 1) e ON e.account_id = a.id
			WHERE a.balance IS NOT NULL AND a.balance <> coalesce(e.s, 0)`},
	{"provider", "Nothing is posted that the provider did not report, or at another amount",
		`SELECT count(*) FROM ledger_tx t LEFT JOIN provider.events p USING (business_key)
			WHERE t.kind IN ('capture', 'settle', 'refund') AND p.amount IS DISTINCT FROM t.amount`},
	{"bank", "Every payout recorded as paid is one real bank transfer",
		`SELECT count(*) FROM payouts p LEFT JOIN bank.transfers b ON b.idempotency_key = p.id
			WHERE p.status <> 'requested' AND (b.outcome IS DISTINCT FROM p.status OR b.amount <> p.amount)`},
	{"stray", "The bank never moved money without a payout",
		`SELECT count(*) FROM bank.transfers b LEFT JOIN payouts p ON p.id = b.idempotency_key WHERE p.id IS NULL`},
}

// Run reads everything from one snapshot, so in-flight commits cannot make the
// two sides of a comparison disagree.
func Run(ctx context.Context, db *pgxpool.Pool) (Report, error) {
	start := time.Now()
	r := Report{At: start, OK: true}
	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		for _, c := range checks {
			out := Check{ID: c.id, Title: c.title}
			if err := tx.QueryRow(ctx, c.sql).Scan(&out.Bad); err != nil {
				return err
			}
			r.OK = r.OK && out.Bad == 0
			r.Checks = append(r.Checks, out)
		}
		rows, err := tx.Query(ctx, `
			SELECT a.id, a.kind, coalesce(sum(e.amount) FILTER (WHERE e.amount > 0), 0)::bigint,
				coalesce(-sum(e.amount) FILTER (WHERE e.amount < 0), 0)::bigint
			FROM accounts a LEFT JOIN entries e ON e.account_id = a.id
			GROUP BY a.id, a.kind ORDER BY a.kind, a.id`)
		if err != nil {
			return err
		}
		r.Accounts, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Account])
		if err != nil {
			return err
		}
		for _, a := range r.Accounts {
			r.Difference += a.Debit - a.Credit
		}
		r.OK = r.OK && r.Difference == 0
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE t.id IS NULL), coalesce(sum(p.amount), 0)::bigint, coalesce(sum(t.amount), 0)::bigint
			FROM provider.events p LEFT JOIN ledger_tx t USING (business_key)`).
			Scan(&r.EventsMissing, &r.ProviderTotal, &r.LedgerTotal); err != nil {
			return err
		}
		return tx.QueryRow(ctx, "SELECT count(*) FROM payouts WHERE status = 'requested'").Scan(&r.PayoutsPending)
	})
	r.TookMS = time.Since(start).Milliseconds()
	return r, err
}
