// Package store opens the database and, when none is configured, runs a private
// Postgres so the project needs nothing installed.
package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

const embeddedPort = 54339

// Server returns a connection URL for a Postgres server and a function that
// releases it. An empty databaseURL means "use the embedded one".
func Server(databaseURL string) (string, func(), error) {
	if databaseURL != "" {
		return databaseURL, func() {}, nil
	}
	dsn := fmt.Sprintf("postgres://payonce:payonce@127.0.0.1:%d/postgres?sslmode=disable", embeddedPort)
	// Another run, or one that was killed, may have left its Postgres up. Use it
	// if it answers queries. An open port is not enough: the server could be in
	// the middle of shutting down, in which case wait for it to be gone.
	for deadline := time.Now().Add(20 * time.Second); portOpen(); time.Sleep(200 * time.Millisecond) {
		err := ping(dsn)
		if err == nil {
			return dsn, func() {}, nil
		}
		if time.Now().After(deadline) {
			return "", nil, fmt.Errorf("port %d is in use but not by a healthy PayOnce Postgres: %w", embeddedPort, err)
		}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", nil, err
	}
	// Deliberately outside the project: a database inside a synced folder
	// such as OneDrive or Dropbox gets its files locked and corrupted.
	root := filepath.Join(home, ".payonce")
	fmt.Fprintln(os.Stderr, "payonce: starting Postgres (the first run downloads it into "+root+")")
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V17).Port(embeddedPort).
		Username("payonce").Password("payonce").Database("postgres").
		RuntimePath(filepath.Join(root, "runtime")).DataPath(filepath.Join(root, "data")).
		CachePath(filepath.Join(root, "cache")).BinariesPath(filepath.Join(root, "pg17")).
		Encoding("UTF8").Locale("C").
		StartParameters(map[string]string{"max_connections": "200", "listen_addresses": "127.0.0.1"}).
		StartTimeout(60 * time.Second).Logger(io.Discard))
	if _, err := os.Stat(filepath.Join(root, "data", "PG_VERSION")); err == nil {
		markExtracted(root) // these binaries have already created a database
	}
	if err := pg.Start(); err != nil {
		if ping(dsn) == nil { // another copy of PayOnce won the race to start it
			return dsn, func() {}, nil
		}
		return "", nil, fmt.Errorf("start embedded postgres: %w", err)
	}
	markExtracted(root)
	return dsn, func() { _ = pg.Stop() }, nil
}

// markExtracted stops the library from unpacking Postgres again on every start.
// It looks for a file called pg_ctl, which on Windows is pg_ctl.exe, so it never
// finds it, and overwriting the files fails if anything has one of them open.
func markExtracted(root string) {
	bin := filepath.Join(root, "pg17", "bin")
	if _, err := os.Stat(filepath.Join(bin, "pg_ctl.exe")); err != nil {
		return
	}
	if f, err := os.OpenFile(filepath.Join(bin, "pg_ctl"), os.O_CREATE, 0o644); err == nil {
		f.Close()
	}
}

func portOpen() bool {
	c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", embeddedPort), 300*time.Millisecond)
	if err == nil {
		c.Close()
	}
	return err == nil
}

func ping(dsn string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "SELECT 1")
	return err
}

// WithDatabase returns serverURL pointed at another database on the same server.
func WithDatabase(serverURL, name string) (string, error) {
	u, err := url.Parse(serverURL)
	if err != nil {
		return "", err
	}
	u.Path = "/" + name
	return u.String(), nil
}

// CreateDatabase creates name if needed. With fresh it drops any existing one first.
func CreateDatabase(ctx context.Context, serverURL, name string, fresh bool) (string, error) {
	if fresh {
		if err := DropDatabase(ctx, serverURL, name); err != nil {
			return "", err
		}
	}
	c, err := pgx.Connect(ctx, serverURL)
	if err != nil {
		return "", err
	}
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	var pe *pgconn.PgError
	if err != nil && !(errors.As(err, &pe) && pe.Code == "42P04") { // already exists
		return "", err
	}
	return WithDatabase(serverURL, name)
}

func DropDatabase(ctx context.Context, serverURL, name string) error {
	c, err := pgx.Connect(ctx, serverURL)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
	return err
}

// Clear empties the ledger. Nothing else may be using the database: entries are
// append-only for everyone, and this is only for resetting a public demo.
func Clear(ctx context.Context, dsn string) error {
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "TRUNCATE accounts, ledger_tx, entries, payments, inbox, payouts, provider.events, bank.transfers")
	return err
}

// Open connects a pool. It does not touch the schema; see Migrate.
func Open(ctx context.Context, dsn string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(7290001)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
}
