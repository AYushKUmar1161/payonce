// Package api is the public HTTP surface: provider webhooks and merchant payouts.
package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ayushkumar1161/payonce/internal/ledger"
)

const maxBody = 64 << 10

type API struct {
	DB            *pgxpool.Pool
	WebhookSecret string
	APIKey        string
}

func (a *API) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /webhooks/provider", a.webhook)
	mux.HandleFunc("POST /v1/payouts", a.authed(a.createPayout))
	mux.HandleFunc("GET /v1/payouts/{id}", a.authed(a.getPayout))
	mux.HandleFunc("GET /v1/merchants/{id}/balance", a.authed(a.balance))
}

func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func Fail(w http.ResponseWriter, status int, msg string) {
	JSON(w, status, map[string]string{"error": msg})
}

func internal(w http.ResponseWriter, err error) {
	if !errors.Is(err, context.Canceled) { // the caller hung up; nothing to report
		log.Printf("api: %v", err)
	}
	Fail(w, http.StatusInternalServerError, "internal error")
}

// webhook stores the event and answers. It does no accounting: 200 means "this
// is on disk and will be handled", and it is sent only after the commit. If we
// die before that, the provider sees a failure and delivers again.
func (a *API) webhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		Fail(w, http.StatusRequestEntityTooLarge, "body too large")
		return
	}
	if err := Verify(a.WebhookSecret, r.Header.Get(SignatureHeader), time.Now(), body); err != nil {
		Fail(w, http.StatusUnauthorized, err.Error())
		return
	}
	var e ledger.Event
	if err := json.Unmarshal(body, &e); err != nil {
		Fail(w, http.StatusBadRequest, "body is not valid JSON")
		return
	}
	if err := e.Validate(); err != nil {
		Fail(w, http.StatusBadRequest, err.Error())
		return
	}
	hash := sha256.Sum256(body)
	var same bool
	var deliveries int
	err = a.DB.QueryRow(r.Context(), `
		INSERT INTO inbox (event_id, kind, business_key, payment_id, merchant_id, amount, body_hash)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (event_id) DO UPDATE SET
			deliveries = inbox.deliveries + (inbox.body_hash = excluded.body_hash)::int,
			conflicts  = inbox.conflicts + (inbox.body_hash <> excluded.body_hash)::int
		RETURNING body_hash = $7, deliveries`,
		e.ID, e.Kind, e.BusinessKey(), e.PaymentID, e.MerchantID, e.Amount, hash[:]).Scan(&same, &deliveries)
	if err != nil {
		internal(w, err)
		return
	}
	if !same {
		Fail(w, http.StatusConflict, "this event id was already used with a different body")
		return
	}
	JSON(w, http.StatusOK, map[string]any{"received": true, "duplicate": deliveries > 1})
}

func (a *API) authed(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(key), []byte(a.APIKey)) != 1 {
			Fail(w, http.StatusUnauthorized, "missing or wrong API key")
			return
		}
		next(w, r)
	}
}

func (a *API) createPayout(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 200 {
		Fail(w, http.StatusBadRequest, "Idempotency-Key header is required (up to 200 characters)")
		return
	}
	var in struct {
		MerchantID string `json:"merchant_id"`
		Amount     int64  `json:"amount"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&in); err != nil {
		Fail(w, http.StatusBadRequest, "body is not valid JSON")
		return
	}
	if in.MerchantID == "" || in.Amount <= 0 || in.Amount > ledger.MaxAmount {
		Fail(w, http.StatusBadRequest, "merchant_id and a positive amount are required")
		return
	}
	var p ledger.Payout
	var created bool
	err := pgx.BeginFunc(r.Context(), a.DB, func(tx pgx.Tx) (err error) {
		p, created, err = ledger.RequestPayout(r.Context(), tx, "po_"+strings.ToLower(rand.Text()), in.MerchantID, key, in.Amount)
		return err
	})
	switch {
	case errors.Is(err, ledger.ErrInsufficient), errors.Is(err, ledger.ErrKeyReused):
		Fail(w, http.StatusUnprocessableEntity, err.Error())
	case err != nil:
		internal(w, err)
	case created:
		JSON(w, http.StatusCreated, p)
	default:
		JSON(w, http.StatusOK, p)
	}
}

func (a *API) getPayout(w http.ResponseWriter, r *http.Request) {
	var p ledger.Payout
	err := a.DB.QueryRow(r.Context(), "SELECT id, merchant_id, amount, status FROM payouts WHERE id = $1", r.PathValue("id")).
		Scan(&p.ID, &p.MerchantID, &p.Amount, &p.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		Fail(w, http.StatusNotFound, "no such payout")
		return
	}
	if err != nil {
		internal(w, err)
		return
	}
	JSON(w, http.StatusOK, p)
}

func (a *API) balance(w http.ResponseWriter, r *http.Request) {
	var b int64
	err := a.DB.QueryRow(r.Context(), "SELECT balance FROM accounts WHERE id = $1", ledger.MerchantAccount(r.PathValue("id"))).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		Fail(w, http.StatusNotFound, "no such merchant")
		return
	}
	if err != nil {
		internal(w, err)
		return
	}
	JSON(w, http.StatusOK, map[string]any{"merchant_id": r.PathValue("id"), "balance": b, "currency": "INR"})
}
