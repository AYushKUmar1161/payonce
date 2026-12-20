package sim

import (
	"encoding/json"
	"hash/fnv"
	"math/rand/v2"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ayushkumar1161/payonce/internal/api"
)

// Bank imitates a bank's transfer API. It honours idempotency keys, and it is
// unreliable on purpose: some answers are lost after the money has moved, which
// is the failure that makes careless clients pay twice.
func Bank(db *pgxpool.Pool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /transfers", func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		var in struct {
			Amount int64 `json:"amount"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || key == "" || in.Amount <= 0 {
			api.Fail(w, http.StatusBadRequest, "bad transfer")
			return
		}
		outcome := "paid"
		h := fnv.New32a()
		h.Write([]byte(key))
		if h.Sum32()%20 == 0 {
			outcome = "declined"
		}
		err := db.QueryRow(r.Context(), `
			INSERT INTO bank.transfers (idempotency_key, amount, outcome) VALUES ($1, $2, $3)
			ON CONFLICT (idempotency_key) DO UPDATE SET requests = bank.transfers.requests + 1
			RETURNING outcome`, key, in.Amount, outcome).Scan(&outcome)
		if err != nil {
			api.Fail(w, http.StatusInternalServerError, "bank error")
			return
		}
		if rand.IntN(10) == 0 {
			api.Fail(w, http.StatusGatewayTimeout, "timed out") // after the transfer happened
			return
		}
		api.JSON(w, http.StatusOK, map[string]string{"outcome": outcome})
	})
	return mux
}
