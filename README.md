# PayOnce

A double-entry payment ledger in Go and Postgres that keeps the books exactly right while its worker processes are killed mid-transaction and its webhooks arrive twice, late and out of order.

**Live demo: https://payonce-89oa.onrender.com** (a free server, so the first visit can take a minute to wake it).

The dashboard lets you try to break it: raise the crash rate, kill every worker, duplicate and shuffle the deliveries, and watch an independent audit recompute the books.

![The dashboard during a crash run: 55 worker processes lost, and debits minus credits still at zero](docs/dashboard.jpg)

## Run it

You need Go 1.25 or newer. Nothing else: the first run downloads a private Postgres into `~/.payonce`.

```
go run ./cmd/payonce serve
```

Open http://localhost:8090, start the traffic, and kill some workers. Add `-fresh` to begin with an empty ledger.

With Docker: `docker compose up --build`. With your own Postgres: set `DATABASE_URL`.

## Host a public demo

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/AYushKUmar1161/payonce)

`Dockerfile.demo` puts PayOnce and a throwaway Postgres in one container, so it runs on any host that accepts a Dockerfile. It starts `serve -demo`, which is meant for strangers: the controls are capped to what a free server keeps up with and spaced out, forgotten traffic stops after three minutes, the ledger starts again when it fills up, and the API secrets are random unless you set them.

## The proof

```
go run ./cmd/payonce torture -payments 10000 -crash 0.01
```

One run on a 16-thread Windows laptop, with 4 worker processes and Postgres on the same machine:

| | |
|---|---|
| Events posted | 20,973 (451 per second) |
| Webhook deliveries | 30,078, of which 9,105 were duplicates |
| Events that arrived before their capture | 5,434 |
| Worker processes lost | 240 |
| Audits during the run | 166, all passed |
| Provider total minus ledger total | **0 paise** |

With crashes off, a 5,000-payment run posted 724 events per second.

The crashes are real. Workers are separate operating system processes, and a crash is an immediate exit with no cleanup, at one of six chosen points such as "one side of a double entry written" or "after the bank paid, before recording it". The dashboard's kill buttons terminate the process from outside.

## How it works

```
provider ──webhook──> API ──> inbox ──> workers ──> ledger
                                          │
merchant ──payout───> API ──> payouts ────┴──────> bank
```

**Accept first, think later.** The webhook handler checks the HMAC signature, stores the event and answers 200 only after the commit. If it dies earlier, the provider delivers again.

**One transaction per event.** A worker claims an event with `FOR UPDATE SKIP LOCKED`, writes the ledger entries and marks the event done in the same transaction. A crash undoes all of it and frees the claim.

**Three layers against double posting.**
1. The event id is unique, which stops repeated deliveries.
2. The *business key* (`capture:pay_1`) is unique, which stops the same fact arriving under a new event id.
3. The same id with a different body is refused.

**Order does not matter.** A refund that arrives before its capture is parked, and the capture wakes it. Both take an advisory lock on the payment. Without it, a refund could miss a capture that is just committing, park itself after the wake-up call, and wait for ever.

**Paying the bank is the hard part.** The bank is not in our database, so no transaction covers both. A worker takes a lease on the payout, calls the bank with the payout id as idempotency key, then records the answer. If it dies after the bank paid, the lease runs out and the call is repeated with the same key, so the bank returns the first transfer. A timeout is treated as "unknown", never as "failed".

**Payouts cannot overdraw.** The merchant's balance row is locked while it is checked. In the tests, 40 simultaneous requests compete for money that covers nine, and exactly nine succeed.

**The database enforces the rules too.** A deferred trigger rejects any transaction whose entries do not sum to zero, and entries cannot be updated or deleted. Money is whole paise in a `bigint`.

**No hot row.** Every posting touches the provider and fee accounts. Keeping a running balance on them would make all workers queue for one row, so only merchant balances are stored. The rest are summed from entries.

## The audit

`internal/audit` shares no code with the posting logic. From a single database snapshot it checks that:

- every transaction balances;
- merchant balances match their entries;
- every provider posting matches the provider's own records;
- every finished payout matches one bank transfer;
- the bank never moved money without a payout.

A test corrupts the books in five ways and confirms that the audit reports each one.

## Tests

`go test ./...` takes about 90 seconds and runs against a real Postgres with real worker processes. It covers a crash at each of the six points, all 24 arrival orders of one payment's events, concurrent payouts, idempotency keys, forged and conflicting webhooks, and attempts to write bad entries directly.

## API

| Request | Purpose |
|---|---|
| `POST /webhooks/provider` | Receive an event. Needs `PayOnce-Signature: t=<unix>,v1=<hmac>` |
| `POST /v1/payouts` | Request a payout. Needs `Idempotency-Key` |
| `GET /v1/payouts/{id}` | Read a payout |
| `GET /v1/merchants/{id}/balance` | Read a balance |

`/v1` requests need `Authorization: Bearer <PAYONCE_API_KEY>`. Set `PAYONCE_API_KEY` and `PAYONCE_WEBHOOK_SECRET` yourself; the defaults are for development only.

## Limits

- The provider and the bank are simulators. This is a demonstration, not something to put real money through.
- The payout guarantee depends on the bank honouring idempotency keys, as it does for anyone.
- The dashboard controls have no login. Keep them on localhost, or use `-demo`.
- The tests kill workers, not Postgres or the API process. Surviving those rests on Postgres durability and provider retries.
- An event whose content reliably crashed a worker would be retried for ever. Ordinary errors stop after 12 tries.
- A merchant can withdraw money before it is settled, and a refund after a payout can leave a negative balance.
- INR only, one Postgres, no sharding.
- The private Postgres stops with the process that started it, so do not run `serve` and `torture` together without `DATABASE_URL`.
