# Mkoba

A wallet backend in Go: accounts, deposits and transfers on a double-entry
ledger in Postgres, with every transfer published to Kafka through a
transactional outbox, and one OpenTelemetry trace following it the whole way.

**Live demo:** https://mkoba.elkardev.co.ke (open accounts, move money, and
follow each request's trace in Jaeger at `/traces`. Wiped nightly.)

![architecture](docs/architecture.png)

## The problems it solves

**Money must never be created or lost.** Every transfer writes two ledger
entries, one negative and one positive, in the same transaction as the
balance changes. Deposits come out of a treasury account, so the sum of every
balance in the system is always exactly zero. `GET /v1/audit` checks that, plus
that every account's balance equals the sum of its entries.

**Two transfers at the same moment.** Both accounts are locked with
`SELECT ... FOR UPDATE`, always in the same order (by id). Two transfers going
A→B and B→A at once can't deadlock. A `CHECK` constraint backs up the
"no negative balance" rule at the database level.

**Clients retry.** A phone on a bad network sends the same transfer twice.
Every request that moves money needs an `Idempotency-Key`. A retry gets the
original transfer back (`200`, `Idempotent-Replayed: true`) and nothing moves
again. The same key with a different body is rejected with `409`. If twenty
copies of a request arrive at the same instant, a unique index makes exactly
one of them win.

**"Saved but never published", or "published but rolled back".** The event
is written to an `outbox` table in the same transaction as the money. A
separate relay ships it to Kafka afterwards. It wakes on Postgres `NOTIFY`
and polls as a fallback, takes batches with `FOR UPDATE SKIP LOCKED` (so more
than one relay can run), and only marks rows sent after Kafka has
acknowledged them.

**Kafka delivers at least once.** The projector (which builds each account's
activity feed and daily totals) records every event id it has applied, in the
same transaction as the change. A redelivered event is skipped. Offsets are
committed only after the database commit, and a failed event is retried in
place rather than skipped.

**Following one request across three services.** The API's trace context is
saved in the outbox row, the relay puts it into the Kafka message headers, and
the projector picks it up. In Jaeger a transfer shows as one trace:

![trace](docs/trace.png)

## Tested, not just claimed

Unit and integration tests run against a real Postgres (`go test -race`):

- a transfer moves the money, writes both entries and one outbox row
- insufficient funds, zero or negative amounts, same account, unknown account,
  mixed currencies are all rejected and leave nothing behind
- a retried request replays; a reused key with a different body is refused
- 20 identical requests at once → exactly one transfer
- 200 transfers in opposite directions between two accounts at once → no
  deadlocks, balances back where they started
- 400 random concurrent transfers, many overdrawing → nobody negative, no money
  created or lost
- the projector applies a duplicate event once

The load test (`docker compose run --rm loadtest`) creates 20 accounts, sends
3,000 random transfers from 32 clients with 10% of them sent twice, waits for
the async side to catch up, then audits the books. On my laptop under Docker
Desktop:

![load test](docs/loadtest.png)

CI also runs it with the relay and the projector killed (`SIGKILL`) in the
middle. They restart, the backlog drains, duplicates are skipped, and the
audit still passes ([output](docs/chaos.txt)). That run found a real bug: on
restart the relay crashed because the Kafka topic already existed. It's fixed.

## Run it

```bash
docker compose up -d --build
docker compose run --rm loadtest          # optional
open http://localhost:16686               # Jaeger
```

```bash
# make two accounts
A=$(curl -s -XPOST localhost:8080/v1/accounts -d '{"owner":"Wanjiku"}' | jq -r .id)
B=$(curl -s -XPOST localhost:8080/v1/accounts -d '{"owner":"Otieno"}'  | jq -r .id)

# KES 2,500.00 in (amounts are in cents)
curl -XPOST localhost:8080/v1/deposits -H 'Idempotency-Key: dep-1' \
  -d "{\"account_id\":\"$A\",\"amount\":250000}"

# send KES 750.00; run it twice and the second one is a replay
curl -i -XPOST localhost:8080/v1/transfers -H 'Idempotency-Key: tr-1' \
  -d "{\"from_account\":\"$A\",\"to_account\":\"$B\",\"amount\":75000}"

curl localhost:8080/v1/accounts/$B/activity    # built from Kafka by the projector
curl localhost:8080/v1/audit
```

## API

| | |
|---|---|
| `POST /v1/accounts` | `{owner, currency}`, currency defaults to KES |
| `GET /v1/accounts/{id}` | balance |
| `GET /v1/accounts/{id}/entries` | ledger entries, newest first |
| `GET /v1/accounts/{id}/activity` | read model from the projector |
| `POST /v1/deposits` | `{account_id, amount}` + `Idempotency-Key` |
| `POST /v1/transfers` | `{from_account, to_account, amount}` + `Idempotency-Key` |
| `GET /v1/audit` | the books: must all be zero |
| `/healthz` `/readyz` `/metrics` | for Kubernetes and Prometheus |

Errors are `application/problem+json` (RFC 9457). There is no authentication;
this is a demo of the money-handling part, not of login.

## Metrics

`mkoba_transfers_total{kind,result}`, `mkoba_transfer_duration_seconds`,
`mkoba_outbox_pending`, `mkoba_outbox_oldest_pending_seconds`,
`mkoba_relay_published_total`, `mkoba_projector_events_total{outcome}`.
An alert on the oldest pending outbox row catches a stuck relay before anyone
notices missing activity.

## Layout

```
cmd/mkoba            one binary: migrate | api | relay | projector | loadtest
internal/db          pool + embedded SQL migrations (advisory-locked)
internal/ledger      accounts, transfers, idempotency, audit
internal/api         HTTP handlers
internal/relay       outbox → Kafka
internal/projector   Kafka → read model
internal/telemetry   OpenTelemetry setup, context through outbox and Kafka
internal/loadtest    the load test
```

The image is a static binary on distroless, running as non-root.
