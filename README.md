# P2: Offline-first POS ledger with gift-card protection

A central ledger for terminals that go offline and later upload duplicated, shuffled or late events.
It gives exactly-once effects, correct store-day totals with day close and linked adjustments, a provable
hard limit on offline gift-card overspend, loyalty balances that converge, and read models that rebuild
to an identical SHA-256.

* **Design:** [`DESIGN.md`](DESIGN.md) (hard core, consistency model, overspend proof, failure modes, what was left out)
* **Stack:** Python 3.12, FastAPI, Postgres 16, psycopg 3. Two stateless API replicas share one database.

## Run it

```bash
docker compose up --build -d                 # postgres + api-1 (:8001) + api-2 (:8002)
docker compose run --rm tests                # 28 pytest tests against the compose Postgres
docker compose run --rm harness              # 100k-event harness against both replicas -> PASS/FAIL
```

The harness report is written to `harness/out/report.json`. To run without Docker, start Postgres yourself and run:

```bash
pip install -r requirements-dev.txt
export DATABASE_URL=postgresql://postgres@127.0.0.1:5432/ledger TEST_DATABASE_URL=postgresql://postgres@127.0.0.1:5432/ledger_test
uvicorn app.main:app --port 8001 & uvicorn app.main:app --port 8002 &
python -m pytest -q
python -m harness.run --urls http://localhost:8001,http://localhost:8002
```

Re-running the harness needs an empty database: `docker compose down -v`.

## Layout

```
app/        service code: events.py (validation), ledger.py (write path + decisions),
            projector.py (the only code that changes read models), main.py (HTTP), schema.sql
tests/      tests aimed at the hard core (dedup, ordering, orphans, day close, gift-card bound, rebuild)
harness/    generator.py (world), run.py (load + timeline + checks), checker.py (independent model)
```

## API

| method & path | purpose |
|---|---|
| `POST /events/batch` `{"events":[…]}` | terminal upload. Per-event status: `applied`, `parked`, `duplicate`, `conflict` or `invalid` |
| `GET /totals?store_id=&business_date=` | store-day totals (`sales, returns, voids, adjustments_in, net, closed`) |
| `GET /stores/{id}/days/{date}` | one day, with adjustments booked into it and late events booked elsewhere |
| `GET /totals/hash` | SHA-256 of the totals table and of all read models |
| `POST /admin/days/close` `{store_id, business_date}` | close through a date (the closer loop does this at 02:00) |
| `POST /admin/rebuild` | truncate read models, replay the log, return hashes before and after |
| `POST /giftcards` `{card_id, amount}` | issue or top up |
| `POST /giftcards/{id}/leases` `{lease_id, store_id, requested}` | terminal takes an offline allowance before going offline |
| `POST /giftcards/leases/{lease_id}/release` | terminal returns the unspent lease after uploading |
| `POST /giftcards/{id}/redeem` `{redemption_id, amount}` | exact online redemption (201 approved, 409 declined); a retry with the same `redemption_id` returns the original answer, approval or decline |
| `GET /giftcards/{id}`, `GET /giftcards/flags` | balance, overspend, leases; flagged cards |
| `GET /loyalty/{account}` | balance, `in_debt` status, `burn_allowed`, per-store counters |
| `GET /parked`, `/conflicts`, `/anomalies` | operational views |

Events are JSON objects. All money is in integer minor units, and floats are rejected:

```json
{"event_id":"e-101","type":"sale","store_id":"12","terminal_id":"12-T3","occurred_at":"2026-11-23T21:00:00+05:30","amount":1250}
{"event_id":"r-9","type":"return","store_id":"12","occurred_at":"…","sale_ref":"s-55","amount":300}
{"event_id":"v-7","type":"void","store_id":"12","occurred_at":"…","sale_ref":"s-40"}
{"event_id":"g-1","type":"giftcard_redeem","store_id":"X","occurred_at":"…","card_id":"G1","amount":2500,"lease_id":"LX"}
{"event_id":"l-1","type":"loyalty_burn","store_id":"X","occurred_at":"…","account_id":"A1","points":300}
```

## What the harness checks (Definition of Done)

It generates 100,000 unique terminal events across 300 stores and 2,400 terminals over 3 business days, with
12 % duplicates, 3 % orphan returns, 20 store outages (up to 6 h), 2 % stragglers (up to 48 h late), post-voids,
loyalty earns and burns, and 50 conflicting re-sends. It uploads them window by window to **both replicas**
concurrently, closes every store's day at each 02:00 boundary, and reads totals at 50 rps throughout.

| check | how |
|---|---|
| store-day totals exact | compared with `checker.py`, an independent closed-form model that imports no app code |
| closed days never change | snapshot every closed day right after closing, compare at the end |
| no partial batch visible | probe batches add the same amount to `PROBE-A` and `PROBE-B`; the 50 rps reader must always see them equal |
| orphans resolved | `/parked` is empty at the end |
| conflicts rejected | exactly the 50 conflicting ids appear in `/conflicts`, with no effect |
| loyalty converges | every account balance equals Σearn − Σburn |
| gift cards | 40 cards, each redeemed at 2–5 offline stores spending their whole lease, plus concurrent online spends on two replicas: overspend ≤ limit, equals the expected value, and every overspent card is flagged |
| rebuild | `POST /admin/rebuild` gives identical hashes, and totals still match the model afterwards |

**Results on my machine** (local Postgres 16, two uvicorn replicas):

* Docker Desktop on my Windows laptop (`docker compose up`): all 8 harness checks pass at 100k events, ~513 events/s ingest, reads at 50 rps with p95 of 6.6 ms; the expected checksum `dfdba1b9…` is identical to the run on the other machine (same seed), so results are deterministic across machines. `docker compose run --rm tests`: 27 passed.

* 100k run: all 8 checks pass. Ingest took 93 s (~1,200 events/s). Reads ran at 50 rps with p95 of 6 ms. 34 of 40
  cards reached exactly the 2,000 overspend limit and were flagged.
* Chaos run: `kill -9` on api-1 in the middle of ingest, restarted 8 s later, 30k events. All checks pass. The harness
  client fails over to api-2 and retries, just as a terminal would.
* Negative controls: two deliberately broken builds (late events written into closed days, orphan returns dropped)
  both make the harness fail. A third (book voids on the void's day) passes, and that is correct: with on-time
  closes it is an *equivalent mutant*. `tests/test_day_close.py::test_post_void_lands_on_sale_day_when_closer_lags`
  covers the one case where it differs.

## Known limits

* **One writer at a time.** A global advisory lock serialises every write, so `seq` order equals apply order and
  replay is exact. That gives about 1k events/s, enough for this load (a full day for 2,400 terminals uploads in
  minutes), but it is the ceiling.
* One business timezone (`BUSINESS_TZ`) for all stores.
* The overspend bound assumes terminals follow the lease protocol (redeem only within the lease, upload before
  release). Violations are booked and flagged `lease_violation`, but they can exceed `H`.
* A declined online redemption stays declined for that `redemption_id`, even after a top-up; the till must send a new id to try again.
* Rebuild replays row by row (~100k events in under a minute). There are no snapshots yet.
* No authentication or authorisation.

## With another week

1. **Shard the writer lock by store.** Keep the global lock only for cross-store returns, or route those through a
   per-sale-store lock. Throughput then scales with stores.
2. **Snapshots** (Level 3): checkpoint read models every N `seq` values and replay only the tail, for a 10 M-event rebuild.
3. **Per-store timezones**, and lease expiry handled by a reconciliation job rather than a timer, so the bound still holds.
4. Batch-level SQL (`unnest` inserts, a set-based projector for sales) for 10× ingest throughput.
5. Prometheus metrics: ingest lag per store, parked count, overspend exposure per card.
