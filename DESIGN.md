# P2 — Offline-first POS ledger: design

## 1. The hard core (named before any code)

1. **Exactly-once effects on at-least-once delivery.** Terminals re-send, shuffle and delay events by up to 48 h.
   A stable `event_id` plus a unique index in the event log is the only dedup mechanism. An event's effects are applied
   in the *same transaction* that inserts it into the log, so "in the log" and "applied" can never disagree.
2. **Determinism.** Read models must be a pure function of the log, so a rebuild gives the same SHA-256.
   Some effects depend on order (is the day already closed? has the referenced sale arrived yet?). So the log has a
   total order (`seq`), and the projector is the *only* code that changes read models, in both live ingest and rebuild.
3. **Bounded offline gift-card overspend** with a hard limit that holds however many stores are offline.
4. **Convergent loyalty balances** whatever the arrival order.
5. **Closed days never change.** Late events become linked adjustments in the next open day.

## 2. Components

```
 terminals (offline buffer) ──batch──►  api-1 ┐                      ┌─► events_log (append-only, seq, unique event_id)
 harness / admin / online tills ─────►  api-2 ┘── one tx per batch ──┤
                                         │  (global advisory lock)   └─► projector ─► read models (rebuildable)
                                         └─ closer loop (02:00 local, idempotent close events)       sales, parked, store_day_totals,
                                                                                                    adjustments, giftcards, leases,
                                                         Postgres 16 (single source of truth)        loyalty_counters, flags
```

Two stateless FastAPI replicas share one Postgres. Online gift-card APIs, lease grants and day closes are not special
cases: each is a decision taken under the lock and then *written to the log as an event*. Replay therefore never
re-decides anything. It re-applies recorded outcomes.

## 3. Data model (all money is integer minor units, `BIGINT`)

* `events_log(seq BIGSERIAL PK, event_id UNIQUE, type, store_id, occurred_at, payload JSONB, payload_sha, received_at)`:
  the source of truth. `received_at` is diagnostic only and never read by the projector.
* `event_conflicts`: the same `event_id` arrived with a different payload. It is recorded, not applied (the first one wins).
* Read models (truncated and replayed by `POST /admin/rebuild`):
  `sales(sale_id, store, business_date, amount, voided, returned)`, `parked(seq, event_id, ref_sale_id)`,
  `store_day_totals(store, business_date, sales, returns, voids, adjustments_in, net, event_count, closed, closed_seq)`,
  `adjustments(cause_event_id, store, origin_date, target_date, amount)`, `giftcards`, `giftcard_leases`,
  `giftcard_flags`, `loyalty_counters(account, store, earned, burned)`, `loyalty_flags`, `anomalies`.
  No read model holds `now()` or a serial id, so a rebuild reproduces it byte-for-byte.

**Business date** = local date of `occurred_at − 2 h` in `BUSINESS_TZ` (default Asia/Kolkata). So 01:59 Tuesday
belongs to Monday, and Monday closes at 02:00 Tuesday.

## 4. Consistency model

* **Ingest transaction:** `pg_advisory_xact_lock(LEDGER)`, then for each event:
  `INSERT … ON CONFLICT (event_id) DO NOTHING RETURNING seq`. Only a freshly inserted row is projected, inside the
  same transaction. A crash before commit loses both the row and its effects, and the terminal's retry is clean. A
  replay after commit is a no-op. That is exactly-once *effect*.
* **Why one global lock:** returns can cross stores (sale in store A, return in store B), and closes must be ordered
  against ingest. With one writer at a time, `seq` order equals commit order equals apply order, so replay by `seq` is
  identical to what happened live. Reads are MVCC snapshots and never wait. One batch is one transaction, so a reader
  sees all of a batch or none of it. The measured throughput is in README; sharding by store is the next step (§7).
* **Order independence inside a day:** sale `+a` to its day, void `−sale.a` to the *sale's* day, return `−r` to the
  *return's* day. These are plain sums, so they commute. A return or void whose sale is missing is parked and applied
  when the sale arrives.
* **Day close** is a log event (`close:{store}:{date}`, idempotent id). After it, any effect whose origin day is closed
  is booked as an adjustment into the first later day of that store that is still open, with a link to the origin day.

## 5. Gift cards: provable overspend bound `H`

Per card: `B = funded − redeemed_online − redeemed_offline` and `R = Σ(unspent part of active leases)`.
A terminal may redeem offline **only against a lease** it obtained while online (card × store, at most `L` per lease).

| operation | rule enforced under the lock | effect on `B − R` |
|---|---|---|
| grant lease `g` | `g ≤ min(L, B + H − R)` | stays `≥ −H` |
| online redeem `a` | `a ≤ B − R` (exact) | stays `≥ 0` |
| offline redeem `s ≤ lease remaining` | (terminal rule) | unchanged (B −s, R −s) |
| release lease | — | increases |

Invariant: `B − R ≥ −H`, and since `R ≥ 0`, overspend `= max(0, −B) ≤ H`. Example: B=3000, L=2500, H=2000. Stores X and
Y each get 2500. Both spend it, so overspend = 2000 = H, flagged on upload. A third store is refused a lease.
`H = 0` gives zero overspend but more refusals at the till. Raising `H` trades fraud exposure for less customer friction.
A redemption beyond its lease (a rogue or buggy terminal, or one uploading after release) is still booked, because the
money is already gone. It is flagged `lease_violation`, and the bound is stated only for terminals that follow the protocol.

## 6. Loyalty

A PN-counter per `(account, store)`: earned and burned are grow-only sums, and balance = Σearned − Σburned. Addition
commutes and dedup is by `event_id`, so every arrival order converges. **Negative balance policy:** a balance
`< 0` is allowed (the points were already given offline). The account becomes `in_debt`, a `loyalty_flags` row
records the event that caused it, the next earns pay the debt off first, and `burn_allowed=false` is returned to
terminals until the balance is ≥ 0.

## 7. Failure modes

| failure | handling |
|---|---|
| duplicate / retried batch | unique `event_id`, so the event is reported `duplicate` with no effect |
| same id, different payload | `conflict` row, first write wins, visible via `/conflicts` |
| replica killed mid-batch | the transaction rolls back and the terminal retries, so nothing is half-applied |
| return/void before sale | parked; resolved in `seq` order when the sale arrives; `/parked` lists the rest |
| event for a closed day | adjustment in the next open day, `adjustments.origin_date` links it |
| both replicas run the closer | the close `event_id` is deterministic, so the second close is a duplicate |
| read model corrupted / schema change | `POST /admin/rebuild` replays the log; the hash is compared before and after |
| lease never released (store lost) | `POST /giftcards/leases/{id}/release` by ops; the bound still holds meanwhile |

## 8. Deliberately left out

Per-store timezones (one `BUSINESS_TZ`), auth, snapshots for 10 M-event rebuilds (Level 3), sharding the writer
lock by store, line-item level detail (events carry totals), lease expiry timers (release is explicit so a late
upload cannot break the bound), and a terminal SDK (the harness plays the terminal role).
