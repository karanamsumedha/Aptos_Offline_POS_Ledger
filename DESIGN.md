> This is the Markdown copy of the design document. The formatted version is `DESIGN.pdf` (and `DESIGN.docx`).

# Offline-First POS Ledger

POS terminals in a retail chain may lose their internet connection but
still need to handle sales, returns and other transactions, and upload
them later: more than once, in a different order, or after the business
day has closed. I designed the system around a central event ledger that
first records each event, then updates the read models from it.

Assumptions: every terminal event has a unique, stable event_id that is
reused on retry; events can arrive up to 48 hours late; all stores use
one business timezone (Asia/Kolkata); money is stored as integer minor
units, never floats; and a terminal takes a gift-card lease before going
offline and redeems only within it.

**Proposed Architecture:**

![Architecture](docs/architecture.png)

Two stateless FastAPI replicas share one PostgreSQL database, so either
can serve any request. Terminals upload batches; each event is validated
and appended to the event log.

The projector is code inside each replica, not a separate service: it
updates the read models in the same transaction as the insert. Keeping
the log separate means any read model can be rebuilt by replaying it.

**Data Model and Event Storage:**

events_log is the source of truth: every incoming transaction is stored
once with its event ID, type, store, timestamp, payload and a sequence
number (seq). The other tables in the diagram are read models rebuilt
from it; event_conflicts and online_declines record rejected requests.

**Handling Duplicate and Out-of-Order Events:**

Duplicate events: terminals retry uploads, so the same transaction can
arrive several times. A unique constraint on event_id means a repeat is
not inserted or applied again. The same ID with a different payload is a
conflict: recorded, not applied; the first event wins.

Out-of-order returns and voids: one that arrives before its sale is
parked, not dropped, and processed when the sale arrives.

**Consistency and Transaction Processing:**

Inserting an event and processing it happen in one database transaction.
For each batch the system takes a PostgreSQL advisory lock and processes
events in sequence; only newly inserted events reach the projector. If
anything fails before the commit, both roll back and the terminal
retries.

I used one global advisory lock because returns can refer to sales from
another store, and day-close operations must be ordered with incoming
events. Seq order then equals apply order, so rebuilds are
deterministic; the cost is one writer at a time.

**Business Day Closing and Late Adjustments:**

A closed day's totals must never change. The business date is the event
time in Asia/Kolkata minus two hours (01:59 belongs to the previous
day). At 02:00 a closer records a close event per store, with an ID
fixed per store and date.

If a transaction arrives after its original day is closed, its effect is
recorded as an adjustment in the next open business day, with a
reference to the original date. A void cancels the sale, so it belongs
to the sale's day; a return is money leaving the till, so it belongs to
the return's own day.

**Gift-Card Overspend Protection:**

Offline stores could each spend a card's full balance. I used leases:
before going offline, a terminal reserves an amount for its store and
may redeem offline only within it. With B = card balance, R = unspent
leased amount, L = maximum lease and H = maximum allowed overspend, the
server enforces:

- Lease grant g only if g ≤ min(L, B + H − R); online redemption a only
  if a ≤ B − R (exact).

- An offline spend inside a lease lowers B and R by the same amount, and
  a release only raises B − R. So B − R ≥ −H always holds; since R
  cannot be negative, overspend = max(0, −B) ≤ H.

Example: balance 3000, L = 2500, H = 2000. Two stores each receive a
2500 lease and spend it all offline: 5000 − 3000 = 2000, exactly the
limit, and the card is flagged on upload; a third store is refused a
lease. A redemption outside a lease is still recorded but flagged as a
lease violation: the guarantee assumes terminals follow the lease
protocol.

**Loyalty Point Consistency:**

For loyalty points I used a PN-counter: instead of one balance updated
by every transaction, I keep separate earned and burned counters for
each account and store, and balance = Σ earned − Σ burned. Because the
counters only add, the final balance is the same whatever order events
arrive in.

A negative balance is allowed (points were already redeemed offline):
the account is marked in_debt, new points clear the debt first, and
redemptions are blocked until it is non-negative.

**Failure Handling:**

Duplicates, conflicts, early returns and late events are handled as
described above. If an API replica crashes during processing, the
transaction rolls back and the terminal retries on either replica. If
both replicas try to close the same day, the fixed close event ID makes
the second a duplicate. If a read model is corrupted, it is rebuilt by
replaying the event log. If a gift-card lease is never released,
operations can release it.

**What Was Deliberately Left Out:**

Per-store locks (the single global lock allows one writer at a time),
per-store timezones, snapshots for fast rebuilds of very large logs,
authentication and authorization, and monitoring metrics such as upload
delay, parked events and overspend exposure.
