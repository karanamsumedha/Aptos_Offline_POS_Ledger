"""Write path. Every write transaction:
  1. takes the single ledger lock (so seq order == commit order == apply order),
  2. appends to events_log with ON CONFLICT (event_id) DO NOTHING,
  3. projects only rows it actually inserted, in the same transaction.
"""
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from psycopg.types.json import Jsonb

from app import config, projector
from app.business_day import business_date
from app.events import InvalidEvent, normalize_terminal_event, payload_sha


def _lock(cur):
    """Take the single ledger lock for this transaction. Released automatically at commit or rollback."""
    cur.execute("SELECT pg_advisory_xact_lock(%s)", (config.LEDGER_LOCK_KEY,))


def append_and_apply(cur, ev: dict) -> tuple[str, int | None]:
    """Returns (status, seq). status in applied | parked | duplicate | conflict."""
    sha = payload_sha(ev)
    cur.execute(
        """INSERT INTO events_log (event_id, type, store_id, occurred_at, payload, payload_sha)
           VALUES (%s, %s, %s, %s, %s, %s)
           ON CONFLICT (event_id) DO NOTHING RETURNING seq""",
        (ev["event_id"], ev["type"], ev.get("store_id"), ev.get("occurred_at"), Jsonb(ev), sha),
    )
    row = cur.fetchone()
    if row:
        return projector.apply(cur, row[0], ev), row[0]
    cur.execute("SELECT payload_sha, seq FROM events_log WHERE event_id = %s", (ev["event_id"],))
    existing_sha, seq = cur.fetchone()
    if existing_sha == sha:
        return "duplicate", seq
    cur.execute(
        """INSERT INTO event_conflicts (event_id, payload_sha, payload) VALUES (%s, %s, %s)
           ON CONFLICT DO NOTHING""",
        (ev["event_id"], sha, Jsonb(ev)),
    )
    return "conflict", seq


# ---------------------------------------------------------------- terminal batches

def ingest_batch(pool, raw_events: list) -> dict:
    """Validate a terminal batch, then append and apply the valid events in ONE transaction, so readers see all of it or none."""
    results, valid = [], []
    for raw in raw_events:
        try:
            valid.append(normalize_terminal_event(raw))
            results.append(None)
        except InvalidEvent as e:
            eid = raw.get("event_id") if isinstance(raw, dict) else None
            results.append({"event_id": eid, "status": "invalid", "error": str(e)})
    statuses = iter([])
    if valid:
        with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            _lock(cur)
            statuses = iter([append_and_apply(cur, ev)[0] for ev in valid])
    vi = iter(valid)
    for i, r in enumerate(results):
        if r is None:
            ev = next(vi)
            results[i] = {"event_id": ev["event_id"], "status": next(statuses)}
    summary: dict = {}
    for r in results:
        summary[r["status"]] = summary.get(r["status"], 0) + 1
    return {"results": results, "summary": summary}


# ---------------------------------------------------------------- day close

def close_day(pool, store_id: str, through: date) -> str:
    """Close one store through a date by logging a day_close event with a deterministic id."""
    ev = {
        "event_id": f"close:{store_id}:{through.isoformat()}",
        "type": "day_close",
        "store_id": store_id,
        "business_date": through.isoformat(),
    }
    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        _lock(cur)
        return append_and_apply(cur, ev)[0]


def close_due(pool, now: datetime | None = None) -> int:
    """Close every store's days that ended (02:00 local passed). Safe on both replicas: ids are deterministic."""
    now = now or datetime.now(timezone.utc)
    through = business_date(now) - timedelta(days=1)
    closed = 0
    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        _lock(cur)
        cur.execute(
            """SELECT DISTINCT t.store_id FROM store_day_totals t
               LEFT JOIN store_close_watermark w ON w.store_id = t.store_id
               WHERE t.business_date <= %s AND (w.closed_through IS NULL OR w.closed_through < %s)""",
            (through, through),
        )
        for (store_id,) in cur.fetchall():
            ev = {"event_id": f"close:{store_id}:{through.isoformat()}", "type": "day_close",
                  "store_id": store_id, "business_date": through.isoformat()}
            if append_and_apply(cur, ev)[0] == "applied":
                closed += 1
    return closed


# ---------------------------------------------------------------- gift cards (online decisions)

@dataclass
class Decision:
    ok: bool
    status: str
    amount: int = 0
    detail: str = ""


def _card_state(cur, card_id):
    """(balance B, reserved-by-leases R) for a card, or None if the card does not exist."""
    cur.execute(
        "SELECT funded - redeemed_online - redeemed_offline, reserved FROM giftcards WHERE card_id = %s",
        (card_id,),
    )
    return cur.fetchone()


def issue_card(pool, card_id: str, amount: int, issue_id: str | None = None) -> Decision:
    """Issue a card (or top it up with a new issue_id). Logged as an event like everything else."""
    ev = {"event_id": f"issue:{issue_id or card_id}", "type": "giftcard_issue", "card_id": card_id, "amount": amount}
    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        _lock(cur)
        status, _ = append_and_apply(cur, ev)
    return Decision(status in ("applied", "duplicate"), status, amount)


def redeem_online(pool, card_id: str, redemption_id: str, amount: int, store_id: str | None) -> Decision:
    """Exact online redemption: approve only if amount <= B - R. Retries with the same redemption_id get the same answer."""
    eid = f"online:{redemption_id}"
    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        _lock(cur)
        cur.execute("SELECT payload FROM events_log WHERE event_id = %s", (eid,))
        prior = cur.fetchone()
        if prior:   # idempotent replay: return the original approval
            return Decision(True, "duplicate", prior[0]["amount"])
        cur.execute("SELECT status, detail FROM online_declines WHERE redemption_id = %s", (redemption_id,))
        declined = cur.fetchone()
        if declined:   # idempotent replay of a decline: same answer, even if the balance has changed since
            return Decision(False, declined[0], 0, declined[1])
        state = _card_state(cur, card_id)
        if state is None:
            return Decision(False, "unknown_card")
        balance, reserved = state
        available = balance - reserved          # leased money belongs to offline stores
        if amount > available:
            detail = f"available={available}"
            cur.execute(
                """INSERT INTO online_declines (redemption_id, card_id, amount, status, detail)
                   VALUES (%s, %s, %s, 'insufficient_funds', %s)""",
                (redemption_id, card_id, amount, detail),
            )
            return Decision(False, "insufficient_funds", 0, detail)
        ev = {"event_id": eid, "type": "giftcard_redeem_online", "card_id": card_id,
              "amount": amount, "store_id": store_id}
        append_and_apply(cur, ev)
        return Decision(True, "approved", amount)


def grant_lease(pool, card_id: str, lease_id: str, store_id: str, requested: int) -> Decision:
    """Give an offline store a slice of the card: at most min(L, B + H - R), which keeps B - R >= -H (the overspend proof)."""
    eid = f"lease:{lease_id}"
    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        _lock(cur)
        cur.execute("SELECT payload FROM events_log WHERE event_id = %s", (eid,))
        prior = cur.fetchone()
        if prior:
            return Decision(True, "duplicate", prior[0]["amount"])
        state = _card_state(cur, card_id)
        if state is None:
            return Decision(False, "unknown_card")
        balance, reserved = state
        headroom = balance + config.GIFTCARD_OVERSPEND_LIMIT - reserved   # keeps B - R >= -H
        granted = max(0, min(requested, config.GIFTCARD_LEASE_MAX, headroom))
        if granted == 0:
            return Decision(False, "no_headroom", 0, f"headroom={headroom}")
        ev = {"event_id": eid, "type": "lease_grant", "lease_id": lease_id, "card_id": card_id,
              "store_id": store_id, "amount": granted}
        append_and_apply(cur, ev)
        return Decision(True, "granted", granted)


def release_lease(pool, lease_id: str) -> Decision:
    """End a lease after the store has uploaded its offline redemptions; the unspent part returns to the card."""
    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        _lock(cur)
        cur.execute("SELECT 1 FROM giftcard_leases WHERE lease_id = %s", (lease_id,))
        if cur.fetchone() is None:
            return Decision(False, "unknown_lease")
        status, _ = append_and_apply(cur, {"event_id": f"release:{lease_id}", "type": "lease_release",
                                           "lease_id": lease_id})
        return Decision(True, "released" if status == "applied" else status)


# ---------------------------------------------------------------- rebuild and hashing

def table_hash(cur, table: str) -> str:
    """SHA-256 over every row of a table in primary-key order. Used to prove a rebuild is identical."""
    # Hash every row in primary-key order; row::text is deterministic for these column types.
    cur.execute(
        """SELECT a.attname FROM pg_index i
           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
           WHERE i.indrelid = %s::regclass AND i.indisprimary ORDER BY array_position(i.indkey, a.attnum)""",
        (table,),
    )
    pk = ", ".join(r[0] for r in cur.fetchall())
    cur.execute(
        f"SELECT encode(sha256(convert_to(COALESCE(string_agg(t::text, E'\\n' ORDER BY {pk}), ''), 'UTF8')), 'hex') "
        f"FROM {table} t"
    )
    return cur.fetchone()[0]


def hashes(pool) -> dict:
    """Hash every read model from ONE snapshot, so the numbers are consistent with each other."""
    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")   # one snapshot for all tables
        per_table = {t: table_hash(cur, t) for t in projector.READ_MODEL_TABLES}
    import hashlib
    combined = hashlib.sha256("".join(per_table[t] for t in projector.READ_MODEL_TABLES).encode()).hexdigest()
    return {"totals_sha256": per_table["store_day_totals"], "all_read_models_sha256": combined, "tables": per_table}


def rebuild(pool) -> dict:
    """Truncate the read models and replay the whole log through the projector. Returns hashes before and after."""
    before = hashes(pool)
    replayed = 0
    with pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        _lock(cur)
        cur.execute("TRUNCATE " + ", ".join(projector.READ_MODEL_TABLES))
        with conn.cursor(name="replay") as log:
            log.itersize = 5000
            log.execute("SELECT seq, payload FROM events_log ORDER BY seq")
            for seq, payload in log:
                projector.apply(cur, seq, payload)
                replayed += 1
    after = hashes(pool)
    return {"events_replayed": replayed, "before": before, "after": after,
            "identical": before["all_read_models_sha256"] == after["all_read_models_sha256"]}
