"""The projector: the ONLY code that changes read models.

Live ingest and rebuild both call `apply(cur, seq, ev)` in log (seq) order, so a rebuild reproduces
the live read models exactly. The projector never makes decisions that depend on wall-clock time or
on anything outside the log. Decisions such as "how much lease to grant" were made before the event
was appended, and the event records the outcome.

Return value: "applied" or "parked".
"""
from datetime import date, timedelta

from app.business_day import business_date, parse_ts

READ_MODEL_TABLES = [
    "sales", "parked", "store_day_totals", "store_close_watermark", "adjustments",
    "giftcards", "giftcard_leases", "giftcard_flags", "loyalty_counters", "loyalty_flags", "anomalies",
]


def apply(cur, seq: int, ev: dict) -> str:
    """Route one logged event to its handler. Called by live ingest and by rebuild, always in seq order."""
    handler = _HANDLERS[ev["type"]]
    return handler(cur, seq, ev)


# ---------------------------------------------------------------- store-day bookings

def _closed_through(cur, store_id: str):
    """The store's close watermark: every business day up to and including this date is closed."""
    cur.execute("SELECT closed_through FROM store_close_watermark WHERE store_id = %s", (store_id,))
    row = cur.fetchone()
    return row[0] if row else None


def _book(cur, store_id: str, origin: date, column: str, magnitude: int, net_delta: int, cause_event_id: str):
    """Book an effect on `origin` day, or as a linked adjustment in the next open day if origin is closed."""
    watermark = _closed_through(cur, store_id)
    if watermark is None or origin > watermark:
        cur.execute(
            f"""INSERT INTO store_day_totals (store_id, business_date, {column}, net, event_count)
                VALUES (%s, %s, %s, %s, 1)
                ON CONFLICT (store_id, business_date) DO UPDATE
                SET {column} = store_day_totals.{column} + EXCLUDED.{column},
                    net = store_day_totals.net + EXCLUDED.net,
                    event_count = store_day_totals.event_count + 1""",
            (store_id, origin, magnitude, net_delta),
        )
        return
    target = watermark + timedelta(days=1)   # first open day: all days <= watermark are closed
    cur.execute(
        """INSERT INTO store_day_totals (store_id, business_date, adjustments_in, net)
           VALUES (%s, %s, %s, %s)
           ON CONFLICT (store_id, business_date) DO UPDATE
           SET adjustments_in = store_day_totals.adjustments_in + EXCLUDED.adjustments_in,
               net = store_day_totals.net + EXCLUDED.net""",
        (store_id, target, net_delta, net_delta),
    )
    cur.execute(
        """INSERT INTO adjustments (cause_event_id, store_id, origin_date, target_date, amount)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (cause_event_id, store_id, origin_date) DO UPDATE
           SET amount = adjustments.amount + EXCLUDED.amount""",
        (cause_event_id, store_id, origin, target, net_delta),
    )


def _anomaly(cur, event_id: str, kind: str, detail: str):
    """Record something odd but legal (double void, over-return) for people to review. Never blocks money."""
    cur.execute(
        "INSERT INTO anomalies (event_id, kind, detail) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
        (event_id, kind, detail),
    )


# ---------------------------------------------------------------- sales, voids, returns

def _sale(cur, seq, ev):
    """A sale adds its amount to its own business day, then releases any void/return that was waiting for it."""
    bd = business_date(parse_ts(ev["occurred_at"]))
    cur.execute(
        "INSERT INTO sales (sale_id, store_id, business_date, amount) VALUES (%s, %s, %s, %s)",
        (ev["event_id"], ev["store_id"], bd, ev["amount"]),
    )
    _book(cur, ev["store_id"], bd, "sales", ev["amount"], ev["amount"], ev["event_id"])
    _resolve_parked(cur, ev["event_id"])
    return "applied"


def _resolve_parked(cur, sale_id: str):
    """Apply, in log order, the voids and returns that arrived before this sale."""
    cur.execute(
        """SELECT p.seq, l.payload FROM parked p JOIN events_log l ON l.seq = p.seq
           WHERE p.ref_sale_id = %s ORDER BY p.seq""",
        (sale_id,),
    )
    rows = cur.fetchall()
    if not rows:
        return
    cur.execute("DELETE FROM parked WHERE ref_sale_id = %s", (sale_id,))
    for pseq, payload in rows:
        _HANDLERS[payload["type"]](cur, pseq, payload)


def _load_sale(cur, sale_id):
    """(store, business_date, amount, voided, returned) for a sale, or None if it has not arrived yet."""
    cur.execute(
        "SELECT store_id, business_date, amount, voided, returned FROM sales WHERE sale_id = %s",
        (sale_id,),
    )
    return cur.fetchone()


def _park(cur, seq, ev):
    """Hold a void or return whose sale is unknown; _resolve_parked applies it when the sale arrives."""
    cur.execute(
        "INSERT INTO parked (seq, event_id, type, ref_sale_id) VALUES (%s, %s, %s, %s)",
        (seq, ev["event_id"], ev["type"], ev["sale_ref"]),
    )
    return "parked"


def _void(cur, seq, ev):
    """A void cancels the whole sale, so it is booked on the SALE's day (or as an adjustment if that day is closed)."""
    sale = _load_sale(cur, ev["sale_ref"])
    if sale is None:
        return _park(cur, seq, ev)
    store_id, bd, amount, voided, returned = sale
    if voided:
        _anomaly(cur, ev["event_id"], "duplicate_void", f"sale {ev['sale_ref']} already voided")
        return "applied"
    if returned:
        _anomaly(cur, ev["event_id"], "void_after_return", f"sale {ev['sale_ref']} had {returned} returned")
    cur.execute("UPDATE sales SET voided = TRUE WHERE sale_id = %s", (ev["sale_ref"],))
    # A void cancels the sale itself, so it lands on the SALE's day (or adjusts if that day is closed).
    _book(cur, store_id, bd, "voids", amount, -amount, ev["event_id"])
    return "applied"


def _return(cur, seq, ev):
    """A return is money leaving the till, so it is booked on the RETURN's own day."""
    sale = _load_sale(cur, ev["sale_ref"])
    if sale is None:
        return _park(cur, seq, ev)
    _, _, amount, voided, returned = sale
    if voided:
        _anomaly(cur, ev["event_id"], "return_on_voided_sale", f"sale {ev['sale_ref']}")
    if returned + ev["amount"] > amount:
        _anomaly(cur, ev["event_id"], "over_return", f"returns {returned + ev['amount']} > sale {amount}")
    cur.execute("UPDATE sales SET returned = returned + %s WHERE sale_id = %s", (ev["amount"], ev["sale_ref"]))
    # A return is money leaving the till on the day and store of the return.
    bd = business_date(parse_ts(ev["occurred_at"]))
    _book(cur, ev["store_id"], bd, "returns", ev["amount"], -ev["amount"], ev["event_id"])
    return "applied"


def _day_close(cur, seq, ev):
    """Close a store through a date: move the watermark forward and mark those days closed. Never moves backwards."""
    d = date.fromisoformat(ev["business_date"])
    store = ev["store_id"]
    current = _closed_through(cur, store)
    if current is not None and d <= current:
        return "applied"   # already closed through a later date
    cur.execute(
        """INSERT INTO store_close_watermark (store_id, closed_through) VALUES (%s, %s)
           ON CONFLICT (store_id) DO UPDATE SET closed_through = EXCLUDED.closed_through""",
        (store, d),
    )
    cur.execute(
        """INSERT INTO store_day_totals (store_id, business_date) VALUES (%s, %s)
           ON CONFLICT (store_id, business_date) DO NOTHING""",
        (store, d),
    )
    cur.execute(
        """UPDATE store_day_totals SET closed = TRUE, closed_seq = %s
           WHERE store_id = %s AND business_date <= %s AND NOT closed""",
        (seq, store, d),
    )
    return "applied"


# ---------------------------------------------------------------- gift cards

def _ensure_card(cur, card_id):
    """Create an empty card row if this is the first event we have seen for the card."""
    cur.execute("INSERT INTO giftcards (card_id) VALUES (%s) ON CONFLICT DO NOTHING", (card_id,))


def _recompute_overspend(cur, card_id, event_id):
    """overspend = max(0, spent - funded); flag the event that pushed the card past zero."""
    cur.execute(
        """UPDATE giftcards
           SET overspend = GREATEST(0, redeemed_online + redeemed_offline - funded)
           WHERE card_id = %s RETURNING overspend""",
        (card_id,),
    )
    (overspend,) = cur.fetchone()
    if overspend > 0:
        cur.execute(
            """INSERT INTO giftcard_flags (card_id, kind, event_id, amount) VALUES (%s, 'overspend', %s, %s)
               ON CONFLICT DO NOTHING""",
            (card_id, event_id, overspend),
        )


def _giftcard_issue(cur, seq, ev):
    """Issue or top up a card. A top-up can bring an overspent card back above zero."""
    _ensure_card(cur, ev["card_id"])
    cur.execute("UPDATE giftcards SET funded = funded + %s WHERE card_id = %s", (ev["amount"], ev["card_id"]))
    _recompute_overspend(cur, ev["card_id"], ev["event_id"])
    return "applied"


def _lease_grant(cur, seq, ev):
    """Reserve part of the card for one offline store. The amount was already decided (and bounded) in ledger.grant_lease."""
    _ensure_card(cur, ev["card_id"])
    cur.execute(
        "INSERT INTO giftcard_leases (lease_id, card_id, store_id, amount) VALUES (%s, %s, %s, %s)",
        (ev["lease_id"], ev["card_id"], ev["store_id"], ev["amount"]),
    )
    cur.execute("UPDATE giftcards SET reserved = reserved + %s WHERE card_id = %s", (ev["amount"], ev["card_id"]))
    return "applied"


def _lease_release(cur, seq, ev):
    """Store is back online: return the unspent part of its lease to the card."""
    cur.execute(
        "UPDATE giftcard_leases SET active = FALSE WHERE lease_id = %s AND active RETURNING card_id, amount - spent",
        (ev["lease_id"],),
    )
    row = cur.fetchone()
    if row:
        card_id, unspent = row
        cur.execute("UPDATE giftcards SET reserved = reserved - %s WHERE card_id = %s", (unspent, card_id))
    return "applied"


def _redeem_online(cur, seq, ev):
    """An approved online redemption. Approval already happened in ledger.redeem_online."""
    _ensure_card(cur, ev["card_id"])
    cur.execute(
        "UPDATE giftcards SET redeemed_online = redeemed_online + %s WHERE card_id = %s",
        (ev["amount"], ev["card_id"]),
    )
    _recompute_overspend(cur, ev["card_id"], ev["event_id"])
    return "applied"


def _redeem_offline(cur, seq, ev):
    """An offline redemption uploaded later. Spend within the lease is normal; anything beyond it is booked (money is gone) but flagged."""
    card_id, amount = ev["card_id"], ev["amount"]
    _ensure_card(cur, card_id)
    covered = 0
    lease_id = ev.get("lease_id")
    if lease_id:
        cur.execute(
            "SELECT card_id, amount - spent, active FROM giftcard_leases WHERE lease_id = %s",
            (lease_id,),
        )
        row = cur.fetchone()
        if row and row[0] == card_id and row[2]:
            covered = min(amount, row[1])
            cur.execute("UPDATE giftcard_leases SET spent = spent + %s WHERE lease_id = %s", (covered, lease_id))
            cur.execute("UPDATE giftcards SET reserved = reserved - %s WHERE card_id = %s", (covered, card_id))
    if covered < amount:
        # Money already left the till, so book it, but it broke the terminal protocol, so flag it.
        cur.execute(
            """INSERT INTO giftcard_flags (card_id, kind, event_id, amount) VALUES (%s, 'lease_violation', %s, %s)
               ON CONFLICT DO NOTHING""",
            (card_id, ev["event_id"], amount - covered),
        )
    cur.execute(
        "UPDATE giftcards SET redeemed_offline = redeemed_offline + %s WHERE card_id = %s",
        (amount, card_id),
    )
    _recompute_overspend(cur, card_id, ev["event_id"])
    return "applied"


# ---------------------------------------------------------------- loyalty (PN-counter)

def _loyalty(cur, seq, ev):
    """PN-counter: add to this store's earned or burned cell. The balance is the sum, so arrival order never matters."""
    col = "earned" if ev["type"] == "loyalty_earn" else "burned"
    cur.execute(
        f"""INSERT INTO loyalty_counters (account_id, store_id, {col}) VALUES (%s, %s, %s)
            ON CONFLICT (account_id, store_id) DO UPDATE SET {col} = loyalty_counters.{col} + EXCLUDED.{col}""",
        (ev["account_id"], ev["store_id"], ev["points"]),
    )
    cur.execute(
        "SELECT COALESCE(SUM(earned - burned), 0) FROM loyalty_counters WHERE account_id = %s",
        (ev["account_id"],),
    )
    (balance,) = cur.fetchone()
    if balance < 0:
        cur.execute(
            "INSERT INTO loyalty_flags (account_id, event_id, balance_after) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
            (ev["account_id"], ev["event_id"], balance),
        )
    return "applied"


_HANDLERS = {
    "sale": _sale,
    "void": _void,
    "return": _return,
    "day_close": _day_close,
    "giftcard_issue": _giftcard_issue,
    "lease_grant": _lease_grant,
    "lease_release": _lease_release,
    "giftcard_redeem_online": _redeem_online,
    "giftcard_redeem": _redeem_offline,
    "loyalty_earn": _loyalty,
    "loyalty_burn": _loyalty,
}
