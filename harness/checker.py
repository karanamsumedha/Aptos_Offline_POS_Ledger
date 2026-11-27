"""Independent model of what the ledger MUST report. Deliberately does not import any app code.

Totals rule, restated from the spec in closed form:
  * an effect is applied in window w = the later of (its own first arrival window, its sale's first arrival window)
  * origin day: sale -> sale's day; void -> the sale's day; return -> the return's own day
  * if origin <= the day closed most recently before window w, it is booked to (that closed day + 1)
"""
from collections import defaultdict
from datetime import timedelta

from harness.generator import CLOSES, DAYS, TZ


def bdate(iso_ts: str):
    from datetime import datetime
    return (datetime.fromisoformat(iso_ts).astimezone(TZ) - timedelta(hours=2)).date()


def window_of(arrival) -> int:
    return sum(1 for c in CLOSES if arrival >= c)


def closed_through(w: int):
    return DAYS[w - 1].date() if w >= 1 else None


def first_arrivals(world):
    first, events = {}, {}
    for s in world.sends:
        if s.after_everything:
            continue
        eid = s.event["event_id"]
        w = window_of(s.arrival)
        if eid not in first or w < first[eid]:
            first[eid] = w
            events[eid] = s.event
    return first, events


def expected_totals(world) -> dict:
    first, events = first_arrivals(world)
    exp = defaultdict(int)

    def book(store, origin, w, amount):
        ct = closed_through(w)
        target = origin if ct is None or origin > ct else ct + timedelta(days=1)
        exp[(store, target.isoformat())] += amount

    for eid, ev in events.items():
        t = ev["type"]
        if t == "sale":
            book(ev["store_id"], bdate(ev["occurred_at"]), first[eid], ev["amount"])
        elif t in ("void", "return"):
            sale = events[ev["sale_ref"]]
            w = max(first[eid], first[ev["sale_ref"]])
            if t == "void":
                book(sale["store_id"], bdate(sale["occurred_at"]), w, -sale["amount"])
            else:
                book(ev["store_id"], bdate(ev["occurred_at"]), w, -ev["amount"])
    return dict(exp)


def expected_loyalty(world) -> dict:
    _, events = first_arrivals(world)
    bal = defaultdict(int)
    for ev in events.values():
        if ev["type"] == "loyalty_earn":
            bal[ev["account_id"]] += ev["points"]
        elif ev["type"] == "loyalty_burn":
            bal[ev["account_id"]] -= ev["points"]
    return dict(bal)


def compare_totals(expected: dict, actual_rows: list, only_stores=None) -> list:
    actual = {(r["store_id"], str(r["business_date"])): r["net"] for r in actual_rows
              if only_stores is None or r["store_id"] in only_stores}
    keys = set(expected) | set(actual)
    return sorted((k, expected.get(k, 0), actual.get(k, 0)) for k in keys if expected.get(k, 0) != actual.get(k, 0))


def checksum(totals: dict) -> str:
    import hashlib
    lines = "\n".join(f"{s}|{d}|{n}" for (s, d), n in sorted(totals.items()) if n != 0)
    return hashlib.sha256(lines.encode()).hexdigest()
