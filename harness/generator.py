"""Deterministic world generator for the harness.

Produces terminal events with an *arrival time* each, so the runner can replay a realistic upload
timeline: normal sub-hour delays, 20 store outages (up to 6 h), late stragglers (up to 48 h),
3 % orphan returns (return arrives before its sale), 12 % duplicates, and a few conflicting re-sends.
Timestamps are in 2030 so the service's wall-clock closer never touches harness days.
"""
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Kolkata")
DAYS = [datetime(2030, 1, 7, 2, 0, tzinfo=TZ) + timedelta(days=i) for i in range(3)]   # business-day starts
CLOSES = [d + timedelta(days=1) for d in DAYS]                                          # 02:00 next day


@dataclass
class Sent:
    event: dict
    arrival: datetime
    terminal: str
    after_everything: bool = False     # conflicting re-sends go last so the original always wins


@dataclass
class World:
    sends: list = field(default_factory=list)          # everything the terminals will upload (incl. dups)
    cards: dict = field(default_factory=dict)          # card_id -> {"balance", "stores"}
    conflicts: list = field(default_factory=list)      # event_ids re-sent with a different payload


def _take(rng, items):
    """Remove and return a random item in O(1) so each sale gets at most one void or return."""
    j = rng.randrange(len(items))
    items[j], items[-1] = items[-1], items[j]
    return items.pop()


def _iso(ts):
    return ts.isoformat()


def generate(n_events=100_000, stores=300, terminals_per_store=8, dup_rate=0.12, orphan_rate=0.03,
             outages=20, late_rate=0.02, n_cards=40, n_accounts=500, seed=42) -> World:
    rng = random.Random(seed)
    w = World()
    store_ids = [f"S{i:03d}" for i in range(stores)]
    start, end = DAYS[0], DAYS[-1] + timedelta(days=1)
    span = (end - start).total_seconds()

    outage = {}   # store -> (begin, finish)
    for s in rng.sample(store_ids, outages):
        b = start + timedelta(seconds=rng.uniform(0, span - 6 * 3600))
        outage[s] = (b, b + timedelta(seconds=rng.uniform(1800, 6 * 3600)))

    def arrival_for(store, occurred):
        if store in outage and outage[store][0] <= occurred < outage[store][1]:
            return outage[store][1] + timedelta(seconds=rng.uniform(5, 600))      # buffered until reconnect
        if rng.random() < late_rate:
            return occurred + timedelta(seconds=rng.uniform(3600, 48 * 3600))   # straggler, up to 48 h
        return occurred + timedelta(seconds=rng.expovariate(1 / 120))

    def term(store):
        return f"{store}-T{rng.randrange(terminals_per_store)}"

    base = []   # (event, arrival, terminal)
    sales = []
    i = 0
    while len(base) < n_events:
        i += 1
        store = rng.choice(store_ids)
        occ = start + timedelta(seconds=rng.uniform(0, span))
        t = term(store)
        roll = rng.random()
        if roll < orphan_rate:
            # Orphan return: the sale exists but is delayed past its return.
            amt = rng.randint(100, 20000)
            s_ev = {"event_id": f"s{i}", "type": "sale", "store_id": store, "terminal_id": t,
                    "occurred_at": _iso(occ), "amount": amt}
            r_occ = occ + timedelta(seconds=rng.uniform(600, 4 * 3600))
            r_ev = {"event_id": f"r{i}", "type": "return", "store_id": store, "terminal_id": t,
                    "occurred_at": _iso(r_occ), "sale_ref": f"s{i}", "amount": rng.randint(1, amt)}
            r_arr = arrival_for(store, r_occ)
            base.append((r_ev, r_arr, t))
            base.append((s_ev, r_arr + timedelta(seconds=rng.uniform(60, 12 * 3600)), t))
        elif roll < 0.07 and sales:
            ev, s_arr = _take(rng, sales)
            st = ev["store_id"]
            # 30 % are post-voids hours later, often on the next business day (the void still belongs to the sale's day)
            delay = rng.uniform(5, 600) if rng.random() < 0.7 else rng.uniform(3600, 20 * 3600)
            occ2 = datetime.fromisoformat(ev["occurred_at"]) + timedelta(seconds=delay)
            v = {"event_id": f"v{i}", "type": "void", "store_id": st, "terminal_id": ev["terminal_id"],
                 "occurred_at": _iso(occ2), "sale_ref": ev["event_id"]}
            base.append((v, max(s_arr, arrival_for(st, occ2)) if rng.random() < 0.7 else arrival_for(st, occ2),
                         ev["terminal_id"]))
        elif roll < 0.12 and sales:
            ev, s_arr = _take(rng, sales)
            st = ev["store_id"]
            occ2 = datetime.fromisoformat(ev["occurred_at"]) + timedelta(seconds=rng.uniform(600, 20 * 3600))
            r = {"event_id": f"r{i}", "type": "return", "store_id": st, "terminal_id": ev["terminal_id"],
                 "occurred_at": _iso(occ2), "sale_ref": ev["event_id"], "amount": rng.randint(1, ev["amount"])}
            base.append((r, max(s_arr, arrival_for(st, occ2)), ev["terminal_id"]))
        elif roll < 0.19:
            kind = rng.choice(["earn", "earn", "burn"])
            ev = {"event_id": f"l{i}", "type": f"loyalty_{kind}", "store_id": store, "terminal_id": t,
                  "occurred_at": _iso(occ), "account_id": f"A{rng.randrange(n_accounts)}",
                  "points": rng.randint(10, 500)}
            base.append((ev, arrival_for(store, occ), t))
        else:
            ev = {"event_id": f"s{i}", "type": "sale", "store_id": store, "terminal_id": t,
                  "occurred_at": _iso(occ), "amount": rng.randint(100, 20000)}
            arr = arrival_for(store, occ)
            base.append((ev, arr, t))
            sales.append((ev, arr))

    w.sends = [Sent(e, a, t) for e, a, t in base]

    # Duplicates: at-least-once retries, re-sent later (possibly after a close).
    for e, a, t in rng.sample(base, int(len(base) * dup_rate)):
        w.sends.append(Sent(e, a + timedelta(seconds=rng.uniform(1, 6 * 3600)), t))

    # Conflicts: same id, different amount, always after the original's close window -> must be ignored.
    for e, a, t in rng.sample([b for b in base if b[0]["type"] == "sale"], 50):
        bad = dict(e, amount=e["amount"] + 1)
        w.conflicts.append(e["event_id"])
        w.sends.append(Sent(bad, max(a, CLOSES[-1]) + timedelta(hours=1), t, after_everything=True))

    # Gift cards: each redeemed at 2-5 stores while those stores are offline.
    for c in range(n_cards):
        w.cards[f"GC{c:03d}"] = {"balance": rng.randint(500, 8000),
                                 "stores": rng.sample(store_ids, rng.randint(2, 5))}
    return w
