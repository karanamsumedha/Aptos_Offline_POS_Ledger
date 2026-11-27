"""Harness: load + chaos-ish timeline + invariant checks against a running deployment.

    python -m harness.run --urls http://localhost:8001,http://localhost:8002

Exit code 0 only if every invariant holds.
"""
import argparse
import itertools
import json
import random
import statistics
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

import httpx

from harness import checker
from harness.generator import CLOSES, DAYS, Sent, generate

H_DEFAULT = 2000


class Client:
    """Round-robins over replicas and retries on another replica, like a terminal would (at-least-once)."""

    def __init__(self, urls):
        self.urls = urls
        self.rr = itertools.cycle(range(len(urls)))
        self.http = httpx.Client(timeout=60, limits=httpx.Limits(max_connections=128))
        self.lock = threading.Lock()

    def call(self, method, path, attempts=10, **kw):
        last = None
        with self.lock:
            start = next(self.rr)
        for attempt in range(attempts):
            i = (start + attempt) % len(self.urls)      # fail over to the next replica on every retry
            try:
                r = self.http.request(method, self.urls[i] + path, **kw)
                if r.status_code < 500:
                    return r
                last = RuntimeError(f"{r.status_code} {r.text[:200]}")
            except httpx.HTTPError as e:
                last = e
            time.sleep(min(2.0, 0.05 * 2 ** attempt))
        raise RuntimeError(f"{method} {path} failed on all replicas: {last}")


def wait_healthy(client, timeout=90):
    end = time.time() + timeout
    for url in client.urls:
        while True:
            try:
                if client.http.get(url + "/health").status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            if time.time() > end:
                sys.exit(f"{url} not healthy")
            time.sleep(1)


class ProbeReader(threading.Thread):
    """Queries totals at a fixed rate during ingest. Probe batches add the same amount to PROBE-A and
    PROBE-B in ONE batch, so any read where they differ has seen a partly applied batch."""

    def __init__(self, client, qps):
        super().__init__(daemon=True)
        self.client, self.qps = client, qps
        self.stop = threading.Event()
        self.mismatches, self.latencies, self.errors = [], [], 0

    def run(self):
        period = 1 / self.qps
        nxt = time.time()
        while not self.stop.is_set():
            t0 = time.time()
            try:
                r = self.client.call("GET", "/totals/by-store", params={"store_id": ["PROBE-A", "PROBE-B"]})
                body = r.json()
                if body["PROBE-A"] != body["PROBE-B"]:
                    self.mismatches.append(body)
            except Exception:
                self.errors += 1
            self.latencies.append(time.time() - t0)
            nxt += period
            time.sleep(max(0, nxt - time.time()))


def batches_for(sends: list, size: int) -> list:
    by_terminal = defaultdict(list)
    for s in sorted(sends, key=lambda s: s.arrival):
        by_terminal[s.terminal].append(s.event)
    out = []
    for evs in by_terminal.values():
        out += [evs[i:i + size] for i in range(0, len(evs), size)]
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--urls", default="http://localhost:8001,http://localhost:8002")
    ap.add_argument("--events", type=int, default=100_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--threads", type=int, default=16)
    ap.add_argument("--batch", type=int, default=100)
    ap.add_argument("--qps", type=float, default=50)
    ap.add_argument("--overspend-limit", type=int, default=H_DEFAULT)
    ap.add_argument("--out", default="harness/out/report.json")
    args = ap.parse_args()

    client = Client(args.urls.split(","))
    wait_healthy(client)
    rng = random.Random(args.seed)
    world = generate(n_events=args.events, seed=args.seed)
    report = {"config": vars(args), "checks": {}}
    print(f"generated {len(world.sends)} uploads ({args.events} unique terminal events + dups + conflicts)")

    # ---- gift cards: issue, terminals take leases while online, then redeem offline
    gift = {}
    for card, spec in world.cards.items():
        client.call("POST", "/giftcards", json={"card_id": card, "amount": spec["balance"]})
        spent, leases = 0, []
        for st in spec["stores"]:
            lid = f"{card}-{st}"
            r = client.call("POST", f"/giftcards/{card}/leases", json={"lease_id": lid, "store_id": st,
                                                                       "requested": 2500})
            if r.status_code in (200, 201):
                amt = r.json()["amount"]
                leases.append(lid)
                # adversarial: every offline store spends its whole lease, sometimes in two swipes
                parts = [amt] if amt < 2 or rng.random() < 0.5 else [amt // 2, amt - amt // 2]
                for k, p in enumerate(parts):
                    occ = DAYS[1] + timedelta(hours=rng.uniform(1, 10))
                    ev = {"event_id": f"{lid}-swipe{k}", "type": "giftcard_redeem", "mode": "offline",
                          "store_id": st, "terminal_id": f"{st}-T0", "occurred_at": occ.isoformat(),
                          "card_id": card, "amount": p, "lease_id": lid}
                    world.sends.append(Sent(ev, occ + timedelta(hours=rng.uniform(0.5, 6)), f"{st}-T0"))
                    if rng.random() < 0.3:   # retry duplicates for redemptions too
                        world.sends.append(Sent(ev, occ + timedelta(hours=7), f"{st}-T0"))
                spent += amt
        gift[card] = {"balance": spec["balance"], "spent": spent, "leases": leases}

    # Concurrent online redemptions on 10 cards (two replicas, same instant): never overspend online.
    online_cards = list(world.cards)[:10]

    def online_try(args_):
        card, i = args_
        r = client.call("POST", f"/giftcards/{card}/redeem",
                        json={"redemption_id": f"{card}-on{i}", "amount": 400, "store_id": "WEB"})
        return card, r.status_code in (200, 201), r.json().get("amount", 0)

    with ThreadPoolExecutor(20) as ex:
        for card, ok, amt in ex.map(online_try, [(c, i) for c in online_cards for i in range(6)]):
            if ok:
                gift[card]["spent"] += amt

    # ---- timeline: upload window by window, closing each business day in between
    reader = ProbeReader(client, args.qps)
    reader.start()
    expected = checker.expected_totals(world)
    windows = defaultdict(list)
    final = []
    for s in world.sends:
        (final if s.after_everything else windows[checker.window_of(s.arrival)]).append(s)
    store_ids = sorted({s.event["store_id"] for s in world.sends})
    snapshots = {}
    probe_n = itertools.count()
    t_ingest = time.time()
    ingested = 0

    def send(batch):
        r = client.call("POST", "/events/batch", json={"events": batch})
        r.raise_for_status()
        return r.json()["summary"]

    summary_total = defaultdict(int)
    for w in range(len(CLOSES) + 1):
        bs = batches_for(windows.get(w, []), args.batch)
        for _ in range(max(1, len(bs) // 20)):     # sprinkle atomicity probes through the window
            n = next(probe_n)
            occ = DAYS[0] + timedelta(hours=3)
            bs.append([{"event_id": f"probe-{n}-{x}", "type": "sale", "store_id": f"PROBE-{x}",
                        "occurred_at": occ.isoformat(), "amount": 1 + n % 7} for x in "AB"])
        rng.shuffle(bs)
        with ThreadPoolExecutor(args.threads) as ex:
            for summ in ex.map(send, bs):
                for k, v in summ.items():
                    summary_total[k] += v
        ingested += sum(len(b) for b in bs)
        if w < len(CLOSES):
            d = DAYS[w].date().isoformat()
            with ThreadPoolExecutor(args.threads) as ex:
                list(ex.map(lambda s: client.call("POST", "/admin/days/close",
                                                  json={"store_id": s, "business_date": d}), store_ids))
            snapshots[d] = {r["store_id"]: r for r in client.call("GET", "/totals", params={"business_date": d}).json()
                            if r["store_id"].startswith("S")}
            print(f"window {w}: {len(bs)} batches, closed {d} for {len(store_ids)} stores")
    with ThreadPoolExecutor(args.threads) as ex:
        list(ex.map(send, batches_for(final, args.batch)))
    ingest_s = time.time() - t_ingest
    for card in gift.values():
        for lid in card["leases"]:
            client.call("POST", f"/giftcards/leases/{lid}/release")
    reader.stop.set()
    reader.join()

    # ---- checks
    checks = report["checks"]
    all_rows = client.call("GET", "/totals").json()
    real_stores = {s for s in store_ids if s.startswith("S")}
    diff = checker.compare_totals(expected, all_rows, real_stores)
    actual_map = {(r["store_id"], str(r["business_date"])): r["net"] for r in all_rows if r["store_id"] in real_stores}
    checks["store_day_totals_match"] = {"ok": not diff, "store_days": len(expected), "mismatches": diff[:10],
                                        "expected_checksum": checker.checksum(expected),
                                        "actual_checksum": checker.checksum(actual_map)}

    frozen_bad = []
    for d, snap in snapshots.items():
        now = {r["store_id"]: r for r in client.call("GET", "/totals", params={"business_date": d}).json()}
        for s, row in snap.items():
            if now.get(s) != row:
                frozen_bad.append((s, d, row, now.get(s)))
    checks["closed_days_unchanged"] = {"ok": not frozen_bad, "violations": frozen_bad[:5]}

    lat = sorted(reader.latencies)
    p95 = lat[int(len(lat) * 0.95)] * 1000 if lat else None
    checks["no_partial_batch_visible"] = {"ok": not reader.mismatches and reader.errors == 0,
                                          "reads": len(lat), "achieved_qps": round(len(lat) / ingest_s, 1),
                                          "mismatches": reader.mismatches[:5], "errors": reader.errors,
                                          "p95_ms": round(p95, 1) if p95 else None}

    parked = client.call("GET", "/parked").json()
    checks["no_orphans_left_parked"] = {"ok": not parked, "parked": parked[:5]}

    conflicts = {c["event_id"] for c in client.call("GET", "/conflicts").json()}
    checks["conflicting_resends_rejected"] = {"ok": conflicts == set(world.conflicts), "count": len(conflicts)}

    exp_loy = checker.expected_loyalty(world)
    with ThreadPoolExecutor(args.threads) as ex:
        got = dict(ex.map(lambda a: (a, client.call("GET", f"/loyalty/{a}").json()["balance"]), exp_loy))
    loy_bad = [(a, exp_loy[a], got[a]) for a in exp_loy if exp_loy[a] != got[a]]
    checks["loyalty_balances_converged"] = {"ok": not loy_bad, "accounts": len(exp_loy),
                                            "negative_accounts": sum(1 for v in got.values() if v < 0),
                                            "mismatches": loy_bad[:5]}

    flagged = {f["card_id"] for f in client.call("GET", "/giftcards/flags").json() if f["kind"] == "overspend"}
    gc_bad = []
    max_over = 0
    for card, g in gift.items():
        info = client.call("GET", f"/giftcards/{card}").json()
        exp_over = max(0, g["spent"] - g["balance"])
        max_over = max(max_over, info["overspend"])
        if (info["overspend"] != exp_over or info["overspend"] > args.overspend_limit
                or (info["overspend"] > 0) != (card in flagged) or info["reserved_by_leases"] != 0):
            gc_bad.append({"card": card, "expected_overspend": exp_over, **info})
    checks["giftcard_overspend_bounded_and_flagged"] = {
        "ok": not gc_bad, "cards": len(gift), "limit": args.overspend_limit, "max_overspend": max_over,
        "cards_overspent": sum(1 for c in gift if c in flagged), "violations": gc_bad[:3]}

    h_before = client.call("GET", "/totals/hash").json()
    # Rebuild replays the whole log and can take minutes on a laptop: one long call, never retried
    # (a retry would queue a second full rebuild behind the first one's lock).
    rb = client.call("POST", "/admin/rebuild", attempts=1, timeout=1800).json()
    h_after = client.call("GET", "/totals/hash").json()
    rows_after = client.call("GET", "/totals").json()
    checks["rebuild_identical_sha256"] = {
        "ok": rb["identical"] and h_before == h_after
        and not checker.compare_totals(expected, rows_after, real_stores),
        "events_replayed": rb["events_replayed"], "totals_sha256": h_after["totals_sha256"],
        "all_read_models_sha256": h_after["all_read_models_sha256"]}

    report["ingest"] = {"seconds": round(ingest_s, 1), "events_sent": ingested,
                        "events_per_s": round(ingested / ingest_s), "statuses": dict(summary_total)}
    ok = all(c["ok"] for c in checks.values())
    report["result"] = "PASS" if ok else "FAIL"
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps({"ingest": report["ingest"]}, default=str))
    for name, c in checks.items():
        extra = {k: v for k, v in c.items() if k not in ("ok", "mismatches", "violations", "parked")}
        print(f"  [{'PASS' if c['ok'] else 'FAIL'}] {name} {json.dumps(extra, default=str)}")
    print(f"RESULT: {report['result']}  (full report: {args.out})")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
