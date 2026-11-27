import itertools
import random

from hypothesis import given, settings
from hypothesis import strategies as st

from app import ledger
from tests.conftest import loyalty, offline_redeem, ret, sale, void, wipe


def balance(pool, account):
    with pool.connection() as conn:
        return conn.execute("SELECT COALESCE(SUM(earned-burned),0) FROM loyalty_counters WHERE account_id=%s",
                            (account,)).fetchone()[0]


def test_loyalty_merge_example_converges_in_every_order(pool):
    # Worked example: 500 points, offline burns of 300 at X and 300 at Y -> -100 whatever the order.
    events = [loyalty("earn", "earn", "A", 500, "HQ"), loyalty("bx", "burn", "A", 300, "X"),
              loyalty("by", "burn", "A", 300, "Y")]
    for perm in itertools.permutations(events):
        wipe(pool)
        for e in perm:
            ledger.ingest_batch(pool, [e])
            ledger.ingest_batch(pool, [e])        # duplicates too
        assert balance(pool, "A") == -100
        with pool.connection() as conn:
            assert conn.execute("SELECT count(*) FROM loyalty_flags WHERE account_id='A'").fetchone()[0] >= 1


def _world(rng):
    """A random mix of every terminal event type, including orphans and duplicates."""
    evs = []
    for i in range(40):
        store = f"S{rng.randint(1, 3)}"
        ts = f"2026-11-2{rng.randint(3, 4)}T{rng.randint(10, 22)}:00:00+05:30"
        evs.append(sale(f"s{i}", rng.randint(1, 5000), ts=ts, store=store))
        r = rng.random()
        if r < 0.2:
            evs.append(void(f"v{i}", f"s{i}", ts=ts, store=store))
        elif r < 0.4:
            evs.append(ret(f"r{i}", f"s{i}", rng.randint(1, 500), store=store))
        if rng.random() < 0.3:
            evs.append(loyalty(f"l{i}", rng.choice(["earn", "burn"]), f"A{i % 4}", rng.randint(1, 300), store))
    evs += rng.sample(evs, 10)   # duplicates
    return evs


@settings(max_examples=15, deadline=None)
@given(seed=st.integers(0, 10_000))
def test_arrival_order_does_not_change_totals(pool, seed):
    """Same events, two different shuffles, no closes in between -> identical read-model hashes."""
    rng = random.Random(seed)
    evs = _world(rng)
    hashes = []
    for _ in range(2):
        wipe(pool)
        order = evs[:]
        rng.shuffle(order)
        for i in range(0, len(order), 7):
            ledger.ingest_batch(pool, order[i:i + 7])
        h = ledger.hashes(pool)
        hashes.append((h["totals_sha256"], h["tables"]["loyalty_counters"], h["tables"]["sales"]))
    assert hashes[0] == hashes[1]


def test_rebuild_gives_identical_hash_including_closes_and_giftcards(pool):
    rng = random.Random(1)
    evs = _world(rng)
    ledger.ingest_batch(pool, evs[:60])
    from datetime import date
    ledger.close_day(pool, "S1", date(2026, 11, 23))
    ledger.ingest_batch(pool, evs[60:])
    ledger.issue_card(pool, "G", 3000)
    ledger.grant_lease(pool, "G", "L1", "S1", 2500)
    ledger.ingest_batch(pool, [offline_redeem("g1", "G", 2000, "L1", "S1")])
    ledger.redeem_online(pool, "G", "o1", 500, "S2")
    ledger.release_lease(pool, "L1")
    result = ledger.rebuild(pool)
    assert result["identical"], result
    assert ledger.rebuild(pool)["after"] == result["after"]     # every time, not just once
