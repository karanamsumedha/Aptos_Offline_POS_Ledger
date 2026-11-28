import random
from concurrent.futures import ThreadPoolExecutor

from hypothesis import given, settings
from hypothesis import strategies as st

from app import config, ledger
from tests.conftest import offline_redeem, wipe


def card(pool, card_id):
    with pool.connection() as conn:
        return conn.execute("SELECT funded - redeemed_online - redeemed_offline, reserved, overspend "
                            "FROM giftcards WHERE card_id=%s", (card_id,)).fetchone()


def flags(pool, card_id, kind="overspend"):
    with pool.connection() as conn:
        return conn.execute("SELECT amount FROM giftcard_flags WHERE card_id=%s AND kind=%s",
                            (card_id, kind)).fetchall()


def test_offline_example_overspend_is_bounded_and_flagged(pool):
    # Balance $30, L = $25 per store lease, H = $20. Stores X and Y offline, $25 each.
    ledger.issue_card(pool, "G1", 3000)
    assert ledger.grant_lease(pool, "G1", "LX", "X", 2500).amount == 2500
    assert ledger.grant_lease(pool, "G1", "LY", "Y", 2500).amount == 2500
    third = ledger.grant_lease(pool, "G1", "LZ", "Z", 2500)
    assert not third.ok and third.status == "no_headroom"           # bound protects against store #3
    ledger.ingest_batch(pool, [offline_redeem("x1", "G1", 2500, "LX", "X")])
    ledger.ingest_batch(pool, [offline_redeem("y1", "G1", 2500, "LY", "Y")])
    balance, reserved, overspend = card(pool, "G1")
    assert overspend == 2000 <= config.GIFTCARD_OVERSPEND_LIMIT
    assert flags(pool, "G1")                                         # flagged on reconnect


def test_online_redemption_is_exact_under_concurrency(pool):
    # Worked example: balance $30, two concurrent online $20 redemptions -> exactly one succeeds.
    ledger.issue_card(pool, "G2", 3000)
    with ThreadPoolExecutor(2) as ex:
        results = list(ex.map(lambda i: ledger.redeem_online(pool, "G2", f"r{i}", 2000, "S"), range(2)))
    assert sorted(r.ok for r in results) == [False, True]
    assert card(pool, "G2")[0] == 1000


def test_online_cannot_spend_money_leased_to_offline_stores(pool):
    ledger.issue_card(pool, "G3", 3000)
    ledger.grant_lease(pool, "G3", "L1", "X", 2500)
    assert not ledger.redeem_online(pool, "G3", "r1", 1000, "S").ok   # only 500 is not leased
    assert ledger.redeem_online(pool, "G3", "r2", 500, "S").ok
    ledger.release_lease(pool, "L1")                                   # unspent lease comes back
    assert ledger.redeem_online(pool, "G3", "r3", 2500, "S").ok


def test_online_redeem_replay_returns_original(pool):
    ledger.issue_card(pool, "G4", 3000)
    assert ledger.redeem_online(pool, "G4", "same", 1000, "S").status == "approved"
    assert ledger.redeem_online(pool, "G4", "same", 1000, "S").status == "duplicate"
    assert card(pool, "G4")[0] == 2000


def test_online_decline_replay_returns_the_original_decline(pool):
    ledger.issue_card(pool, "G7", 1000)
    first = ledger.redeem_online(pool, "G7", "r-big", 1500, "S")
    assert (first.ok, first.status) == (False, "insufficient_funds")
    ledger.issue_card(pool, "G7", 1000, issue_id="topup")            # balance now 2,000
    again = ledger.redeem_online(pool, "G7", "r-big", 1500, "S")       # same request id, retried
    assert (again.ok, again.status, again.detail) == (False, "insufficient_funds", first.detail)
    assert ledger.redeem_online(pool, "G7", "r-new", 1500, "S").ok    # a new request is judged afresh
    assert card(pool, "G7")[0] == 500


def test_rogue_terminal_without_lease_is_booked_and_flagged(pool):
    ledger.issue_card(pool, "G5", 1000)
    ledger.ingest_batch(pool, [offline_redeem("rogue", "G5", 900, None, "X")])
    assert flags(pool, "G5", "lease_violation") == [(900,)]
    assert card(pool, "G5")[0] == 100


def test_upload_after_release_is_a_violation(pool):
    ledger.issue_card(pool, "G6", 1000)
    ledger.grant_lease(pool, "G6", "L", "X", 500)
    ledger.release_lease(pool, "L")
    ledger.ingest_batch(pool, [offline_redeem("late", "G6", 500, "L", "X")])
    assert flags(pool, "G6", "lease_violation") == [(500,)]


# One step of an adversarial but protocol-following world.
op = st.one_of(
    st.tuples(st.just("lease"), st.integers(0, 3), st.integers(1, 4000)),
    st.tuples(st.just("online"), st.integers(0, 3), st.integers(1, 4000)),
    st.tuples(st.just("spend"), st.integers(0, 3), st.integers(1, 4000)),
    st.tuples(st.just("release"), st.integers(0, 3), st.integers(0, 0)),
)


@settings(max_examples=300, deadline=None)
@given(balance=st.integers(0, 6000), ops=st.lists(op, max_size=25))
def test_property_overspend_never_exceeds_H(pool, balance, ops):
    """Whatever mix of leases, online spends, offline spends (within lease) and releases: overspend <= H."""
    wipe(pool)
    ledger.issue_card(pool, "P", max(balance, 1))
    leases = {}   # store -> (lease_id, remaining)
    n = 0
    for kind, store, amt in ops:
        n += 1
        s = f"S{store}"
        if kind == "lease" and s not in leases:
            d = ledger.grant_lease(pool, "P", f"L{n}", s, amt)
            if d.ok:
                leases[s] = [f"L{n}", d.amount]
        elif kind == "online":
            ledger.redeem_online(pool, "P", f"o{n}", amt, s)
        elif kind == "spend" and s in leases and leases[s][1] > 0:
            spend = leases[s][1] if amt > 2000 else min(amt, leases[s][1])   # often spend the whole lease
            ledger.ingest_batch(pool, [offline_redeem(f"e{n}", "P", spend, leases[s][0], s)])
            leases[s][1] -= spend
        elif kind == "release" and s in leases:
            ledger.release_lease(pool, leases.pop(s)[0])
        assert card(pool, "P")[2] <= config.GIFTCARD_OVERSPEND_LIMIT


def test_forty_cards_two_to_five_offline_stores(pool):
    rng = random.Random(7)
    for c in range(40):
        bal = rng.randint(500, 8000)
        ledger.issue_card(pool, f"C{c}", bal)
        stores = rng.sample(range(50), rng.randint(2, 5))
        grants = [(s, ledger.grant_lease(pool, f"C{c}", f"C{c}-L{s}", f"S{s}", 2500)) for s in stores]
        batch = [offline_redeem(f"C{c}-e{s}", f"C{c}", g.amount, f"C{c}-L{s}", f"S{s}") for s, g in grants if g.ok]
        rng.shuffle(batch)
        with ThreadPoolExecutor(5) as ex:
            list(ex.map(lambda e: ledger.ingest_batch(pool, [e]), batch))
        _, _, overspend = card(pool, f"C{c}")
        assert overspend <= config.GIFTCARD_OVERSPEND_LIMIT
        assert (overspend > 0) == bool(flags(pool, f"C{c}"))
