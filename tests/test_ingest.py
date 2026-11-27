"""Exactly-once effects, ordering, orphans, and atomic batches."""
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date

from app import ledger
from tests.conftest import day, ret, sale, void

MON = date(2026, 11, 23)


def test_duplicate_event_counted_once(pool):
    # Worked example: e-101 ($12.50) arrives three times.
    for _ in range(3):
        ledger.ingest_batch(pool, [sale("e-101", 1250)])
    assert day(pool, "S1", MON)[0] == 1250


def test_duplicate_inside_one_batch(pool):
    r = ledger.ingest_batch(pool, [sale("e-1", 500), sale("e-1", 500)])
    assert [x["status"] for x in r["results"]] == ["applied", "duplicate"]
    assert day(pool, "S1", MON)[0] == 500


def test_same_id_different_payload_is_conflict_not_applied(pool):
    ledger.ingest_batch(pool, [sale("e-1", 500)])
    r = ledger.ingest_batch(pool, [sale("e-1", 9999)])
    assert r["results"][0]["status"] == "conflict"
    assert day(pool, "S1", MON)[0] == 500


def test_equivalent_timestamp_offsets_are_duplicates(pool):
    ledger.ingest_batch(pool, [sale("e-1", 500, ts="2026-11-23T15:00:00+05:30")])
    r = ledger.ingest_batch(pool, [sale("e-1", 500, ts="2026-11-23T09:30:00+00:00")])
    assert r["results"][0]["status"] == "duplicate"


def test_concurrent_replays_of_same_batch_apply_once(pool):
    batch = [sale(f"e-{i}", 100) for i in range(50)]
    with ThreadPoolExecutor(8) as ex:
        list(ex.map(lambda _: ledger.ingest_batch(pool, batch), range(16)))
    assert day(pool, "S1", MON)[0] == 5000


def test_void_before_sale(pool):
    # Worked example: void v-7 uploaded before s-40.
    r = ledger.ingest_batch(pool, [void("v-7", "s-40")])
    assert r["results"][0]["status"] == "parked"
    ledger.ingest_batch(pool, [sale("s-40", 700)])
    assert day(pool, "S1", MON)[0] == 0


def test_orphan_return_parked_then_resolved(pool):
    ledger.ingest_batch(pool, [ret("r-9", "s-55", 300)])
    with pool.connection() as conn:
        assert conn.execute("SELECT count(*) FROM parked").fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM store_day_totals").fetchone()[0] == 0
    ledger.ingest_batch(pool, [sale("s-55", 1000)])
    assert day(pool, "S1", MON)[0] == 700
    with pool.connection() as conn:
        assert conn.execute("SELECT count(*) FROM parked").fetchone()[0] == 0


def test_invalid_events_rejected_money_must_be_integer(pool):
    bad = sale("e-1", 12.5)
    r = ledger.ingest_batch(pool, [bad, sale("e-2", 100), {"type": "sale"}])
    assert [x["status"] for x in r["results"]] == ["invalid", "applied", "invalid"]


def test_business_day_boundary_0159_belongs_to_previous_day(pool):
    ledger.ingest_batch(pool, [sale("a", 100, ts="2026-11-24T01:59:59+05:30"),
                               sale("b", 200, ts="2026-11-24T02:00:00+05:30")])
    assert day(pool, "S1", MON)[0] == 100
    assert day(pool, "S1", date(2026, 11, 24))[0] == 200


def test_reader_never_sees_half_a_batch(pool):
    """Each batch books +1 to P1 and +1 to P2. A reader must always see P1 == P2."""
    stop = threading.Event()
    mismatches = []

    def reader():
        with pool.connection() as conn:
            while not stop.is_set():
                rows = dict(conn.execute("SELECT store_id, SUM(net) FROM store_day_totals "
                                         "WHERE store_id IN ('P1','P2') GROUP BY store_id").fetchall())
                if rows.get("P1", 0) != rows.get("P2", 0):
                    mismatches.append(rows)

    t = threading.Thread(target=reader)
    t.start()
    for i in range(200):
        ledger.ingest_batch(pool, [sale(f"p1-{i}", 1, store="P1"), sale(f"p2-{i}", 1, store="P2")])
    stop.set()
    t.join()
    assert mismatches == []
