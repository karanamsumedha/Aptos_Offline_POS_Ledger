from datetime import date, datetime, timezone

from app import ledger
from tests.conftest import day, ret, sale, void

MON, TUE, WED = date(2026, 11, 23), date(2026, 11, 24), date(2026, 11, 25)


def test_late_event_becomes_linked_adjustment(pool):
    # Worked example: store 12 Monday closes; Monday 21:00 $4.50 arrives Tuesday 09:00.
    ledger.ingest_batch(pool, [sale("m1", 1000, ts="2026-11-23T12:00:00+05:30", store="12")])
    ledger.close_day(pool, "12", MON)
    before = day(pool, "12", MON)
    ledger.ingest_batch(pool, [sale("late", 450, ts="2026-11-23T21:00:00+05:30", store="12")])
    assert day(pool, "12", MON) == before                      # closed day untouched
    net, adj, closed = day(pool, "12", TUE)
    assert (net, adj, closed) == (450, 450, False)
    with pool.connection() as conn:
        assert conn.execute("SELECT origin_date, target_date, amount FROM adjustments WHERE cause_event_id='late'"
                            ).fetchone() == (MON, TUE, 450)


def test_void_of_sale_on_closed_day_adjusts_next_open_day(pool):
    ledger.ingest_batch(pool, [sale("s", 800)])
    ledger.close_day(pool, "S1", MON)
    ledger.ingest_batch(pool, [void("v", "s", ts="2026-11-24T10:00:00+05:30")])
    assert day(pool, "S1", MON)[0] == 800
    assert day(pool, "S1", TUE)[0] == -800


def test_post_void_lands_on_sale_day_when_closer_lags(pool):
    # Void happens Tuesday 03:00 but Monday has not been closed yet (closer behind): it must cancel Monday's sale.
    ledger.ingest_batch(pool, [sale("s", 800, ts="2026-11-23T20:00:00+05:30")])
    ledger.ingest_batch(pool, [void("v", "s", ts="2026-11-24T03:00:00+05:30")])
    assert day(pool, "S1", MON)[0] == 0
    assert day(pool, "S1", TUE) is None


def test_orphan_return_resolved_after_its_day_closed(pool):
    ledger.ingest_batch(pool, [ret("r", "s-late", 300)])          # Monday return, sale unknown
    ledger.close_day(pool, "S1", MON)
    ledger.ingest_batch(pool, [sale("s-late", 1000, ts="2026-11-23T10:00:00+05:30")])
    # Both effects belong to closed Monday -> both land on Tuesday as adjustments.
    assert day(pool, "S1", MON)[0] == 0
    assert day(pool, "S1", TUE)[:2] == (700, 700)


def test_closing_a_later_day_closes_earlier_ones(pool):
    ledger.ingest_batch(pool, [sale("a", 1, ts="2026-11-23T10:00:00+05:30")])
    ledger.close_day(pool, "S1", TUE)
    assert day(pool, "S1", MON)[2] is True
    ledger.ingest_batch(pool, [sale("late", 5, ts="2026-11-23T11:00:00+05:30")])
    assert day(pool, "S1", WED)[0] == 5


def test_close_is_idempotent_and_closer_uses_wall_clock(pool):
    ledger.ingest_batch(pool, [sale("a", 1, ts="2026-11-23T10:00:00+05:30")])
    # 01:59 Tuesday local: Monday still open
    assert ledger.close_due(pool, datetime(2026, 11, 23, 20, 29, tzinfo=timezone.utc)) == 0
    # 02:00 Tuesday local: Monday closes, twice is harmless
    assert ledger.close_due(pool, datetime(2026, 11, 23, 20, 30, tzinfo=timezone.utc)) == 1
    assert ledger.close_due(pool, datetime(2026, 11, 23, 20, 31, tzinfo=timezone.utc)) == 0
    assert ledger.close_day(pool, "S1", MON) == "duplicate"
    assert day(pool, "S1", MON)[2] is True
