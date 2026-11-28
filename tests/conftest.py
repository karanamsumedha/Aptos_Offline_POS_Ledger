import os

import pytest

os.environ.setdefault("BUSINESS_TZ", "Asia/Kolkata")
TEST_DSN = os.environ.get("TEST_DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/ledger_test")

from app import projector  # noqa: E402
from app.db import make_pool  # noqa: E402


@pytest.fixture(scope="session")
def pool():
    p = make_pool(TEST_DSN, max_size=30)
    yield p
    p.close()


def wipe(pool):
    with pool.connection() as conn:
        conn.execute("TRUNCATE events_log, event_conflicts, online_declines, " + ", ".join(projector.READ_MODEL_TABLES)
                     + " RESTART IDENTITY")


@pytest.fixture(autouse=True)
def clean(pool):
    wipe(pool)
    yield


# ------------------------------------------------------------- event builders (amounts in minor units)

def sale(eid, amount, ts="2026-11-23T15:00:00+05:30", store="S1"):
    return {"event_id": eid, "type": "sale", "store_id": store, "terminal_id": "T1", "occurred_at": ts, "amount": amount}


def ret(eid, sale_ref, amount, ts="2026-11-23T16:00:00+05:30", store="S1"):
    return {"event_id": eid, "type": "return", "store_id": store, "occurred_at": ts, "sale_ref": sale_ref,
            "amount": amount}


def void(eid, sale_ref, ts="2026-11-23T15:01:00+05:30", store="S1"):
    return {"event_id": eid, "type": "void", "store_id": store, "occurred_at": ts, "sale_ref": sale_ref}


def offline_redeem(eid, card, amount, lease_id, store, ts="2026-11-23T12:00:00+05:30"):
    return {"event_id": eid, "type": "giftcard_redeem", "store_id": store, "occurred_at": ts, "card_id": card,
            "amount": amount, "lease_id": lease_id}


def loyalty(eid, kind, account, points, store, ts="2026-11-23T12:00:00+05:30"):
    return {"event_id": eid, "type": f"loyalty_{kind}", "store_id": store, "occurred_at": ts,
            "account_id": account, "points": points}


def day(pool, store, d):
    with pool.connection() as conn:
        row = conn.execute("SELECT net, adjustments_in, closed FROM store_day_totals WHERE store_id=%s AND "
                           "business_date=%s", (store, d)).fetchone()
    return row
