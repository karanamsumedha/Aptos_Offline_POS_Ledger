import logging
import os
import threading
from contextlib import asynccontextmanager
from datetime import date, datetime

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, StrictInt

from app import config, ledger
from app.db import make_pool

log = logging.getLogger("ledger")
STATE: dict = {}


def _closer_loop(stop: threading.Event):
    while not stop.wait(config.CLOSER_INTERVAL_S):
        try:
            n = ledger.close_due(STATE["pool"])
            if n:
                log.info("closer: closed %d store-days", n)
        except Exception:   # keep the loop alive; next tick retries (close ids are idempotent)
            log.exception("closer tick failed")


@asynccontextmanager
async def lifespan(_app):
    STATE["pool"] = make_pool()
    stop = threading.Event()
    if config.CLOSER_ENABLED:
        threading.Thread(target=_closer_loop, args=(stop,), daemon=True).start()
    yield
    stop.set()
    STATE["pool"].close()


app = FastAPI(title="POS ledger", lifespan=lifespan)


def pool():
    return STATE["pool"]


# ---------------------------------------------------------------- models

class Batch(BaseModel):
    batch_id: str | None = None
    events: list[dict] = Field(max_length=5000)


class CloseReq(BaseModel):
    store_id: str
    business_date: date


class IssueReq(BaseModel):
    card_id: str
    amount: StrictInt = Field(gt=0)
    issue_id: str | None = None


class RedeemReq(BaseModel):
    redemption_id: str
    amount: StrictInt = Field(gt=0)
    store_id: str | None = None


class LeaseReq(BaseModel):
    lease_id: str
    store_id: str
    requested: StrictInt = Field(gt=0)


def _decision(d: ledger.Decision, ok_code=201):
    body = {"status": d.status, "amount": d.amount}
    if d.detail:
        body["detail"] = d.detail
    if d.ok:
        return JSONResponse(body, status_code=200 if d.status == "duplicate" else ok_code)
    return JSONResponse(body, status_code=404 if d.status.startswith("unknown") else 409)


# ---------------------------------------------------------------- ingest

@app.post("/events/batch")
def ingest(batch: Batch):
    return ledger.ingest_batch(pool(), batch.events)


# ---------------------------------------------------------------- queries (single statement = one snapshot)

@app.get("/totals")
def totals(store_id: list[str] = Query(default=[]), business_date: date | None = None):
    sql = ("SELECT store_id, business_date, sales, returns, voids, adjustments_in, net, event_count, closed "
           "FROM store_day_totals WHERE (%(stores)s::text[] = '{}' OR store_id = ANY(%(stores)s)) "
           "AND (%(d)s::date IS NULL OR business_date = %(d)s) ORDER BY store_id, business_date")
    with pool().connection() as conn:
        rows = conn.execute(sql, {"stores": store_id, "d": business_date}).fetchall()
    cols = ["store_id", "business_date", "sales", "returns", "voids", "adjustments_in", "net", "event_count", "closed"]
    return [dict(zip(cols, r)) for r in rows]


@app.get("/totals/by-store")
def totals_by_store(store_id: list[str] = Query(default=[])):
    with pool().connection() as conn:
        rows = conn.execute(
            "SELECT store_id, SUM(net)::bigint FROM store_day_totals WHERE store_id = ANY(%s) GROUP BY store_id",
            (store_id,),
        ).fetchall()
    out = {s: 0 for s in store_id}
    out.update({s: n for s, n in rows})
    return out


@app.get("/stores/{store_id}/days/{business_date}")
def store_day(store_id: str, business_date: date):
    with pool().connection() as conn, conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        row = conn.execute(
            "SELECT sales, returns, voids, adjustments_in, net, event_count, closed FROM store_day_totals "
            "WHERE store_id = %s AND business_date = %s", (store_id, business_date)).fetchone()
        if row is None:
            raise HTTPException(404, "no activity for that store-day")
        adj_in = conn.execute(
            "SELECT cause_event_id, origin_date, amount FROM adjustments WHERE store_id = %s AND target_date = %s "
            "ORDER BY cause_event_id", (store_id, business_date)).fetchall()
        adj_out = conn.execute(
            "SELECT cause_event_id, target_date, amount FROM adjustments WHERE store_id = %s AND origin_date = %s "
            "ORDER BY cause_event_id", (store_id, business_date)).fetchall()
    keys = ["sales", "returns", "voids", "adjustments_in", "net", "event_count", "closed"]
    return {
        "store_id": store_id, "business_date": business_date, **dict(zip(keys, row)),
        "adjustments_booked_here": [{"cause_event_id": c, "origin_date": o, "amount": a} for c, o, a in adj_in],
        "late_events_booked_elsewhere": [{"cause_event_id": c, "target_date": t, "amount": a} for c, t, a in adj_out],
    }


@app.get("/totals/hash")
def totals_hash():
    return ledger.hashes(pool())


@app.get("/parked")
def parked():
    with pool().connection() as conn:
        rows = conn.execute("SELECT event_id, type, ref_sale_id FROM parked ORDER BY seq").fetchall()
    return [{"event_id": e, "type": t, "waiting_for_sale": r} for e, t, r in rows]


@app.get("/conflicts")
def conflicts():
    with pool().connection() as conn:
        rows = conn.execute("SELECT event_id, payload FROM event_conflicts ORDER BY event_id").fetchall()
    return [{"event_id": e, "rejected_payload": p} for e, p in rows]


@app.get("/anomalies")
def anomalies():
    with pool().connection() as conn:
        rows = conn.execute("SELECT event_id, kind, detail FROM anomalies ORDER BY event_id, kind").fetchall()
    return [{"event_id": e, "kind": k, "detail": d} for e, k, d in rows]


# ---------------------------------------------------------------- gift cards

@app.post("/giftcards")
def issue(req: IssueReq):
    return _decision(ledger.issue_card(pool(), req.card_id, req.amount, req.issue_id))


@app.post("/giftcards/{card_id}/redeem")
def redeem(card_id: str, req: RedeemReq):
    return _decision(ledger.redeem_online(pool(), card_id, req.redemption_id, req.amount, req.store_id))


@app.post("/giftcards/{card_id}/leases")
def lease(card_id: str, req: LeaseReq):
    return _decision(ledger.grant_lease(pool(), card_id, req.lease_id, req.store_id, req.requested))


@app.post("/giftcards/leases/{lease_id}/release")
def release(lease_id: str):
    return _decision(ledger.release_lease(pool(), lease_id), ok_code=200)


@app.get("/giftcards/flags")
def giftcard_flags():
    with pool().connection() as conn:
        rows = conn.execute(
            "SELECT card_id, kind, event_id, amount FROM giftcard_flags ORDER BY card_id, kind, event_id").fetchall()
    return [{"card_id": c, "kind": k, "event_id": e, "amount": a} for c, k, e, a in rows]


@app.get("/giftcards/{card_id}")
def giftcard(card_id: str):
    with pool().connection() as conn:
        row = conn.execute(
            "SELECT funded, redeemed_online, redeemed_offline, reserved, overspend FROM giftcards WHERE card_id = %s",
            (card_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "unknown card")
        leases = conn.execute(
            "SELECT lease_id, store_id, amount, spent, active FROM giftcard_leases WHERE card_id = %s ORDER BY lease_id",
            (card_id,)).fetchall()
    funded, on, off, reserved, overspend = row
    balance = funded - on - off
    return {
        "card_id": card_id, "funded": funded, "redeemed_online": on, "redeemed_offline": off,
        "balance": balance, "reserved_by_leases": reserved, "available_online": max(0, balance - reserved),
        "overspend": overspend, "overspend_limit": config.GIFTCARD_OVERSPEND_LIMIT,
        "leases": [dict(zip(["lease_id", "store_id", "amount", "spent", "active"], l)) for l in leases],
    }


# ---------------------------------------------------------------- loyalty

@app.get("/loyalty/{account_id}")
def loyalty(account_id: str):
    with pool().connection() as conn:
        rows = conn.execute(
            "SELECT store_id, earned, burned FROM loyalty_counters WHERE account_id = %s ORDER BY store_id",
            (account_id,)).fetchall()
        flags = conn.execute(
            "SELECT event_id, balance_after FROM loyalty_flags WHERE account_id = %s ORDER BY event_id",
            (account_id,)).fetchall()
    balance = sum(e - b for _, e, b in rows)
    return {
        "account_id": account_id, "balance": balance,
        "status": "in_debt" if balance < 0 else "ok",
        "burn_allowed": balance > 0,          # policy: no burns while in debt; earns repay the debt first
        "per_store": [{"store_id": s, "earned": e, "burned": b} for s, e, b in rows],
        "negative_balance_events": [{"event_id": e, "balance_after": b} for e, b in flags],
    }


# ---------------------------------------------------------------- admin

@app.post("/admin/days/close")
def admin_close(req: CloseReq):
    return {"status": ledger.close_day(pool(), req.store_id, req.business_date)}


@app.post("/admin/close-due")
def admin_close_due(now: datetime | None = None):
    return {"closed": ledger.close_due(pool(), now)}


@app.post("/admin/rebuild")
def admin_rebuild():
    return ledger.rebuild(pool())


@app.get("/health")
def health():
    with pool().connection() as conn:
        conn.execute("SELECT 1")
    return {"ok": True, "replica": os.environ.get("REPLICA_NAME", "local")}
