-- Source of truth: append-only event log. Never updated, never deleted.
CREATE TABLE IF NOT EXISTS events_log (
    seq          BIGSERIAL PRIMARY KEY,
    event_id     TEXT        NOT NULL UNIQUE,
    type         TEXT        NOT NULL,
    store_id     TEXT,
    occurred_at  TIMESTAMPTZ,
    payload      JSONB       NOT NULL,
    payload_sha  TEXT        NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now()   -- diagnostic only; projector never reads it
);

CREATE TABLE IF NOT EXISTS event_conflicts (
    event_id     TEXT        NOT NULL,
    payload_sha  TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, payload_sha)
);

-- Declined online gift-card redemptions. A decline changes no money, so it is not an event and not a read
-- model; it is kept so that a retried request with the same redemption_id gets the same answer back.
CREATE TABLE IF NOT EXISTS online_declines (
    redemption_id TEXT PRIMARY KEY,
    card_id       TEXT   NOT NULL,
    amount        BIGINT NOT NULL,
    status        TEXT   NOT NULL,
    detail        TEXT   NOT NULL,
    declined_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------- Read models (rebuildable from events_log) ----------------
CREATE TABLE IF NOT EXISTS sales (
    sale_id       TEXT PRIMARY KEY,
    store_id      TEXT   NOT NULL,
    business_date DATE   NOT NULL,
    amount        BIGINT NOT NULL,
    voided        BOOLEAN NOT NULL DEFAULT FALSE,
    returned      BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS parked (
    seq          BIGINT PRIMARY KEY,
    event_id     TEXT NOT NULL,
    type         TEXT NOT NULL,
    ref_sale_id  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS parked_ref_idx ON parked (ref_sale_id);

CREATE TABLE IF NOT EXISTS store_day_totals (
    store_id        TEXT   NOT NULL,
    business_date   DATE   NOT NULL,
    sales           BIGINT NOT NULL DEFAULT 0,
    returns         BIGINT NOT NULL DEFAULT 0,
    voids           BIGINT NOT NULL DEFAULT 0,
    adjustments_in  BIGINT NOT NULL DEFAULT 0,
    net             BIGINT NOT NULL DEFAULT 0,
    event_count     BIGINT NOT NULL DEFAULT 0,
    closed          BOOLEAN NOT NULL DEFAULT FALSE,
    closed_seq      BIGINT,
    PRIMARY KEY (store_id, business_date)
);

-- Closing day D closes every earlier day of that store too, so "closed" is a per-store watermark.
CREATE TABLE IF NOT EXISTS store_close_watermark (
    store_id        TEXT PRIMARY KEY,
    closed_through  DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS adjustments (
    cause_event_id TEXT   NOT NULL,
    store_id       TEXT   NOT NULL,
    origin_date    DATE   NOT NULL,
    target_date    DATE   NOT NULL,
    amount         BIGINT NOT NULL,
    PRIMARY KEY (cause_event_id, store_id, origin_date)
);

CREATE TABLE IF NOT EXISTS giftcards (
    card_id          TEXT PRIMARY KEY,
    funded           BIGINT NOT NULL DEFAULT 0,
    redeemed_online  BIGINT NOT NULL DEFAULT 0,
    redeemed_offline BIGINT NOT NULL DEFAULT 0,
    reserved         BIGINT NOT NULL DEFAULT 0,   -- unspent part of active leases (R)
    overspend        BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS giftcard_leases (
    lease_id  TEXT PRIMARY KEY,
    card_id   TEXT   NOT NULL,
    store_id  TEXT   NOT NULL,
    amount    BIGINT NOT NULL,
    spent     BIGINT NOT NULL DEFAULT 0,
    active    BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS giftcard_flags (
    card_id   TEXT   NOT NULL,
    kind      TEXT   NOT NULL,      -- overspend | lease_violation
    event_id  TEXT   NOT NULL,
    amount    BIGINT NOT NULL,
    PRIMARY KEY (card_id, kind, event_id)
);

CREATE TABLE IF NOT EXISTS loyalty_counters (     -- PN-counter, one cell per (account, store)
    account_id TEXT   NOT NULL,
    store_id   TEXT   NOT NULL,
    earned     BIGINT NOT NULL DEFAULT 0,
    burned     BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (account_id, store_id)
);

CREATE TABLE IF NOT EXISTS loyalty_flags (
    account_id    TEXT   NOT NULL,
    event_id      TEXT   NOT NULL,
    balance_after BIGINT NOT NULL,
    PRIMARY KEY (account_id, event_id)
);

CREATE TABLE IF NOT EXISTS anomalies (
    event_id TEXT NOT NULL,
    kind     TEXT NOT NULL,
    detail   TEXT NOT NULL,
    PRIMARY KEY (event_id, kind)
);
