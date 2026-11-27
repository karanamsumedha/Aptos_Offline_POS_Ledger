"""Validation and canonical form of incoming events.

Canonical form matters: duplicate detection compares a SHA-256 of the canonical payload,
so the same event re-sent with different JSON key order or timestamp offset is still a duplicate.
"""
import hashlib
import json
from datetime import datetime, timezone

TERMINAL_TYPES = {"sale", "return", "void", "giftcard_redeem", "loyalty_earn", "loyalty_burn"}
SYSTEM_TYPES = {"day_close", "giftcard_issue", "lease_grant", "lease_release", "giftcard_redeem_online"}


class InvalidEvent(ValueError):
    pass


def _req_str(ev, key):
    v = ev.get(key)
    if not isinstance(v, str) or not v:
        raise InvalidEvent(f"{key} must be a non-empty string")
    return v


def _req_int(ev, key, minimum):
    v = ev.get(key)
    # bool is a subclass of int; floats are rejected so money is never fractional.
    if not isinstance(v, int) or isinstance(v, bool) or v < minimum:
        raise InvalidEvent(f"{key} must be an integer >= {minimum} (minor units)")
    return v


def _req_ts(ev, key="occurred_at"):
    raw = ev.get(key)
    if not isinstance(raw, str):
        raise InvalidEvent(f"{key} must be an ISO-8601 string")
    try:
        ts = datetime.fromisoformat(raw)
    except ValueError as e:
        raise InvalidEvent(f"{key}: {e}") from None
    if ts.tzinfo is None:
        raise InvalidEvent(f"{key} must include a timezone offset")
    return ts.astimezone(timezone.utc).isoformat()


def normalize_terminal_event(raw: dict) -> dict:
    """Return the canonical dict for an event uploaded by a terminal, or raise InvalidEvent."""
    if not isinstance(raw, dict):
        raise InvalidEvent("event must be an object")
    t = raw.get("type")
    if t not in TERMINAL_TYPES:
        raise InvalidEvent(f"unknown type {t!r}")
    ev = {
        "event_id": _req_str(raw, "event_id"),
        "type": t,
        "store_id": _req_str(raw, "store_id"),
        "occurred_at": _req_ts(raw),
    }
    if raw.get("terminal_id") is not None:
        ev["terminal_id"] = _req_str(raw, "terminal_id")
    if t == "sale":
        ev["amount"] = _req_int(raw, "amount", 0)
    elif t == "return":
        ev["sale_ref"] = _req_str(raw, "sale_ref")
        ev["amount"] = _req_int(raw, "amount", 1)
    elif t == "void":
        ev["sale_ref"] = _req_str(raw, "sale_ref")
    elif t == "giftcard_redeem":
        if raw.get("mode", "offline") != "offline":
            raise InvalidEvent("terminal batches carry offline redemptions only; use the online API")
        ev["mode"] = "offline"
        ev["card_id"] = _req_str(raw, "card_id")
        ev["amount"] = _req_int(raw, "amount", 1)
        if raw.get("lease_id") is not None:
            ev["lease_id"] = _req_str(raw, "lease_id")
    elif t in ("loyalty_earn", "loyalty_burn"):
        ev["account_id"] = _req_str(raw, "account_id")
        ev["points"] = _req_int(raw, "points", 1)
    return ev


def canonical_json(ev: dict) -> str:
    return json.dumps(ev, sort_keys=True, separators=(",", ":"))


def payload_sha(ev: dict) -> str:
    return hashlib.sha256(canonical_json(ev).encode()).hexdigest()
