from datetime import date, datetime, timedelta

from app import config


def business_date(ts: datetime) -> date:
    """A business day runs 02:00 -> 02:00 local time, so 01:59 Tuesday belongs to Monday."""
    local = ts.astimezone(config.BUSINESS_TZ)
    return (local - timedelta(hours=config.DAY_CLOSE_HOUR)).date()


def parse_ts(s: str) -> datetime:
    return datetime.fromisoformat(s)
