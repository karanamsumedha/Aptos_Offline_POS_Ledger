import os
from zoneinfo import ZoneInfo

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/ledger")
BUSINESS_TZ = ZoneInfo(os.environ.get("BUSINESS_TZ", "Asia/Kolkata"))
DAY_CLOSE_HOUR = int(os.environ.get("DAY_CLOSE_HOUR", "2"))

# Gift cards (minor units)
GIFTCARD_LEASE_MAX = int(os.environ.get("GIFTCARD_LEASE_MAX", "2500"))          # L: max per (card, store) lease
GIFTCARD_OVERSPEND_LIMIT = int(os.environ.get("GIFTCARD_OVERSPEND_LIMIT", "2000"))  # H: hard overspend bound

CLOSER_ENABLED = os.environ.get("CLOSER_ENABLED", "1") == "1"
CLOSER_INTERVAL_S = float(os.environ.get("CLOSER_INTERVAL_S", "60"))

POOL_MAX = int(os.environ.get("POOL_MAX", "20"))

# Single writer lock key: every write transaction takes it first, so log seq == apply order.
LEDGER_LOCK_KEY = 7243001
