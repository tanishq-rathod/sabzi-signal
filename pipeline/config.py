"""Settings for the whole project. Change the commodity list here."""

from __future__ import annotations

import os
from pathlib import Path

# Exact names as they appear in the API. The API's commodity filter matches words
# ("Potato" also returns "Sweet Potato"), so these exact names are applied in our code.
COMMODITIES = ["Tomato", "Onion", "Potato", "Green Chilli", "Garlic"]

# Wholesale modal prices (Rs per kg) outside these ranges get a quality warning.
# Deliberately wide: they catch placeholders and unit mistakes (Rs 0.01, or a
# per-kg price entered as per-quintal), not genuine price spikes.
PLAUSIBLE_RS_PER_KG = {
    "Tomato": (1, 200),
    "Onion": (1, 200),
    "Potato": (1, 100),
    "Green Chilli": (2, 400),
    "Garlic": (5, 800),
}
# Warn if a day's row count is this far from the same weekday in recent weeks.
ROW_COUNT_TOLERANCE = 0.4

API_BASE_URL = "https://api.data.gov.in/resource/"
DAILY_RESOURCE_ID = "9ef84268-d588-465a-a308-a864a43d0070"
HISTORY_RESOURCE_ID = "35985678-0d79-46b4-9ed6-6f13308a1d24"

# The API gave no response to the default "python-requests" User-Agent (docs/incidents/).
USER_AGENT = "sabzi-signal/0.1 (portfolio data project)"
TIMEOUT_SECONDS = 30
PAUSE_SECONDS = 0.5  # gap between calls, to go easy on a free public API
MAX_ATTEMPTS = 5
PAGE_SIZE = 1000  # the API's maximum

# State names exactly as the API spells them (seen in Stage 0, Dec 2026). Used to
# split a request that has more than PAGE_SIZE rows. If a new name appears, the
# collector's completeness check fails and tells us, so it can be added here.
STATES = [
    "Andaman and Nicobar",
    "Andhra Pradesh",
    "Assam",
    "Bihar",
    "Chandigarh",
    "Chattisgarh",
    "Goa",
    "Gujarat",
    "Haryana",
    "Himachal Pradesh",
    "Jammu and Kashmir",
    "Karnataka",
    "Keralam",
    "Madhya Pradesh",
    "Maharashtra",
    "Manipur",
    "NCT of Delhi",
    "Nagaland",
    "Odisha",
    "Pondicherry",
    "Punjab",
    "Rajasthan",
    "Tamil Nadu",
    "Telangana",
    "Tripura",
    "Uttar Pradesh",
    "Uttarakhand",
    "West Bengal",
]

REPO_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = REPO_ROOT / "data" / "raw"
SQL_DIR = REPO_ROOT / "sql"


def setting(name: str, default: str = "") -> str:
    """A setting from the environment first, else from .env in the repo root.

    Reads .env by hand instead of adding python-dotenv for a few values.
    """
    if os.environ.get(name):
        return os.environ[name]
    env_file = REPO_ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            key, sep, value = line.partition("=")
            if sep and key.strip() == name:
                return value.strip().strip("'\"")
    return default


def api_key() -> str:
    key = setting("DATA_GOV_API_KEY")
    if not key or key == "your_key_here":
        raise SystemExit("No API key. Copy .env.example to .env and set DATA_GOV_API_KEY.")
    return key


def db_params(dbname: str | None = None) -> dict[str, str]:
    """Connection settings for the warehouse, or another database on the same server.

    Separate values rather than one URL, so a password with '@' or '/' still works.
    """
    password = setting("POSTGRES_PASSWORD")
    if not password:
        raise SystemExit("No POSTGRES_PASSWORD. See .env.example.")
    return {
        "host": setting("POSTGRES_HOST", "localhost"),
        "port": setting("POSTGRES_PORT", "5433"),
        "dbname": dbname or setting("POSTGRES_DB", "sabzi"),
        "user": setting("POSTGRES_USER", "sabzi"),
        "password": password,
    }
