"""Minimal Koios REST client used by the pre-upload data checks.

Koios regularly answers 504 (connection pool exhausted) under load, so every
request is retried with backoff. Results that do not change once a day or
epoch is over are cached per process, so the daily tables of one day share a
single block listing.
"""

import logging
import os
import threading
import time
from datetime import datetime, timezone
from typing import Callable, Dict, Optional

import requests

logger = logging.getLogger("yaci_s3.koios")

DEFAULT_BASE_URL = "https://api.koios.rest/api/v1"
PAGE_SIZE = 1000          # Koios caps responses at 1000 rows
MAX_ATTEMPTS = 6
REQUEST_TIMEOUT = 60


class KoiosUnavailable(Exception):
    """Koios could not be reached or kept failing after all retries."""


class KoiosClient:
    def __init__(
        self,
        base_url: Optional[str] = None,
        api_token: Optional[str] = None,
        session: Optional[requests.Session] = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.base_url = (base_url or os.getenv("KOIOS_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")
        self.session = session or requests.Session()
        token = api_token if api_token is not None else os.getenv("KOIOS_API_TOKEN", "")
        if token:
            self.session.headers["Authorization"] = f"Bearer {token}"
        self._sleep = sleep
        self._lock = threading.Lock()
        self._day_cache: Dict[str, Dict[int, int]] = {}
        self._epoch_info_cache: Dict[int, Optional[dict]] = {}
        self._totals_cache: Dict[int, Optional[dict]] = {}

    def _get(self, path: str, params) -> list:
        last_error = "unknown error"
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                resp = self.session.get(f"{self.base_url}/{path}", params=params, timeout=REQUEST_TIMEOUT)
                if resp.status_code == 200:
                    return resp.json()
                last_error = f"HTTP {resp.status_code}"
            except (requests.RequestException, ValueError) as e:
                last_error = str(e)
            if attempt < MAX_ATTEMPTS:
                delay = min(5 * attempt, 30)
                logger.warning("Koios %s failed (%s), retry %d/%d in %ds",
                               path, last_error, attempt, MAX_ATTEMPTS - 1, delay)
                self._sleep(delay)
        raise KoiosUnavailable(f"Koios /{path} failed after {MAX_ATTEMPTS} attempts: {last_error}")

    def blocks_for_day(self, day: str) -> Dict[int, int]:
        """Return {block_height: tx_count} for every block with block_time on `day` (UTC)."""
        with self._lock:
            if day in self._day_cache:
                return self._day_cache[day]

        start = int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())
        end = start + 86400
        blocks: Dict[int, int] = {}
        offset = 0
        while True:
            rows = self._get("blocks", [
                ("block_time", f"gte.{start}"),
                ("block_time", f"lt.{end}"),
                ("select", "block_height,tx_count"),
                ("order", "block_height.asc"),
                ("offset", offset),
                ("limit", PAGE_SIZE),
            ])
            for row in rows:
                blocks[int(row["block_height"])] = int(row["tx_count"])
            if len(rows) < PAGE_SIZE:
                break
            offset += PAGE_SIZE

        if not blocks:
            raise KoiosUnavailable(f"Koios returned no blocks for {day}")

        with self._lock:
            self._day_cache[day] = blocks
        return blocks

    def epoch_info(self, epoch: int) -> Optional[dict]:
        """Koios /epoch_info row for `epoch`, or None if Koios has no row yet."""
        with self._lock:
            if epoch in self._epoch_info_cache:
                return self._epoch_info_cache[epoch]
        rows = self._get("epoch_info", {"_epoch_no": epoch})
        result = rows[0] if rows else None
        with self._lock:
            self._epoch_info_cache[epoch] = result
        return result

    def totals(self, epoch: int) -> Optional[dict]:
        """Koios /totals row (ADA pots) for `epoch`, or None if not available."""
        with self._lock:
            if epoch in self._totals_cache:
                return self._totals_cache[epoch]
        rows = self._get("totals", {"_epoch_no": epoch})
        result = rows[0] if rows else None
        with self._lock:
            self._totals_cache[epoch] = result
        return result
