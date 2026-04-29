from __future__ import annotations

import time
from dataclasses import dataclass


@dataclass
class DedupResult:
    is_duplicate: bool


class InMemoryTTLStore:
    """
    MVP dedup store for local demos.

    Production swap: Redis (SETNX + EXPIRE) or Postgres unique constraint.
    """

    def __init__(self, *, ttl_seconds: int = 6 * 60 * 60):
        self.ttl_seconds = ttl_seconds
        self._seen: dict[str, float] = {}

    def check_and_set(self, key: str) -> DedupResult:
        now = time.time()
        self._gc(now)

        expires_at = self._seen.get(key)
        if expires_at is not None and expires_at > now:
            return DedupResult(is_duplicate=True)

        self._seen[key] = now + self.ttl_seconds
        return DedupResult(is_duplicate=False)

    def _gc(self, now: float) -> None:
        if len(self._seen) < 50_000:
            return
        self._seen = {k: v for k, v in self._seen.items() if v > now}

