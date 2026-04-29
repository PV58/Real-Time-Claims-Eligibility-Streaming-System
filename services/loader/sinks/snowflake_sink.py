from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

import snowflake.connector


def utc_now() -> datetime:
    return datetime.now(tz=timezone.utc)


@dataclass(frozen=True)
class SnowflakeConfig:
    account: str
    user: str
    password: str
    warehouse: str
    database: str
    schema: str
    role: Optional[str] = None

    table_events: str = "CURATED_CLAIMS_ELIGIBILITY_EVENTS"
    table_dlq: str = "DEAD_LETTER_EVENTS"


class SnowflakeSink:
    """
    Simple Snowflake sink using INSERTs for demo purposes.

    Production upgrade: stage JSON to S3/internal stage + COPY INTO, then MERGE for idempotency.
    """

    def __init__(self, cfg: SnowflakeConfig):
        self.cfg = cfg

    def _connect(self):
        return snowflake.connector.connect(
            account=self.cfg.account,
            user=self.cfg.user,
            password=self.cfg.password,
            warehouse=self.cfg.warehouse,
            database=self.cfg.database,
            schema=self.cfg.schema,
            role=self.cfg.role,
        )

    def write_many_events(self, rows: Iterable[dict[str, Any]]) -> int:
        rows_list = list(rows)
        if not rows_list:
            return 0

        now = utc_now().isoformat()
        payloads = [
            (
                str(r.get("event_id")),
                str(r.get("event_type")),
                str(r.get("claim_id")),
                str(r.get("member_id")),
                str(r.get("provider_id")),
                str(r.get("payer_id")),
                str(r.get("event_ts")),
                str(r.get("processed_ts")),
                json.dumps(r, separators=(",", ":"), default=str),
                now,
            )
            for r in rows_list
        ]

        sql = f"""
INSERT INTO {self.cfg.table_events}
  (EVENT_ID, EVENT_TYPE, CLAIM_ID, MEMBER_ID, PROVIDER_ID, PAYER_ID, EVENT_TS, PROCESSED_TS, PAYLOAD_JSON, INGESTED_AT)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,PARSE_JSON(%s),%s)
"""

        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.executemany(sql, payloads)
            conn.commit()

        return len(rows_list)

