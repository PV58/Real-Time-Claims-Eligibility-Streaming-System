from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import typer
from kafka import KafkaConsumer, KafkaProducer
from pydantic import ValidationError

from shared.config import settings
from shared.logging import setup_logging
from shared.models import RawEligibilityEvent

from .dedup_store import InMemoryTTLStore
from .enrichment import ReferenceData


app = typer.Typer(no_args_is_help=True)
logger = logging.getLogger("processor")


def json_serializer(value: dict) -> bytes:
    return json.dumps(value, separators=(",", ":"), default=str).encode("utf-8")


def utc_iso_now() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


@app.command()
def run(
    bootstrap_servers: str = typer.Option(
        settings.kafka_bootstrap_servers, help="Kafka bootstrap servers."
    ),
    raw_topic: str = typer.Option(settings.kafka_raw_topic, help="Raw topic to consume."),
    curated_topic: str = typer.Option(
        "claims_eligibility_curated", help="Curated topic to produce."
    ),
    dlq_topic: str = typer.Option("claims_eligibility_dlq", help="DLQ topic to produce."),
    consumer_group: str = typer.Option("claims_processor_v1", help="Consumer group id."),
    members_csv: Path = typer.Option(Path("data/members.csv"), help="Members CSV."),
    providers_csv: Path = typer.Option(Path("data/providers.csv"), help="Providers CSV."),
    dedup_ttl_seconds: int = typer.Option(6 * 60 * 60, help="Dedup TTL seconds."),
):
    setup_logging()

    refs = ReferenceData(members_csv=members_csv, providers_csv=providers_csv)
    dedup = InMemoryTTLStore(ttl_seconds=dedup_ttl_seconds)

    consumer = KafkaConsumer(
        raw_topic,
        bootstrap_servers=bootstrap_servers,
        group_id=consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        key_deserializer=lambda b: b.decode("utf-8") if b else None,
        consumer_timeout_ms=1000,
    )

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=json_serializer,
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        linger_ms=25,
    )

    logger.info(
        "processor_start",
        extra={
            "bootstrap_servers": bootstrap_servers,
            "raw_topic": raw_topic,
            "curated_topic": curated_topic,
            "dlq_topic": dlq_topic,
            "consumer_group": consumer_group,
        },
    )

    while True:
        had_messages = False
        for msg in consumer:
            had_messages = True
            start = time.time()

            raw_payload: dict[str, Any] = msg.value
            trace = {
                "topic": msg.topic,
                "partition": msg.partition,
                "offset": msg.offset,
                "key": msg.key,
            }

            try:
                parsed = RawEligibilityEvent.model_validate(raw_payload)
                event_dict = parsed.model_dump(mode="json")
            except ValidationError as e:
                dlq = {
                    "error_type": "validation_error",
                    "error": str(e),
                    "failed_at": utc_iso_now(),
                    "kafka": trace,
                    "payload": raw_payload,
                }
                future = producer.send(dlq_topic, key=str(msg.key or "no_key"), value=dlq)
                future.get(timeout=5)
                consumer.commit()
                continue

            dedup_res = dedup.check_and_set(event_dict["event_id"])
            if dedup_res.is_duplicate:
                # For now we drop duplicates (still commit).
                logger.info("duplicate_dropped", extra={"event_id": event_dict["event_id"]})
                consumer.commit()
                continue

            enriched = refs.enrich(event_dict)
            enriched["processed_ts"] = utc_iso_now()
            enriched["processing_latency_ms"] = int((time.time() - start) * 1000)

            key = str(enriched.get("claim_id", msg.key or "no_key"))
            future = producer.send(curated_topic, key=key, value=enriched)
            future.get(timeout=5)
            consumer.commit()

        if not had_messages:
            time.sleep(0.25)


if __name__ == "__main__":
    app()

