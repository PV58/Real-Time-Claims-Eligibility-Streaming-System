from __future__ import annotations

import json
import logging
import random
import time
from datetime import date, timedelta
from typing import Optional
from uuid import uuid4

import typer
from kafka import KafkaProducer
from pydantic import ValidationError
from rich import print

from shared.config import settings
from shared.logging import setup_logging
from shared.models import RawEligibilityEvent, utc_now


app = typer.Typer(no_args_is_help=True)
logger = logging.getLogger("producer")


SERVICE_TYPES = ["office_visit", "lab", "imaging", "er", "inpatient"]
DIAGNOSIS_CODES = ["E11.9", "I10", "J06.9", "M54.5", "R07.9"]
PROCEDURE_CODES = ["99213", "80053", "93000", "71046", "45378"]
PAYER_IDS = ["PAY-001", "PAY-002", "PAY-003"]


def make_id(prefix: str, width: int = 10) -> str:
    return f"{prefix}-{random.randint(0, 10**width - 1):0{width}d}"


def build_event(*, source: str) -> RawEligibilityEvent:
    service_date = date.today() - timedelta(days=random.randint(0, 30))

    return RawEligibilityEvent(
        event_id=str(uuid4()),
        event_type="eligibility_check_requested",
        event_ts=utc_now(),
        source=source,
        claim_id=make_id("CLM"),
        member_id=make_id("MBR"),
        provider_id=make_id("PRV"),
        payer_id=random.choice(PAYER_IDS),
        service_date=service_date,
        service_type=random.choice(SERVICE_TYPES),  # type: ignore[arg-type]
        amount=round(random.uniform(25, 2500), 2),
        diagnosis_code=random.choice(DIAGNOSIS_CODES),
        procedure_code=random.choice(PROCEDURE_CODES),
    )


def corrupt_event_dict(d: dict) -> dict:
    # Create a few common “bad data” patterns for DLQ/validation tests.
    mutation = random.choice(["missing_field", "wrong_type", "garbage"])
    if mutation == "missing_field":
        d.pop(random.choice(["member_id", "provider_id", "service_type"]), None)
        return d
    if mutation == "wrong_type":
        d["amount"] = "not_a_number"
        return d
    d["payload_version"] = -999
    d["event_ts"] = "not-a-timestamp"
    return d


def json_serializer(value: dict) -> bytes:
    return json.dumps(value, separators=(",", ":"), default=str).encode("utf-8")


@app.command()
def run(
    rate: float = typer.Option(10.0, help="Events per second."),
    dup_rate: float = typer.Option(0.02, help="Probability of emitting a duplicate event_id."),
    bad_rate: float = typer.Option(0.01, help="Probability of emitting a malformed event."),
    bootstrap_servers: str = typer.Option(
        settings.kafka_bootstrap_servers, help="Kafka bootstrap servers."
    ),
    topic: str = typer.Option(settings.kafka_raw_topic, help="Kafka topic to produce to."),
    source: str = typer.Option("synthetic_producer_v1", help="Event source label."),
    seed: Optional[int] = typer.Option(None, help="Random seed for reproducibility."),
):
    setup_logging()
    if seed is not None:
        random.seed(seed)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=json_serializer,
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        linger_ms=25,
    )

    logger.info(
        "producer_start",
        extra={
            "bootstrap_servers": bootstrap_servers,
            "topic": topic,
            "rate": rate,
            "dup_rate": dup_rate,
            "bad_rate": bad_rate,
        },
    )

    last_event_dict: Optional[dict] = None
    sleep_s = 1.0 / rate if rate > 0 else 0.0
    sent_since_flush = 0
    last_flush_at = time.time()

    while True:
        event_dict: dict

        emit_dup = last_event_dict is not None and random.random() < dup_rate
        if emit_dup:
            event_dict = dict(last_event_dict)  # shallow copy
        else:
            event = build_event(source=source)
            event_dict = event.model_dump(mode="json")

        if random.random() < bad_rate:
            event_dict = corrupt_event_dict(dict(event_dict))

        # Validate good events before sending; bad events intentionally skip validation.
        if "amount" in event_dict and isinstance(event_dict.get("event_ts"), str) is False:
            try:
                RawEligibilityEvent.model_validate(event_dict)
            except ValidationError as e:
                logger.warning("local_validation_failed", extra={"error": str(e)})

        key = str(event_dict.get("claim_id", uuid4()))
        producer.send(topic, key=key, value=event_dict)
        sent_since_flush += 1

        now = time.time()
        if sent_since_flush >= 500 or (now - last_flush_at) >= 1.0:
            producer.flush(timeout=5)
            sent_since_flush = 0
            last_flush_at = now

        last_event_dict = event_dict

        if sleep_s > 0:
            time.sleep(sleep_s)


@app.command()
def example():
    print(RawEligibilityEvent.minimal_example().model_dump(mode="json"))


if __name__ == "__main__":
    app()

