from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path

import typer
from kafka import KafkaConsumer

from shared.config import settings
from shared.logging import setup_logging

from .sinks.jsonl import JsonlSink
from .sinks.snowflake_sink import SnowflakeConfig, SnowflakeSink


app = typer.Typer(no_args_is_help=True)
logger = logging.getLogger("loader")


@app.command()
def run(
    bootstrap_servers: str = typer.Option(
        settings.kafka_bootstrap_servers, help="Kafka bootstrap servers."
    ),
    curated_topic: str = typer.Option(
        "claims_eligibility_curated", help="Curated topic to consume."
    ),
    consumer_group: str = typer.Option("claims_loader_v1", help="Consumer group id."),
    out_path: Path = typer.Option(
        Path("out/curated_events.jsonl"), help="Output JSONL file path."
    ),
    sink: str = typer.Option(
        "jsonl",
        help="Sink type: jsonl (default) or snowflake (requires env creds).",
    ),
):
    setup_logging()
    sink_obj: object
    if sink.lower() == "snowflake":
        if not os.environ.get("SNOWFLAKE_PASSWORD"):
            raise RuntimeError(
                "SNOWFLAKE_PASSWORD is empty. Set it in the repo root `.env` file and restart the loader."
            )
        cfg = SnowflakeConfig(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
            database=os.environ["SNOWFLAKE_DATABASE"],
            schema=os.environ["SNOWFLAKE_SCHEMA"],
            role=os.environ.get("SNOWFLAKE_ROLE"),
        )
        sink_obj = SnowflakeSink(cfg)
    else:
        sink_obj = JsonlSink(out_path)

    consumer = KafkaConsumer(
        curated_topic,
        bootstrap_servers=bootstrap_servers,
        group_id=consumer_group,
        enable_auto_commit=True,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        consumer_timeout_ms=1000,
    )

    logger.info(
        "loader_start",
        extra={
            "bootstrap_servers": bootstrap_servers,
            "curated_topic": curated_topic,
            "consumer_group": consumer_group,
            "sink": sink,
            "out_path": str(out_path),
        },
    )

    buffer: list[dict] = []
    while True:
        wrote_any = False
        for msg in consumer:
            buffer.append(msg.value)
            if len(buffer) >= 200:
                try:
                    if isinstance(sink_obj, SnowflakeSink):
                        n = sink_obj.write_many_events(buffer)
                    else:
                        n = sink_obj.write_many(buffer)  # type: ignore[attr-defined]
                    logger.info("batch_written", extra={"sink": sink, "rows": n})
                except Exception as e:
                    logger.exception("batch_write_failed", extra={"sink": sink, "error": str(e)})
                buffer.clear()
                wrote_any = True

        if buffer:
            try:
                if isinstance(sink_obj, SnowflakeSink):
                    n = sink_obj.write_many_events(buffer)
                else:
                    n = sink_obj.write_many(buffer)  # type: ignore[attr-defined]
                logger.info("batch_written", extra={"sink": sink, "rows": n})
            except Exception as e:
                logger.exception("batch_write_failed", extra={"sink": sink, "error": str(e)})
            buffer.clear()
            wrote_any = True

        if not wrote_any:
            time.sleep(0.25)


if __name__ == "__main__":
    app()

