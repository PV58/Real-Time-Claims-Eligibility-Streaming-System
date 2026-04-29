## Real-Time Claims Eligibility Streaming System

Kafka-based ingestion and stream processing for synthetic claims eligibility events.

### What’s in this repo

- `services/producer`: emits synthetic eligibility check events to Kafka
- `services/processor`: validates, enriches, and deduplicates events (next)
- `services/loader`: loads curated events into a warehouse sink (mock → Snowflake later)
- `shared`: event models, config, logging
- `infra/docker-compose`: local Kafka stack (Redpanda + Console)

### Quickstart (local)

Bring up Kafka:

```bash
docker compose -f infra/docker-compose/docker-compose.yml up -d
```

Run the producer (after we install deps):

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m services.producer.main --help
python -m services.producer.main run --rate 10 --dup-rate 0.02 --bad-rate 0.01
```

### Topics

- `claims_eligibility_raw`
- `claims_eligibility_curated` (created later)
- `claims_eligibility_dlq` (created later)

