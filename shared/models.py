from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Literal, Optional
from uuid import uuid4

from pydantic import BaseModel, Field


EventType = Literal["eligibility_check_requested"]
ServiceType = Literal["office_visit", "lab", "imaging", "er", "inpatient"]


def utc_now() -> datetime:
    return datetime.now(tz=timezone.utc)


class RawEligibilityEvent(BaseModel):
    event_id: str = Field(..., description="Idempotency key; unique per logical event")
    event_type: EventType
    event_ts: datetime
    source: str

    claim_id: str
    member_id: str
    provider_id: str
    payer_id: str

    service_date: date
    service_type: ServiceType
    amount: float
    diagnosis_code: str
    procedure_code: str

    ingest_id: str = Field(default_factory=lambda: str(uuid4()))
    trace_id: str = Field(default_factory=lambda: str(uuid4()))
    payload_version: int = 1

    @staticmethod
    def minimal_example() -> "RawEligibilityEvent":
        return RawEligibilityEvent(
            event_id="evt_example_1",
            event_type="eligibility_check_requested",
            event_ts=utc_now(),
            source="synthetic_producer_v1",
            claim_id="CLM-0000000001",
            member_id="MBR-0000000001",
            provider_id="PRV-0000000001",
            payer_id="PAY-001",
            service_date=date.today(),
            service_type="office_visit",
            amount=125.75,
            diagnosis_code="E11.9",
            procedure_code="99213",
        )

