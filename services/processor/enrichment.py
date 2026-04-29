from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class MemberInfo:
    state: str
    plan_tier: str


@dataclass(frozen=True)
class ProviderInfo:
    specialty: str
    in_network: bool


class ReferenceData:
    def __init__(self, *, members_csv: Path, providers_csv: Path):
        self.members = self._load_members(members_csv)
        self.providers = self._load_providers(providers_csv)

    @staticmethod
    def _load_members(path: Path) -> dict[str, MemberInfo]:
        out: dict[str, MemberInfo] = {}
        with path.open("r", newline="") as f:
            for row in csv.DictReader(f):
                out[row["member_id"]] = MemberInfo(
                    state=row["state"],
                    plan_tier=row["plan_tier"],
                )
        return out

    @staticmethod
    def _load_providers(path: Path) -> dict[str, ProviderInfo]:
        out: dict[str, ProviderInfo] = {}
        with path.open("r", newline="") as f:
            for row in csv.DictReader(f):
                out[row["provider_id"]] = ProviderInfo(
                    specialty=row["specialty"],
                    in_network=row["in_network"].lower() == "true",
                )
        return out

    def enrich(self, event: dict[str, Any]) -> dict[str, Any]:
        enriched = dict(event)

        member_id = str(event.get("member_id", ""))
        provider_id = str(event.get("provider_id", ""))

        mi = self.members.get(member_id)
        pi = self.providers.get(provider_id)

        enriched["member_state"] = mi.state if mi else None
        enriched["plan_tier"] = mi.plan_tier if mi else None
        enriched["provider_specialty"] = pi.specialty if pi else None
        enriched["in_network"] = pi.in_network if pi else None

        return enriched

