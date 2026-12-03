"""One pod in the cluster, as the other pods see it."""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

# For a peer discovery found but we never heard from.
UNKNOWN_INCARNATION = UUID(int=0)
UNKNOWN_STARTED_AT = datetime.min.replace(tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class Member:
    member_id: str  # the pod name in Kubernetes, the configured id in static mode
    incarnation: UUID  # new every time the process starts
    address: str  # host:port for cluster traffic
    node: str | None  # the machine it runs on
    zone: str | None
    started_at: datetime
    protocol_version: int
    labels: dict[str, str] = field(default_factory=dict)
    revision: str | None = None  # the pod template revision, from discovery

    def to_dict(self) -> dict[str, Any]:
        return {
            "member_id": self.member_id,
            "incarnation": self.incarnation,
            "address": self.address,
            "node": self.node,
            "zone": self.zone,
            "started_at": self.started_at,
            "protocol_version": self.protocol_version,
            "labels": dict(self.labels),
            "revision": self.revision,
        }

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "Member":
        return Member(
            member_id=d["member_id"],
            incarnation=d["incarnation"],
            address=d["address"],
            node=d.get("node"),
            zone=d.get("zone"),
            started_at=d["started_at"],
            protocol_version=d["protocol_version"],
            labels=dict(d.get("labels") or {}),
            revision=d.get("revision"),
        )
