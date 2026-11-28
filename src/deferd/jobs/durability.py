"""How many copies of a job must exist before schedule() returns.

MEMORY      only this pod                    replicas=0
REPLICATED  this pod + a backup pod          replicas=1   (the default)
PERSISTED   this pod + a database            needs a store
DURABLE     this pod + a backup + a database needs a store

min_replicas is how many backups schedule() waits for; the rest are
placed in the background. Defaults to replicas.
"""

from dataclasses import dataclass
from typing import ClassVar

from deferd.errors import ConfigurationError


class Persist:
    """Values for Durability.persist."""

    NONE = "none"
    SYNC = "sync"  # the store write must succeed before schedule() returns
    ASYNC = "async"  # the store is written later (not planned)


@dataclass(frozen=True, slots=True)
class Durability:
    replicas: int = 1
    persist: str = Persist.NONE
    min_replicas: int | None = None  # None means the same as replicas

    # The presets, so users can write Durability.REPLICATED. Set below the class.
    MEMORY: ClassVar["Durability"]
    REPLICATED: ClassVar["Durability"]
    PERSISTED: ClassVar["Durability"]
    DURABLE: ClassVar["Durability"]

    def __post_init__(self) -> None:
        # A min equal to replicas is the same policy, so store it as None.
        if self.min_replicas == self.replicas:
            object.__setattr__(self, "min_replicas", None)

    @property
    def needs_store(self) -> bool:
        return self.persist != Persist.NONE

    @property
    def required(self) -> int:
        """How many backups must acknowledge before schedule() returns."""
        return self.replicas if self.min_replicas is None else self.min_replicas

    @classmethod
    def parse(cls, value: "str | Durability") -> "Durability":
        """Accept a Durability, or a preset name like "memory" or "replicated"."""
        if isinstance(value, Durability):
            return value
        preset = PRESETS.get(str(value).strip().lower())
        if preset is None:
            raise ConfigurationError(
                f"unknown durability {value!r}; use one of {', '.join(PRESETS)}"
            )
        return preset

    def encode(self) -> str:
        """Short text form, for messages and stores: "replicas=1;persist=none"."""
        text = f"replicas={self.replicas};persist={self.persist}"
        if self.min_replicas is None:
            return text
        return f"{text};min={self.min_replicas}"

    @classmethod
    def decode(cls, text: str) -> "Durability":
        try:
            fields = dict(part.split("=", 1) for part in text.split(";"))
            if not {"replicas", "persist"} <= set(fields) <= {"replicas", "persist", "min"}:
                raise ValueError("expected replicas and persist, and optionally min")
            replicas = int(fields["replicas"])
            persist = fields["persist"]
            min_replicas = int(fields["min"]) if "min" in fields else None
        except (ValueError, KeyError) as e:
            raise ConfigurationError(f"invalid durability {text!r}") from e
        if replicas < 0 or persist not in (Persist.NONE, Persist.SYNC, Persist.ASYNC):
            raise ConfigurationError(f"invalid durability {text!r}")
        if min_replicas is not None and not 0 <= min_replicas <= replicas:
            raise ConfigurationError(f"invalid durability {text!r}")
        return cls(replicas=replicas, persist=persist, min_replicas=min_replicas)


MEMORY = Durability(replicas=0)
REPLICATED = Durability(replicas=1)
PERSISTED = Durability(replicas=0, persist=Persist.SYNC)
DURABLE = Durability(replicas=1, persist=Persist.SYNC)

PRESETS = {"memory": MEMORY, "replicated": REPLICATED, "persisted": PERSISTED, "durable": DURABLE}

Durability.MEMORY = MEMORY
Durability.REPLICATED = REPLICATED
Durability.PERSISTED = PERSISTED
Durability.DURABLE = DURABLE


def check_supported(policy: Durability, has_store: bool) -> None:
    """Refuse a policy this deployment can't keep (a store policy without a store)."""
    if policy.replicas < 0 or policy.replicas > 3:
        raise ConfigurationError(f"replicas must be 0 to 3, got {policy.replicas}")
    if policy.min_replicas is not None and not 0 <= policy.min_replicas <= policy.replicas:
        raise ConfigurationError(
            f"min_replicas must be 0 to replicas ({policy.replicas}), got {policy.min_replicas}"
        )
    if policy.persist == Persist.ASYNC:
        raise ConfigurationError("write-behind persistence isn't supported")
    if policy.needs_store and not has_store:
        raise ConfigurationError(
            "PERSISTED and DURABLE need a store: set store=... (DEFERD_STORE). "
            'Without one, use durability "memory" or "replicated".'
        )
