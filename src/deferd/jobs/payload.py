"""Payload rules: plain JSON only, so a payload means the same thing on every pod.

Allowed: dict with str keys, list, str, int, float (finite), bool, None. Everything else
(datetimes, tuples, sets, bytes, NaN) would come back different after a round trip, so it is
refused when the job is scheduled, not when it runs.
"""

import json
import math
from typing import Any

from deferd.errors import PayloadNotSerializable


def _check(value: Any, path: str) -> None:
    if value is None or isinstance(value, (bool, int, str)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise PayloadNotSerializable(f"{path}: {value!r} isn't allowed in JSON")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise PayloadNotSerializable(f"{path}: key {key!r} isn't a string")
            _check(item, f"{path}.{key}")
        return
    if isinstance(value, list):
        for i, item in enumerate(value):
            _check(item, f"{path}[{i}]")
        return
    raise PayloadNotSerializable(f"{path}: {type(value).__name__} isn't plain JSON")


def validate_payload(payload: Any) -> dict[str, Any]:
    """Return the payload, or raise PayloadNotSerializable naming the bad part."""
    if not isinstance(payload, dict):
        raise PayloadNotSerializable(f"payload must be a dict, got {type(payload).__name__}")
    _check(payload, "payload")
    return payload


def encode_payload(payload: dict[str, Any]) -> bytes:
    validate_payload(payload)
    return json.dumps(payload, separators=(",", ":"), allow_nan=False).encode()


def decode_payload(data: bytes) -> dict[str, Any]:
    try:
        value = json.loads(data.decode())
    except ValueError as e:
        raise PayloadNotSerializable(f"payload isn't valid JSON: {e}") from e
    return validate_payload(value)
