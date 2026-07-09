"""The producer validation gate: decide, for one raw SSE payload, whether it is
published to ``recent-changes`` or dead-lettered.

This module is deliberately pure -- no Kafka, no SSE, no I/O -- so the parsing and
DLQ-routing logic is unit-testable in isolation. ``main`` wires the returned
decisions to the Kafka producer.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Union

from pydantic import ValidationError

from common.dlq import (
    REASON_JSON_DECODE_ERROR,
    REASON_SCHEMA_VALIDATION_FAILED,
    STAGE_PRODUCER,
    build_dlq_envelope,
    summarize_validation_error,
)
from common.schema import parse_event


@dataclass(frozen=True)
class Publish:
    """Publish the source-faithful raw payload to recent-changes, keyed by domain."""

    key: str          # meta.domain (partition key; enwiki runs hot -- accepted skew)
    value: str        # the ORIGINAL raw payload, unmodified


@dataclass(frozen=True)
class DeadLetter:
    """Route to recent-changes.dlq with a self-describing envelope."""

    envelope: dict


Decision = Union[Publish, DeadLetter]


def classify_and_route(raw: str, *, schema_version: str) -> Decision:
    """Classify one raw payload into a publish-or-dead-letter decision.

    Two producer-stage failure reasons are distinguished by decoding JSON first:
    ``json_decode_error`` (not JSON at all) vs ``schema_validation_failed``
    (valid JSON, but violates the event schema).
    """
    # 1) Structural JSON decode.
    try:
        json.loads(raw)
    except (json.JSONDecodeError, ValueError) as exc:
        return DeadLetter(
            build_dlq_envelope(
                raw=raw,
                stage=STAGE_PRODUCER,
                reason=REASON_JSON_DECODE_ERROR,
                detail=str(exc),
                schema_version=schema_version,
            )
        )

    # 2) Schema validation via the shared contract.
    try:
        event = parse_event(raw)
    except ValidationError as exc:
        return DeadLetter(
            build_dlq_envelope(
                raw=raw,
                stage=STAGE_PRODUCER,
                reason=REASON_SCHEMA_VALIDATION_FAILED,
                detail=summarize_validation_error(exc),
                schema_version=schema_version,
            )
        )

    # 3) Valid: publish the unmodified raw payload, keyed by domain.
    return Publish(key=event.meta.domain, value=raw)
