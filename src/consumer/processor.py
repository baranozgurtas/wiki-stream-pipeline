"""Pure message-processing helpers for the consumer.

Kept free of Kafka and Postgres so parsing and DLQ-envelope construction are
unit-testable in isolation.

The topic carries validated raw events (the producer already gated them), so a
parse failure here is unexpected but still handled defensively: it is dead-lettered
at the consumer stage. Parse failures are deterministic, so they are dead-lettered
immediately (no retries); only processing failures against the database go through
the retry path.
"""

from __future__ import annotations

import json
from typing import Optional, Union

from pydantic import ValidationError

from common.dlq import (
    REASON_JSON_DECODE_ERROR,
    REASON_SCHEMA_VALIDATION_FAILED,
    STAGE_CONSUMER,
    build_dlq_envelope,
    summarize_validation_error,
)
from common.schema import WikiChangeRecord, parse_event


class ParseFailure:
    """A message that could not be parsed into a valid event."""

    __slots__ = ("reason", "detail")

    def __init__(self, reason: str, detail: str) -> None:
        self.reason = reason
        self.detail = detail


def parse_message(value: bytes) -> Union[WikiChangeRecord, ParseFailure]:
    """Parse a message payload into a normalized record, or a ParseFailure.

    Decodes JSON first so a decode failure is distinguished from a schema failure.
    """
    text = value.decode("utf-8", errors="replace")
    try:
        json.loads(text)
    except (json.JSONDecodeError, ValueError) as exc:
        return ParseFailure(REASON_JSON_DECODE_ERROR, str(exc))
    try:
        return parse_event(text).to_record()
    except ValidationError as exc:
        return ParseFailure(REASON_SCHEMA_VALIDATION_FAILED, summarize_validation_error(exc))


def build_consumer_dlq_envelope(
    *,
    raw: str,
    reason: str,
    detail: Optional[str],
    source_topic: str,
    partition: int,
    offset: int,
    schema_version: str,
    retry_count: int = 0,
) -> dict:
    """Build a consumer-stage dead-letter envelope carrying source coordinates.

    The source topic/partition/offset let the DLQ-to-table loader derive a
    deterministic dedup_key, so replays of the same dead letter collapse to one row.
    """
    return build_dlq_envelope(
        raw=raw,
        stage=STAGE_CONSUMER,
        reason=reason,
        detail=detail,
        source_topic=source_topic,
        partition=partition,
        offset=offset,
        retry_count=retry_count,
        schema_version=schema_version,
    )
