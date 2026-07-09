"""Shared dead-letter envelope construction.

The DLQ envelope is emitted by both the producer (producer-stage failures:
malformed JSON or schema-invalid events) and, later, the consumer (consumer-stage
failures: valid events that fail processing). Keeping the envelope here means both
sides serialize the exact same self-describing shape onto the ``recent-changes.dlq``
topic, which is the memo's canonical dead-letter store.

Envelope shape (matches the design memo, section 4)::

    {
      "raw": "<original payload, unmodified, as text>",
      "error":   {"stage": "producer|consumer", "reason": "...", "detail": "..."},
      "context": {"source_topic": <str|null>, "partition": <int|null>,
                  "offset": <int|null>, "failed_at": "<iso8601>",
                  "retry_count": <int>, "schema_version": "<str>"}
    }

``raw`` is stored as text (not a parsed object) so malformed JSON survives
losslessly; the downstream DLQ-to-table loader is responsible for projecting it
into ``payload_json`` when it happens to be valid JSON.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Optional

# Stages.
STAGE_PRODUCER = "producer"
STAGE_CONSUMER = "consumer"

# Reasons.
REASON_JSON_DECODE_ERROR = "json_decode_error"
REASON_SCHEMA_VALIDATION_FAILED = "schema_validation_failed"
REASON_PROCESSING_FAILED = "processing_failed"

_DETAIL_MAX_CHARS = 1000


def build_dlq_envelope(
    *,
    raw: str,
    stage: str,
    reason: str,
    schema_version: str,
    detail: Optional[str] = None,
    source_topic: Optional[str] = None,
    partition: Optional[int] = None,
    offset: Optional[int] = None,
    retry_count: int = 0,
) -> dict[str, Any]:
    """Build the self-describing dead-letter envelope."""
    return {
        "raw": raw,
        "error": {
            "stage": stage,
            "reason": reason,
            "detail": (detail or "")[:_DETAIL_MAX_CHARS] or None,
        },
        "context": {
            "source_topic": source_topic,
            "partition": partition,
            "offset": offset,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "retry_count": retry_count,
            "schema_version": schema_version,
        },
    }


def envelope_to_bytes(envelope: dict[str, Any]) -> bytes:
    """Serialize an envelope to compact UTF-8 JSON bytes for producing to Kafka."""
    return json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def summarize_validation_error(exc: Exception, limit: int = _DETAIL_MAX_CHARS) -> str:
    """Produce a compact, single-line summary of a pydantic ValidationError.

    Falls back to ``str(exc)`` for non-pydantic exceptions.
    """
    errors = getattr(exc, "errors", None)
    if callable(errors):
        try:
            parts = []
            for err in errors():
                loc = ".".join(str(x) for x in err.get("loc", ()))
                msg = err.get("msg", "")
                parts.append(f"{loc}: {msg}" if loc else msg)
            summary = "; ".join(parts)
            return summary[:limit] if summary else str(exc)[:limit]
        except Exception:
            pass
    return str(exc)[:limit]
