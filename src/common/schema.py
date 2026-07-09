"""Shared event schema: the contract for Wikipedia recent-changes events.

This module is the single source of truth for what a valid event looks like.
Both the producer (validation gate on ingest) and the consumer (defensive parse
plus normalization into the database shape) depend on it.

Two shapes are defined:

* ``WikiEvent`` mirrors the incoming EventStreams JSON (nested ``meta`` /
  ``length`` / ``revision``) and enforces the validation rules. Unknown fields
  are ignored, because the raw stream carries many fields this pipeline does not
  use. This is the source-faithful shape that travels on the ``recent-changes``
  topic, which keeps the topic replayable.
* ``WikiChangeRecord`` is the normalized, flattened shape that maps 1:1 to the
  ``recent_changes`` Postgres table. ``WikiEvent.to_record`` produces it.

``event_id`` (from ``meta.id``) is the idempotency key used end to end.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# Bumped when the on-the-wire event contract changes. Recorded in the DLQ
# envelope so a dead letter can be interpreted against the schema that rejected it.
SCHEMA_VERSION = "1.0.0"

# Change types that describe an actual page revision and therefore must carry a
# title. Other types (log, categorize, ...) legitimately have no title.
_TITLE_REQUIRED_TYPES = {"edit", "new"}

# Sane timestamp bounds (unix seconds). Lower bound: 2001-01-01 UTC, well before
# the stream existed. The upper bound is computed at validation time as
# now + 1 day, tolerating minor clock skew while rejecting corrupt values such as
# millisecond timestamps (which land tens of thousands of years in the future).
_MIN_EVENT_EPOCH = 978_307_200  # 2001-01-01T00:00:00Z
_FUTURE_SKEW_TOLERANCE = timedelta(days=1)


class EventMeta(BaseModel):
    """The ``meta`` envelope of an EventStreams message."""

    model_config = ConfigDict(extra="ignore")

    id: str = Field(..., min_length=1)      # idempotency key (UUID minted by EventStreams)
    domain: str = Field(..., min_length=1)  # partition key, e.g. "en.wikipedia.org"
    dt: Optional[str] = None                # ISO-8601 event time (informational)
    stream: Optional[str] = None


class LengthInfo(BaseModel):
    """Old/new page length in bytes."""

    model_config = ConfigDict(extra="ignore")

    old: Optional[int] = None
    new: Optional[int] = None


class RevisionInfo(BaseModel):
    """Old/new revision identifiers."""

    model_config = ConfigDict(extra="ignore")

    old: Optional[int] = None
    new: Optional[int] = None


class WikiEvent(BaseModel):
    """A validated Wikipedia recent-changes event (raw, source-faithful shape)."""

    model_config = ConfigDict(extra="ignore")

    meta: EventMeta
    type: str = Field(..., min_length=1)
    timestamp: int
    title: Optional[str] = None
    id: Optional[int] = None            # wiki-local rc id (nullable in the source)
    namespace: Optional[int] = None
    comment: Optional[str] = None
    user: Optional[str] = None          # may be an IP address for anonymous edits
    bot: bool = False
    minor: bool = False
    length: Optional[LengthInfo] = None
    revision: Optional[RevisionInfo] = None
    wiki: Optional[str] = None          # db name, e.g. "enwiki"

    @field_validator("bot", "minor", mode="before")
    @classmethod
    def _null_flag_is_false(cls, v: object) -> object:
        # Some events omit or null these flags; treat absence/null as False rather
        # than rejecting the event.
        return False if v is None else v

    @field_validator("timestamp")
    @classmethod
    def _timestamp_in_bounds(cls, v: int) -> int:
        upper = int((datetime.now(timezone.utc) + _FUTURE_SKEW_TOLERANCE).timestamp())
        if v < _MIN_EVENT_EPOCH or v > upper:
            raise ValueError(f"timestamp {v} out of bounds [{_MIN_EVENT_EPOCH}, {upper}]")
        return v

    @model_validator(mode="after")
    def _title_required_for_revisions(self) -> "WikiEvent":
        if self.type in _TITLE_REQUIRED_TYPES and not (self.title and self.title.strip()):
            raise ValueError(f"title is required for change type '{self.type}'")
        return self

    @property
    def event_id(self) -> str:
        """The idempotency key for this event."""
        return self.meta.id

    def to_record(self) -> "WikiChangeRecord":
        """Flatten into the normalized, DB-ready record."""
        old_len = self.length.old if self.length else None
        new_len = self.length.new if self.length else None
        byte_delta = (
            new_len - old_len if old_len is not None and new_len is not None else None
        )
        return WikiChangeRecord(
            event_id=self.meta.id,
            domain=self.meta.domain,
            wiki=self.wiki,
            change_type=self.type,
            namespace=self.namespace,
            title=self.title,
            comment=self.comment,
            username=self.user,
            is_bot=self.bot,
            is_minor=self.minor,
            rc_id=self.id,
            old_length=old_len,
            new_length=new_len,
            byte_delta=byte_delta,
            old_revision=self.revision.old if self.revision else None,
            new_revision=self.revision.new if self.revision else None,
            event_time=datetime.fromtimestamp(self.timestamp, tz=timezone.utc),
        )


class WikiChangeRecord(BaseModel):
    """Normalized, DB-ready shape. Maps 1:1 to the ``recent_changes`` table."""

    model_config = ConfigDict(extra="forbid")

    event_id: str
    domain: str
    wiki: Optional[str] = None
    change_type: str
    namespace: Optional[int] = None
    title: Optional[str] = None
    comment: Optional[str] = None
    username: Optional[str] = None
    is_bot: bool = False
    is_minor: bool = False
    rc_id: Optional[int] = None
    old_length: Optional[int] = None
    new_length: Optional[int] = None
    byte_delta: Optional[int] = None
    old_revision: Optional[int] = None
    new_revision: Optional[int] = None
    event_time: datetime


def parse_event(raw: Union[str, bytes, dict]) -> WikiEvent:
    """Parse and validate a raw event payload into a ``WikiEvent``.

    Accepts a JSON string / bytes or an already-decoded dict. Raises
    ``pydantic.ValidationError`` on schema violations (and JSON decode errors on
    malformed input); callers are responsible for routing failures to the DLQ.
    """
    if isinstance(raw, (str, bytes)):
        return WikiEvent.model_validate_json(raw)
    return WikiEvent.model_validate(raw)
