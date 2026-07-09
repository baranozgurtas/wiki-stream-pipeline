"""Wikipedia EventStreams SSE client.

A hand-rolled SSE reader over a streaming HTTP response. Rolling it by hand (rather
than pulling an SSE library) keeps reconnection, ``Last-Event-ID`` resume, and
read-timeout detection explicit and defensible line by line.

Resume semantics: on reconnect we send the last seen ``id`` back via the
``Last-Event-ID`` header so the server resumes near where we left off. This resume
is *approximate* at the boundary -- a handful of events around the reconnection
point may be re-delivered and re-produced. That is safe by design: the downstream
sink upserts on ``event_id`` (ON CONFLICT DO NOTHING), so duplicates collapse to a
single row. This is the at-least-once part of the pipeline made effectively-once
at rest.

The frame parser (``parse_sse_lines``) is a pure generator so it can be tested
against a synthetic line stream without any network.
"""

from __future__ import annotations

import logging
import time
from typing import Callable, Iterable, Iterator, Optional

import requests

# HTTP timeouts (protocol-level tuning, not deployment config).
# read timeout must exceed the server keep-alive interval so idle-but-healthy
# connections are not torn down; Wikimedia sends periodic ':ok' keep-alives.
_CONNECT_TIMEOUT_SECONDS = 10.0
_READ_TIMEOUT_SECONDS = 45.0
_INITIAL_BACKOFF_SECONDS = 1.0

# Wikimedia asks for a descriptive User-Agent with contact info. Customize the
# contact before running against the public stream in earnest.
USER_AGENT = "wiki-stream-pipeline/1.0 (streaming data pipeline; contact: set-me@example.com)"


def parse_sse_lines(lines: Iterable[Optional[str]]) -> Iterator[tuple[Optional[str], str]]:
    """Parse a stream of SSE text lines into ``(event_id, data)`` tuples.

    Implements the subset of the SSE grammar the stream uses: ``data``, ``id`` and
    ``event`` fields, comment (``:`` prefixed / keep-alive) lines, and blank-line
    dispatch. Multiple ``data`` lines in one event are joined with newlines. The
    ``event_id`` yielded is the last ``id`` seen for that event (or None).
    """
    data_lines: list[str] = []
    event_id: Optional[str] = None
    saw_id = False

    for line in lines:
        if line is None:
            continue
        if line == "":  # blank line => dispatch the buffered event
            if data_lines:
                yield (event_id if saw_id else None), "\n".join(data_lines)
            data_lines = []
            event_id = None
            saw_id = False
            continue
        if line.startswith(":"):  # comment / keep-alive
            continue

        field, _, value = line.partition(":")
        if value.startswith(" "):  # SSE strips a single leading space
            value = value[1:]

        if field == "data":
            data_lines.append(value)
        elif field == "id":
            saw_id = True
            event_id = value
        # 'event', 'retry', and unknown fields are ignored (we manage backoff).


class WikiSSEClient:
    """Iterate events from the EventStreams endpoint, reconnecting on failure."""

    def __init__(
        self,
        url: str,
        *,
        should_stop: Callable[[], bool],
        logger: logging.Logger,
        max_backoff_seconds: float,
        session: Optional[requests.Session] = None,
    ) -> None:
        self._url = url
        self._should_stop = should_stop
        self._log = logger
        self._max_backoff = max_backoff_seconds
        self._session = session or requests.Session()
        self.last_event_id: Optional[str] = None

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "text/event-stream", "User-Agent": USER_AGENT}
        if self.last_event_id:
            headers["Last-Event-ID"] = self.last_event_id
        return headers

    def events(self) -> Iterator[str]:
        """Yield event ``data`` strings, reconnecting with exponential backoff.

        Stops cleanly when ``should_stop()`` becomes true.
        """
        backoff = _INITIAL_BACKOFF_SECONDS
        while not self._should_stop():
            try:
                with self._session.get(
                    self._url,
                    stream=True,
                    headers=self._headers(),
                    timeout=(_CONNECT_TIMEOUT_SECONDS, _READ_TIMEOUT_SECONDS),
                ) as resp:
                    resp.raise_for_status()
                    self._log.info(
                        "sse connected",
                        extra={"fields": {"resuming": self.last_event_id is not None}},
                    )
                    lines = resp.iter_lines(decode_unicode=True)
                    for event_id, data in parse_sse_lines(lines):
                        if event_id is not None:
                            self.last_event_id = event_id
                        yield data
                        backoff = _INITIAL_BACKOFF_SECONDS  # healthy read: reset backoff
                        if self._should_stop():
                            return
            except requests.RequestException as exc:
                if self._should_stop():
                    return
                self._log.warning(
                    "sse disconnected; reconnecting",
                    extra={"fields": {"error": str(exc), "backoff_seconds": backoff}},
                )
                # Interruptible sleep so shutdown is not blocked by a long backoff.
                slept = 0.0
                while slept < backoff and not self._should_stop():
                    time.sleep(min(0.5, backoff - slept))
                    slept += 0.5
                backoff = min(backoff * 2, self._max_backoff)
