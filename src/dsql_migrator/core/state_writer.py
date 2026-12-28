# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The background writer of the S3 state stores (session state and job state).

A save must not wait for S3: the session is saved on the UI's event loop, and a job under
the lock that every status read takes. Both stores hand the snapshot to a
:class:`StateWriter`, whose one thread writes them in turn.
"""

from __future__ import annotations

import threading
import time
from typing import Callable, Generic, Optional, TypeVar

Value = TypeVar("Value")

# The pause before a failed write is tried again: doubled each time, up to the second value.
_FIRST_RETRY_SECONDS = 5.0
_MAX_RETRY_SECONDS = 60.0


class StateWriter(Generic[Value]):
    """Writes each key's newest value on one daemon thread, in the order the keys came.

    :meth:`put` returns at once. A value that waits is replaced by the key's next one, so a
    slow S3 costs one waiting value per key, never a queue. ``write(key, value)`` runs on the
    thread and must not raise. When it returns ``False``, the value is not written: it is
    kept, unless a newer one came, and tried again after a pause.
    """

    def __init__(self, write: Callable[[str, Value], Optional[bool]], *, name: str) -> None:
        self._write = write
        self._name = name
        self._cv = threading.Condition()
        self._thread: Optional[threading.Thread] = None
        self._puts = 0
        # key -> (the number of its first put not written yet, its newest value), and the one
        # being written. A wait covers what was put before it, not what comes meanwhile.
        self._pending: dict[str, tuple[int, Value]] = {}
        self._inflight: Optional[tuple[str, int, Value]] = None
        self._dropped = False  # discard() was called for the one being written
        self._pause = 0.0
        self._retry_at = 0.0

    def put(self, key: str, value: Value) -> None:
        """Hand over ``value`` as the newest one of ``key``."""
        with self._cv:
            self._puts += 1
            first = self._pending[key][0] if key in self._pending else self._puts
            self._pending[key] = (first, value)
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(target=self._run, name=self._name, daemon=True)
                self._thread.start()
            self._cv.notify_all()

    def unwritten(self, key: str) -> Optional[Value]:
        """The newest value of ``key`` that is not written yet."""
        with self._cv:
            if key in self._pending:
                return self._pending[key][1]
            if self._inflight is not None and self._inflight[0] == key and not self._dropped:
                return self._inflight[2]
            return None

    def wait(self, timeout: Optional[float], key: Optional[str] = None) -> list[str]:
        """Wait until every value put before this call (only ``key``'s, when given) is
        written, and return the keys that are not after ``timeout`` seconds. A write that
        waits for its next try is tried now."""
        with self._cv:
            last = self._puts

            def left() -> list[str]:
                entries = [(name, first) for name, (first, _) in self._pending.items()]
                if self._inflight is not None:
                    entries.append(self._inflight[:2])
                return sorted({n for n, first in entries if first <= last and key in (None, n)})

            if left():
                self._pause = self._retry_at = 0.0
                self._cv.notify_all()
            self._cv.wait_for(lambda: not left(), timeout=timeout)
            return left()

    def discard(self, key: str, timeout: Optional[float]) -> None:
        """Drop what was put for ``key``, and wait for a write of it already under way (which
        would land after the caller's delete). That write is not tried again when it fails,
        after ``timeout`` too."""
        with self._cv:
            self._pending.pop(key, None)
            writing = self._inflight
            if writing is not None and writing[0] == key:
                self._dropped = True
                self._cv.wait_for(lambda: self._inflight is not writing, timeout=timeout)

    def _run(self) -> None:
        while True:
            with self._cv:
                while not self._pending or self._retry_at > time.monotonic():
                    self._cv.wait(
                        max(0.0, self._retry_at - time.monotonic()) if self._pending else None
                    )
                key = next(iter(self._pending))
                first, value = self._pending.pop(key)
                self._inflight = (key, first, value)
            written: Optional[bool] = None
            try:
                written = self._write(key, value)
            finally:
                with self._cv:
                    dropped, self._dropped = self._dropped, False
                    self._inflight = None
                    if written is False:
                        if not dropped:
                            newer = self._pending.pop(key, None)
                            self._pending[key] = (first, value if newer is None else newer[1])
                        self._pause = min(
                            max(self._pause * 2, _FIRST_RETRY_SECONDS), _MAX_RETRY_SECONDS
                        )
                        self._retry_at = time.monotonic() + self._pause
                    else:
                        self._pause = self._retry_at = 0.0
                    self._cv.notify_all()


__all__ = ["StateWriter"]
