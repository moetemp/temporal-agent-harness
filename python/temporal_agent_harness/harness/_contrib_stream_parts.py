"""Bound the size and delay of activity appends to a Stream Store."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from types import TracebackType
from typing import Generic, TypeVar

T = TypeVar("T")

# The Store rejects larger append requests.
MAX_APPEND_RECORDS = 1000


class AppendBuffer(Generic[T]):
    """Batch writes until max_delay or the Store limit, then flush on context exit.

    A failed append stops later writes so readers see a contiguous prefix from this producer.
    """

    def __init__(
        self, append: Callable[..., Awaitable[object]], *, max_delay: timedelta
    ) -> None:
        self._append = append
        self._max_delay = max_delay.total_seconds()
        self._buffer: list[T] = []
        self._first_at = 0.0
        self._timer: asyncio.TimerHandle | None = None
        self._writing: asyncio.Task[None] | None = None
        self._published = 0
        self._settled = 0
        self._error: BaseException | None = None
        self.unwritten = 0

    def publish(self, value: T) -> None:
        if self._error is not None:
            raise self._error
        if not self._buffer:
            self._first_at = asyncio.get_running_loop().time()
        self._buffer.append(value)
        self._published += 1
        self._schedule()

    async def flush(self) -> None:
        """Write every value published before the call."""
        target = self._published
        while self._settled < target:
            if self._writing is None:
                self._start()
            assert self._writing is not None
            # A cancelled flush must leave the in-flight append in order.
            await asyncio.shield(self._writing)
        if self._error is not None:
            raise self._error

    def _schedule(self) -> None:
        if self._writing is not None or not self._buffer:
            return
        if len(self._buffer) >= MAX_APPEND_RECORDS:
            self._start()
        elif self._timer is None:
            self._timer = asyncio.get_running_loop().call_at(
                self._first_at + self._max_delay, self._start
            )

    def _start(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        if self._writing is not None or not self._buffer:
            return
        batch = self._buffer[:MAX_APPEND_RECORDS]
        del self._buffer[:MAX_APPEND_RECORDS]
        self._writing = asyncio.get_running_loop().create_task(self._write(batch))

    async def _write(self, batch: list[T]) -> None:
        try:
            if self._error is None:
                await self._append(*batch)
            else:
                self.unwritten += len(batch)
        except Exception as err:
            self.unwritten += len(batch)
            self._error = err
        finally:
            self._settled += len(batch)
            self._writing = None
            self._schedule()

    async def __aenter__(self) -> AppendBuffer[T]:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        # An error of the append does not hide an error of the block.
        try:
            await self.flush()
        except Exception:
            if exc is None:
                raise
