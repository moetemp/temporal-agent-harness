"""Contracts for agent stream producers and readers."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Protocol

from temporal_agent_kit.agent_protocol import AgentEvent
from temporal_agent_kit.stream_context import StreamCursor, StreamLocation

STREAM_MEMO = "agent_kit_stream"


class EventPublisher(Protocol):
    def publish(self, value: AgentEvent, /) -> None: ...


class StreamBackend(ABC):
    @property
    @abstractmethod
    def location(self) -> StreamLocation: ...

    @property
    @abstractmethod
    def publisher(self) -> EventPublisher: ...

    @abstractmethod
    def accepted_offset(self) -> StreamCursor | None: ...

    @property
    def failed(self) -> bool:
        return False

    async def flush(self) -> None:
        """Wait for events already published by this workflow."""


@dataclass(frozen=True)
class StreamItem:
    data: AgentEvent
    offset: int | str
    resume_cursor: StreamCursor


class StreamReadError(RuntimeError):
    """The requested backend or resume position could not be read."""


class StreamReader(Protocol):
    @property
    def location(self) -> StreamLocation: ...

    def validate_cursor(self, cursor: StreamCursor | None) -> None: ...

    async def get_offset(self) -> StreamCursor | None: ...

    async def is_caught_up(
        self, cursor: StreamCursor | None, head: StreamCursor | None
    ) -> bool: ...

    def subscribe(
        self, *, from_offset: StreamCursor | None = None
    ) -> AsyncGenerator[StreamItem, None]: ...
