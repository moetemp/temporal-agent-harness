"""Contracts for agent stream producers and readers."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator
from typing import Protocol

from temporal_agent_kit.agent_protocol import AgentEvent
from temporal_agent_kit.stream_context import BrookLocation

BROOK_STREAM_MEMO = "agent_kit_brook_stream"


class EventPublisher(Protocol):
    def publish(self, value: AgentEvent, /) -> None: ...


class StreamBackend(ABC):
    location: BrookLocation | None = None

    @property
    @abstractmethod
    def publisher(self) -> EventPublisher: ...

    @abstractmethod
    def accepted_offset(self) -> int | str: ...

    @property
    def failed(self) -> bool:
        return False

    async def flush(self) -> None:
        """Wait for events already published by this workflow."""


class StreamItem(Protocol):
    @property
    def offset(self) -> int | str: ...

    @property
    def data(self) -> AgentEvent: ...


class StreamReadError(RuntimeError):
    """The requested backend or resume position could not be read."""


class StreamReader(Protocol):
    def validate_cursor(self, cursor: int | str) -> None: ...

    async def get_offset(self) -> int | str: ...

    async def is_caught_up(self, cursor: int | str, head: int | str) -> bool: ...

    def subscribe(
        self, *, from_offset: int | str = 0
    ) -> AsyncGenerator[StreamItem, None]: ...
