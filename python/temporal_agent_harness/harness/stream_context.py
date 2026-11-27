from __future__ import annotations

from typing import Protocol

from pydantic import BaseModel

from temporal_agent_harness.harness.agent_protocol import AgentEvent, AgentStream


class EventPublisher(Protocol):
    def publish(self, event: AgentEvent, /) -> None: ...


class EventSink(EventPublisher, Protocol):
    @property
    def place(self) -> AgentStream | None: ...

    @property
    def is_settled(self) -> bool: ...

    async def opened(self) -> None: ...
    async def settled(self) -> None: ...
    def accepted_offset(self) -> int: ...
    def accepted_cursor(self) -> str: ...
    def child_place(self, agent_id: str) -> AgentStream: ...


class StreamBackend(Protocol):
    def open_sink(self, agent_id: str) -> EventSink: ...


class TurnStreamContext(BaseModel):
    """Identify the agent, turn and message when publishing from an activity."""

    turn_id: str
    turn_number: int
    message_id: str | None = None
    agent_id: str
    stream: AgentStream | None = None


class TurnStreamToken(BaseModel):
    """The observer uses the model id to open its bracket before the first streamed event."""

    context: TurnStreamContext
    model: str | None = None
