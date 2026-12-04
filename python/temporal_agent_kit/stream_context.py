"""Stream locations, protocol cursors, and the activity publishing context."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, BeforeValidator, Field


class WorkflowStreamsLocation(BaseModel):
    transport: Literal["workflow_streams"]


class StreamsLocation(BaseModel):
    transport: Literal["streams"]
    store: str
    stream_id: str


StreamLocation = Annotated[
    WorkflowStreamsLocation | StreamsLocation, Field(discriminator="transport")
]


class WorkflowStreamsCursor(BaseModel):
    transport: Literal["workflow_streams"]
    from_offset: int = Field(ge=0, strict=True)


class StreamsCursor(BaseModel):
    transport: Literal["streams"]
    after_offset: str = Field(pattern=r"^(?:[0-9a-f]{2})+$")


StreamCursor = Annotated[
    WorkflowStreamsCursor | StreamsCursor, Field(discriminator="transport")
]


def _legacy_cursor(value: object) -> object:
    # Released Workflow Streams histories carry integer positions.
    if type(value) is int:
        return (
            WorkflowStreamsCursor(transport="workflow_streams", from_offset=value)
            if value
            else None
        )
    return value


RecordedCursor = Annotated[StreamCursor | None, BeforeValidator(_legacy_cursor)]


class TurnStreamContext(BaseModel):
    """The bits an activity needs to publish stream events back to a specific turn.

    Read on the workflow side from ``AgentWorkflowRunner.current_stream_context``, serialized
    across the activity boundary in the activity's request payload, and unpacked on the activity
    side by ``AgentWorkflowRunner.publisher_from_activity`` (which targets the activity's own
    parent workflow). Callers thread it as one opaque value rather than the individual fields.
    """

    turn_id: str = Field(description="The id of the turn to publish against.")
    turn_number: int = Field(description="The monotonic number of that turn.")
    message_id: str | None = Field(
        default=None,
        description="The id of the inbound message whose dispatch this activity is part of — "
        "stamped onto every event the activity publishes (``AgentEvent.message_id``) so a "
        "streamed delta or tool call is attributable to the message that caused it, not merely "
        "to the turn. Resolved workflow-side from the ambient per-participant context when the "
        "carrier is built (``AgentWorkflowRunner.current_stream_context``), so an activity "
        "threads it without knowing it exists. ``None`` when the work belongs to no single "
        "message.",
    )
    agent_id: str = Field(
        description="The short id of the agent that owns this turn — stamped onto every event the "
        "activity publishes (``AgentEvent.agent_id``). Threaded here because an activity can't "
        "derive it from ``activity.info()`` (which only knows the workflow_id), and the agent's id "
        "is no longer its workflow_id but a short, parent-assignable handle."
    )
    # Activity inputs recorded before transport declarations omit this field.
    stream_location: StreamLocation = Field(
        default_factory=lambda: WorkflowStreamsLocation(transport="workflow_streams")
    )
