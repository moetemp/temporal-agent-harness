from temporalio import workflow
from temporalio.contrib.workflow_streams import WorkflowStream

from temporal_agent_kit.agent_protocol import TURN_EVENTS_TOPIC, AgentEvent
from temporal_agent_kit.stream_backend import STREAM_MEMO, EventPublisher, StreamBackend
from temporal_agent_kit.stream_context import (
    WorkflowStreamsCursor,
    WorkflowStreamsLocation,
)


class WorkflowStreams(StreamBackend):
    @property
    def location(self) -> WorkflowStreamsLocation:
        return WorkflowStreamsLocation(transport="workflow_streams")

    def __init__(self) -> None:
        self._stream = WorkflowStream()
        if workflow.in_workflow() and workflow.patched(
            "agent-kit-declare-workflow-streams"
        ):
            workflow.upsert_memo({STREAM_MEMO: self.location.model_dump()})
        self._topic = self._stream.topic(TURN_EVENTS_TOPIC, type=AgentEvent)

    @property
    def publisher(self) -> EventPublisher:
        return self._topic

    def accepted_offset(self) -> WorkflowStreamsCursor | None:
        offset = self._stream._on_offset()
        return (
            WorkflowStreamsCursor(transport="workflow_streams", from_offset=offset)
            if offset
            else None
        )
