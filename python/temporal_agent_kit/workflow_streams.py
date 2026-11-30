from temporalio.contrib.workflow_streams import WorkflowStream

from temporal_agent_kit.agent_protocol import TURN_EVENTS_TOPIC, AgentEvent
from temporal_agent_kit.stream_backend import EventPublisher, StreamBackend


class WorkflowStreams(StreamBackend):
    def __init__(self) -> None:
        self._stream = WorkflowStream()
        self._topic = self._stream.topic(TURN_EVENTS_TOPIC, type=AgentEvent)

    @property
    def publisher(self) -> EventPublisher:
        return self._topic

    def accepted_offset(self) -> int:
        return self._stream._on_offset()
