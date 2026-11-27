from __future__ import annotations

from dataclasses import dataclass, field

from temporal_agent_harness.harness.agent_protocol import (
    AgentEvent,
    AgentEventType,
    SubagentMessageDelivered,
    SubagentMessageSent,
    SubagentReplyReceived,
    SubagentStopped,
)


@dataclass(frozen=True)
class MountChild:
    workflow_id: str
    from_offset: int
    subagent_id: str


@dataclass(frozen=True)
class UnmountChild:
    workflow_id: str


@dataclass
class Gates:
    """Keep child events between their parent's dispatch and reply."""

    sent: set[tuple[str, str]] = field(default_factory=set)
    delivered: dict[tuple[str, str], int] = field(default_factory=dict)
    pending: set[tuple[str, str]] = field(default_factory=set)
    opened: set[tuple[str, int]] = field(default_factory=set)
    child_turn_ended: set[tuple[str, int]] = field(default_factory=set)
    gone: set[str] = field(default_factory=set)

    def mark_gone(self, workflow_id: str) -> None:
        self.gone.add(workflow_id)
        self.pending = {key for key in self.pending if key[0] != workflow_id}

    def skip(self, *, is_child: bool, source_workflow_id: str, ev: AgentEvent) -> bool:
        # A joined message's delivery can follow events from the turn already in progress.
        return (
            is_child
            and ev.turn_number != 0
            and not isinstance(ev.event, SubagentMessageDelivered)
            and (source_workflow_id, ev.turn_number) not in self.opened
        )

    def ready(self, *, is_child: bool, source_workflow_id: str, ev: AgentEvent) -> bool:
        if isinstance(ev.event, SubagentMessageDelivered) and is_child:
            return (source_workflow_id, ev.event.dispatch_id) in self.sent
        if self.skip(is_child=is_child, source_workflow_id=source_workflow_id, ev=ev):
            return False
        if isinstance(ev.event, SubagentReplyReceived):
            if ev.event.subagent_turn is None:
                return True
            if ev.event.workflow_id in self.gone:
                return True
            dispatch = (ev.event.workflow_id, ev.event.dispatch_id)
            turn = self.delivered.get(dispatch)
            return (
                turn == ev.event.subagent_turn
                and (ev.event.workflow_id, turn) in self.child_turn_ended
            )
        return True

    def on_emit(
        self, *, is_child: bool, source_workflow_id: str, ev: AgentEvent
    ) -> MountChild | UnmountChild | None:
        if isinstance(ev.event, SubagentMessageSent):
            key = (ev.event.workflow_id, ev.event.dispatch_id)
            self.sent.add(key)
            self.pending.add(key)
            return MountChild(
                workflow_id=ev.event.workflow_id,
                from_offset=ev.event.from_offset,
                subagent_id=ev.event.subagent_id,
            )
        if isinstance(ev.event, SubagentMessageDelivered) and is_child:
            key = (source_workflow_id, ev.event.dispatch_id)
            self.delivered[key] = ev.event.subagent_turn
            self.opened.add((source_workflow_id, ev.event.subagent_turn))
        if isinstance(ev.event, SubagentReplyReceived):
            self.pending.discard((ev.event.workflow_id, ev.event.dispatch_id))
            if ev.event.subagent_turn is None and not any(
                workflow_id == ev.event.workflow_id for workflow_id, _ in self.pending
            ):
                return UnmountChild(workflow_id=ev.event.workflow_id)
        if isinstance(ev.event, SubagentStopped):
            return UnmountChild(workflow_id=ev.event.workflow_id)
        if is_child and ev.event.type == AgentEventType.TURN_END:
            self.child_turn_ended.add((source_workflow_id, ev.turn_number))
        return None

    def has_unfinished_dispatch(self, workflow_id: str) -> bool:
        return any(
            (workflow_id, self.delivered.get(key)) not in self.child_turn_ended
            for key in self.pending
            if key[0] == workflow_id
        )
