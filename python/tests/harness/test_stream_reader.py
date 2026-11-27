import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from temporal_agent_harness.harness.agent_client import AgentClient
from temporal_agent_harness.harness.agent_protocol import (
    AgentClosed,
    AgentEvent,
    AgentStatePatch,
    AgentStateSnapshot,
    AgentStatus,
    CloseReason,
    ContribStreamLocation,
    TurnEnded,
)
from temporal_agent_harness.harness.stream_reader import (
    ContribStreamReader,
    ResumePoint,
    StreamNotReadyError,
    TurnCursorError,
    WorkflowStreamsReader,
    declared_stream,
)
from temporalio.service import RPCError, RPCStatusCode


async def test_location_uses_the_workflow_memo_without_a_worker_query():
    client = MagicMock()
    handle = client.get_workflow_handle.return_value
    description = MagicMock()
    handle.describe = AsyncMock(return_value=description)
    description.memo_value = AsyncMock(
        return_value={
            "transport": "contrib_stream",
            "agent_id": "agent",
            "ancestor_ids": [],
            "stream_id": "stream",
            "store": "worker-store",
        }
    )

    location = await declared_stream(client, "workflow")

    assert location.store == "worker-store"
    handle.query.assert_not_called()
    client.config.assert_not_called()

    description.memo_value.return_value = None
    with pytest.raises(StreamNotReadyError):
        await declared_stream(client, "workflow")
    client.config.assert_not_called()


@pytest.mark.parametrize("transport", ["workflow_streams", "contrib_stream"])
async def test_transport_mismatch_fails_before_reading(transport):
    client = MagicMock()
    if transport == "workflow_streams":
        reader = WorkflowStreamsReader(client, "workflow")
        point = ResumePoint("contrib_stream", "01")
    else:
        location = ContribStreamLocation(
            agent_id="agent",
            ancestor_ids=[],
            stream_id="stream",
            store="store",
        )
        reader = ContribStreamReader(client, "workflow", location)
        point = ResumePoint("workflow_streams", "1")

    with pytest.raises(TurnCursorError, match="different stream transport"):
        await reader.check_cursor(point)

    client.get_workflow_handle.assert_not_called()
    client.get_stream.assert_not_called()


def _event(payload, turn=1):
    return AgentEvent(
        agent_id="agent", turn_id="turn", turn_number=turn, timestamp=0.0, event=payload
    )


def _reader(events, *, live_tail=False):
    reader = MagicMock()
    reader.check_cursor = AsyncMock()
    reader.at_head = AsyncMock(side_effect=lambda cursor: int(cursor or 0) >= len(events))

    async def read(*, resume, **_):
        start = int(resume.cursor or 0)
        for offset, event in enumerate(events, start + 1):
            yield event, ResumePoint("contrib_stream", str(offset)), True
        if live_tail:
            await asyncio.Event().wait()

    reader.events = read
    return reader


async def test_attach_reads_declared_store_when_status_is_unavailable():
    temporal = MagicMock()
    handle = temporal.get_workflow_handle.return_value
    description = MagicMock()
    description.memo_value = AsyncMock(
        return_value=ContribStreamLocation(
            agent_id="agent", ancestor_ids=[], stream_id="stream", store="worker-store"
        ).model_dump()
    )
    handle.describe = AsyncMock(return_value=description)
    handle.query = AsyncMock(
        side_effect=RPCError("Worker unavailable", RPCStatusCode.UNAVAILABLE, b"")
    )
    events = [_event(TurnEnded())]
    reader = _reader(events)

    with patch("temporal_agent_harness.harness.agent_client.stream_reader", return_value=reader):
        stream = await AgentClient(temporal, "workflow").attach(on_item=lambda event, _: event)
        assert [event async for event in stream] == events

    temporal.config.assert_not_called()


async def test_attach_keeps_the_close_event_after_the_last_turn():
    events = [_event(TurnEnded()), _event(AgentClosed(reason=CloseReason.REQUESTED), 0)]
    client = AgentClient(MagicMock(), "workflow")
    client._status_for_read = AsyncMock(
        return_value=AgentStatus(current_turn=1, close_reason=CloseReason.REQUESTED)
    )
    stream = client._attached(
        on_item=lambda event, _: event,
        reader=_reader(events),
        resume=ResumePoint(),
        stall_grace_seconds=5,
    )

    assert [event async for event in stream] == events


@pytest.mark.parametrize("resume_after_turn", [False, True])
async def test_attach_keeps_an_idle_state_patch_and_then_stops(resume_after_turn):
    patch_event = _event(
        AgentStatePatch(
            state_id="state", version=1, ops=[{"op": "replace", "path": "/value", "value": 1}]
        ),
        0,
    )
    events = [patch_event] if resume_after_turn else [_event(TurnEnded()), patch_event]
    client = AgentClient(MagicMock(), "workflow")
    client._status_for_read = AsyncMock(return_value=AgentStatus(current_turn=1))
    stream = client._attached(
        on_item=lambda event, _: event,
        reader=_reader(events, live_tail=True),
        resume=ResumePoint("contrib_stream", "1" if resume_after_turn else ""),
        stall_grace_seconds=5,
    )

    async with asyncio.timeout(2):
        assert [event async for event in stream] == events


async def test_attach_waits_for_buffered_turn_events_after_an_old_snapshot():
    events = [
        _event(AgentStateSnapshot(state_id="state", version=0, value={"value": 0}), 0),
        _event(TurnEnded()),
    ]
    reader = _reader(events, live_tail=True)
    acknowledged = False
    pending = iter([True, False])

    async def status():
        nonlocal acknowledged
        waiting = next(pending, False)
        acknowledged = not waiting
        return AgentStatus(current_turn=1, stream_pending=waiting)

    reader.at_head = AsyncMock(
        side_effect=lambda cursor: not acknowledged or int(cursor) >= len(events)
    )
    client = AgentClient(MagicMock(), "workflow")
    client._status_for_read = AsyncMock(side_effect=status)
    stream = client._attached(
        on_item=lambda event, _: event,
        reader=reader,
        resume=ResumePoint(),
        stall_grace_seconds=5,
    )

    async with asyncio.timeout(2):
        assert [event async for event in stream] == events
