"""Sandbox-safe inputs and results for a parent dispatch to a child workflow."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from pydantic import BaseModel, Field

from temporal_agent_harness.harness.agent_protocol.agent_interface import AgentMessage

RUN_SUBAGENT_TURN_ACTIVITY = "run_subagent_turn"

SEND_SUBAGENT_MESSAGE_UPDATE = "send_subagent_message"

DEFAULT_SUBAGENT_HEARTBEAT_INTERVAL = timedelta(seconds=10)
DEFAULT_SUBAGENT_HEARTBEAT_TIMEOUT = DEFAULT_SUBAGENT_HEARTBEAT_INTERVAL * 2

DEFAULT_SUBAGENT_START_TO_CLOSE_TIMEOUT = timedelta(hours=1)


class RunSubagentTurnInput(BaseModel):
    """The activity forwards the parent's dispatch id to the child's Update."""

    child_workflow_id: str = Field(
        description="The child agent workflow this turn targets — the subagent the parent "
        "started via its start_<key> tool and is now addressing."
    )
    type: str = Field(
        description="The send_agent_message envelope 'type': the name of the target "
        "@agent.accepts handler on the child to route this turn to."
    )
    payload: dict[str, Any] = Field(
        default_factory=dict,
        description="The send_agent_message envelope 'payload': the JSON of the target "
        "handler's input model.",
    )
    dispatch_id: str


class SubagentTurnResult(BaseModel):
    """The outcome of one subagent turn — returned by the activity to the parent's
    ``send_<function>`` tool."""

    output: dict[str, Any] = Field(default_factory=dict)
    turn_id: str = Field(description="The id of the turn the child actually ran.")
    turn_number: int = Field(
        description="The number of the turn the child actually ran."
    )
    consumed_offset: int = Field(
        description="On Workflow Streams, the child's stream head just past this turn's "
        "turn_end (``MessageResult.stream_offset``). The caller passes it as the next turn's "
        "from_offset. 0 on ContribStream."
    )


class SubagentMessage(BaseModel):
    """The parent needs this id to match delivery with its request."""

    message: AgentMessage
    dispatch_id: str
