"""The parts of ``contrib_stream`` that the SDK's Streams API leaves to the harness, and the
Stream config that the harness builds from the environment.

They need no server. A released SDK has no Streams API, so the tests skip there.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import pytest

# A released SDK has no Streams API. The tests still collect there and skip, since a module
# with no test fails its Bazel target.
try:
    from temporal_agent_harness.harness import contrib_stream
    from temporal_agent_harness.harness._contrib_stream_parts import (
        MAX_APPEND_RECORDS,
        AppendBuffer,
    )
except ImportError:
    pytestmark = pytest.mark.skip(reason="needs the SDK's Streams API")


class _Appends:
    """An append that keeps each batch, and fails the calls that ``fail`` names."""

    def __init__(self, *, delay: float = 0.0, fail: set[int] | None = None) -> None:
        self.batches: list[list[Any]] = []
        self._delay = delay
        self._fail = fail or set()
        self._in_flight = 0
        self.most_in_flight = 0

    async def __call__(self, *values: Any) -> None:
        self._in_flight += 1
        self.most_in_flight = max(self.most_in_flight, self._in_flight)
        try:
            await asyncio.sleep(self._delay)
            if len(self.batches) in self._fail:
                self.batches.append([])
                raise RuntimeError("the Store refused the append")
            self.batches.append(list(values))
        finally:
            self._in_flight -= 1


async def test_a_burst_keeps_its_order_with_one_append_in_flight():
    appends = _Appends(delay=0.01)
    async with AppendBuffer[int](appends, max_delay=timedelta(milliseconds=5)) as buffer:
        for value in range(MAX_APPEND_RECORDS * 2 + 10):
            buffer.publish(value)
        await asyncio.sleep(0.005)
        # Values published during an append wait for the next one.
        for value in range(MAX_APPEND_RECORDS * 2 + 10, MAX_APPEND_RECORDS * 2 + 20):
            buffer.publish(value)

    written = [value for batch in appends.batches for value in batch]
    assert written == list(range(MAX_APPEND_RECORDS * 2 + 20))
    assert all(len(batch) <= MAX_APPEND_RECORDS for batch in appends.batches)
    assert appends.most_in_flight == 1


async def test_an_append_starts_at_most_max_delay_after_the_first_value():
    appends = _Appends()
    buffer = AppendBuffer[str](appends, max_delay=timedelta(milliseconds=20))
    buffer.publish("a")
    buffer.publish("b")
    assert appends.batches == []

    await asyncio.sleep(0.2)

    assert appends.batches == [["a", "b"]]


async def test_leaving_a_failed_block_writes_the_tail():
    appends = _Appends()
    with pytest.raises(ValueError, match="the Activity failed"):
        async with AppendBuffer[str](appends, max_delay=timedelta(seconds=60)) as buffer:
            buffer.publish("half")
            buffer.publish("an answer")
            raise ValueError("the Activity failed")

    assert appends.batches == [["half", "an answer"]]


async def test_a_refused_append_stops_the_writes_after_it():
    appends = _Appends(fail={0})
    buffer = AppendBuffer[str](appends, max_delay=timedelta(milliseconds=1))
    buffer.publish("refused")
    with pytest.raises(RuntimeError, match="refused"):
        await buffer.flush()

    # A reader sees no gap, so nothing after the refused append is written.
    with pytest.raises(RuntimeError, match="refused"):
        buffer.publish("later")
    assert appends.batches == [[]] and buffer.unwritten == 1


async def test_leaving_a_block_raises_the_error_of_its_tail():
    appends = _Appends(fail={0})
    with pytest.raises(RuntimeError, match="refused"):
        async with AppendBuffer[str](appends, max_delay=timedelta(seconds=60)) as buffer:
            buffer.publish("refused")


def test_store_cursors_are_whole_bytes_in_hex():
    assert contrib_stream.parse_cursor("") is None
    assert contrib_stream.parse_cursor("00ff") == b"\x00\xff"
    for bad in ("xyz", "abc", "00ff ", "0001.t0002", "01.s"):
        with pytest.raises(contrib_stream.TurnCursorError):
            contrib_stream.parse_cursor(bad)


def test_the_config_from_the_environment_holds_a_run_through_a_store_outage(monkeypatch):
    from temporal_agent_harness.harness import contrib_stream

    monkeypatch.setenv("STREAMS_STORE", "memory")
    config = contrib_stream.stream_config_from_env()

    assert config is not None and [store.name for store in config.stores] == ["memory"]
    # Each Stream call of Workflow code retries until the Store is back.
    options = config.workflow_call_options
    assert options.retry_policy.maximum_attempts == 0
    assert options.start_to_close_timeout == timedelta(seconds=60)
    # Every client of the process gets the one memory Store.
    again = contrib_stream.stream_config_from_env()
    assert again is not None and again.stores[0] is config.stores[0]

    monkeypatch.delenv("STREAMS_STORE")
    assert contrib_stream.stream_config_from_env() is None
