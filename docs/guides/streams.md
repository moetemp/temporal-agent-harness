# Choose the event backend

Python agents use Workflow Streams when `AgentWorkflowRunner` omits `stream`.
Workflow Streams needs no separate Store.

To use Streams, configure a Store on the Temporal client and select it explicitly.

```python
from temporal_agent_kit.streams import Streams

self._runner = AgentWorkflowRunner(
    config,
    stream=Streams(),
    approval_policy_default=ToolApprovalPolicy.allow_inherently_safe(),
)
```

To select Workflow Streams explicitly, pass `stream=WorkflowStreams()` from
`temporal_agent_kit.workflow_streams`.

`Streams` and `WorkflowStreams` implement `StreamBackend`.
Both backends use the same publishing and reader interfaces. Each agent has its own
stream. Subagents keep the existing dispatch, reply, and merge behavior.

## Configure Streams

Streams needs the experimental
[Python Streams SDK](https://github.com/temporalio/sdk-python/pull/2129).
Redis support comes from [sdk-streams](https://github.com/temporal-community/sdk-streams/pull/13)
and requires Redis 7.0 or later. Build and install both packages in your application environment.

Repository checks use Bazel's pinned SDK. Installing packages in a local Python environment
won't change that dependency. Native Streams tests skip when the pinned SDK lacks Streams.

Use the same Store and data converter in the Worker, Python client, and console server.
For Redis, configure the Temporal client with the external Store package

```python
from temporalio.client import Client
from temporalio.streams import StreamConfig
from temporalio_streams_redis import RedisStreamStore

from temporal_agent_kit.plugin import AgentKitPlugin

stream_config = StreamConfig(
    stores=[RedisStreamStore("redis://localhost:6379", key_prefix="agent-events")],
)
client = await Client.connect(
    "localhost:7233",
    stream_config=stream_config,
    plugins=[AgentKitPlugin()],
)
```

Pass that client to the Worker and `AgentClient`. For the console server, pass the
matching config to `create_agent_kit_app(stream_config=stream_config, ...)`.
The packaged CLI does not expose Store configuration. Use the app factory for Streams.

To select a specific configured Store, pass `stream=Streams(store="store-name")`
from `temporal_agent_kit.streams`. `Streams()` uses the SDK's Store selection.
Both transports declare their location in the Workflow memo. Older Workflow Streams
executions can be identified by their offset query.
`MemoryStreamStore` is useful for tests where the Worker and reader share one process.

## Resume and failures

Treat the offset passed to `on_item` as opaque. Save it and pass it unchanged to
`AgentClient.attach(from_offset=...)`. The cursor carries the transport and either an
inclusive `from_offset` (Workflow Streams) or an exclusive `after_offset` (Streams).
Omit it to read from the beginning. The HTTP API sends opaque resume tokens.

When a Streams Activity opens a publisher, it first sends a Workflow Update that waits
for pending Workflow appends. Each acquisition records an accepted and a completed
Update in History. Workflow and Activity writes drain before their completion. Store failures can delay
message acceptance and agent progress. Failed Activity attempts can leave partial or
repeated output. An empty Store page is not the end of an active Workflow.

Store retention limits how long readers can resume. Keep Records for the required resume
period. Workflow History cannot restore expired event bodies.

The root resume cursor retains the existing subagent behavior. A reconnect after a
child's dispatch can omit that child's remaining detail. Omit the cursor to read it again.
This change does not add attempt replacement or continue-as-new support.

Direct TypeScript readers and Nexus polling require Workflow Streams. The Nexus
send operation can accept a message before it learns that polling is unavailable.
The browser console reads Streams through the Python server.
