// AgentClient closes the merged stream behind sendMessage and attach when a consumer stops early
// or the turn times out, against a faked client and streams.

import assert from "node:assert/strict";
import { afterEach, describe, it, mock } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { ServiceError, type Client } from "@temporalio/client";
import { WorkflowStreamClient } from "@temporalio/workflow-streams/client";
import type {
  AgentEvent,
  AgentStream,
  AgentMessageReply,
  AgentStatus,
  AgentStreamItem,
} from "@temporalio/agent-harness/harness/agent-protocol";
import { AgentClient, AgentTurnTimeout } from "../../src/harness/agent-client.ts";

const ev = (event: AgentStreamItem): AgentEvent => ({
  agent_id: "P",
  turn_id: "P-t1",
  turn_number: 1,
  message_id: null,
  timestamp: 0,
  event,
});

/** P's turn is still running: its stream never reaches turn_end and its next poll never answers. */
const liveTurn = [
  ev({ type: "turn_started" }),
  ev({ type: "tool_start", tool_id: "t1", tool_name: "x", tool_input: {} }),
];

/** Fakes P's stream as `liveTurn`, recording each close of a subscription to it. */
function liveStream(closes: string[]) {
  mock.method(
    WorkflowStreamClient,
    "create",
    (_client: Client, workflowId: string) =>
      ({
        getOffset: async () => liveTurn.length,
        subscribe: (_topics: unknown, fromOffset: number) => {
          const inner = (async function* () {
            for (let offset = fromOffset; offset < liveTurn.length; offset++)
              yield { topic: "turn_events", data: liveTurn[offset]!, offset };
            await new Promise(() => {});
          })();
          return {
            next: () => inner.next(),
            return: (v: undefined) => {
              closes.push(workflowId);
              return inner.return(v);
            },
            [Symbol.asyncIterator]() {
              return this;
            },
          };
        },
      }) as unknown as WorkflowStreamClient,
  );
}

const reply: AgentMessageReply = {
  turn_number: 1,
  turn_id: "P-t1",
  message_id: "m1",
  disposition: "opened",
  accepted_offset: 0,
  accepted_cursor: "0",
  stream: { transport: "workflow_streams", agent_id: "P" },
};

/** A client whose calls cannot be aborted, recording each abort signal it is handed. */
function fakeClient(
  signals: AbortSignal[] = [], location: AgentStream = reply.stream,
): Client {
  const status: Partial<AgentStatus> = { turn_active: true, pending_turns: [], current_turn: 1 };
  return {
    connection: { withDeadline: (_at: number, fn: () => unknown) => fn() },
    withAbortSignal: (signal: AbortSignal, fn: () => unknown) => {
      signals.push(signal);
      return fn();
    },
    workflow: {
      getHandle: () => ({
        executeUpdate: async () => reply,
        describe: async () => ({ memo: { agent_stream: location } }),
        query: async () => status,
      }),
    },
  } as unknown as Client;
}

afterEach(() => {
  mock.restoreAll();
});

describe("AgentClient closes its merged stream", () => {
  it("breaking out of sendMessage's stream closes the merge's subscriptions", async () => {
    const closes: string[] = [];
    liveStream(closes);
    const client = new AgentClient(fakeClient(), "P");
    for await (const [item] of await client.sendMessage("ask", {}, { timeoutSeconds: null })) {
      assert.ok(!(item instanceof Error));
      assert.equal(item.event.type, "turn_started");
      break;
    }
    assert.deepStrictEqual(closes, ["P"]);
  });

  it("a timeout yields AgentTurnTimeout last and closes the merge without waiting on its poll", async () => {
    const closes: string[] = [];
    const signals: AbortSignal[] = [];
    liveStream(closes);
    const client = new AgentClient(fakeClient(signals), "P");
    const items: unknown[] = [];
    const positions: string[] = [];
    const drained = (async () => {
      const stream = await client.sendMessage("ask", {}, { timeoutSeconds: 0.1 });
      for await (const [item, resume] of stream) {
        items.push(item);
        positions.push(resume);
      }
    })();
    await Promise.race([
      drained,
      sleep(2000).then(() => assert.fail("the timed-out stream did not close")),
    ]);
    assert.equal(items.length, liveTurn.length + 1);
    assert.ok(items.at(-1) instanceof AgentTurnTimeout);
    assert.equal(positions.at(-1), positions.at(-2));
    assert.deepStrictEqual(closes, ["P"]);
    assert.ok(signals.length > 0 && signals.every((s) => s.aborted));
  });

  it("breaking out of attach's stream closes the merge's subscriptions", async () => {
    const closes: string[] = [];
    liveStream(closes);
    const client = new AgentClient(fakeClient(), "P");
    for await (const [item] of await client.attach()) {
      assert.equal(item.event.type, "turn_started");
      break;
    }
    assert.deepStrictEqual(closes, ["P"]);
  });
});


describe("AgentClient stream routing", () => {
  it("rejects a resume token for another transport", async () => {
    const client = new AgentClient(fakeClient(), "P");
    await assert.rejects(client.attach({ resume: "contrib_stream@2" }), /does not match/);
  });

  it("uses the declared location with a supplied reader", async () => {
    const location: AgentStream = {
      transport: "contrib_stream", agent_id: "P", stream_id: "events",
      store: "primary", ancestor_ids: [],
    };
    let received: unknown;
    const client = new AgentClient(fakeClient([], location), "P", (_client, workflow, declared) => {
      assert.equal(workflow, "P");
      assert.deepEqual(declared, location);
      return {
        atHead: async () => false,
        async *read(options) {
          received = options.cursor;
          yield [ev({ type: "turn_end" }), "3"] as const;
        },
      };
    });
    const events = [];
    for await (const item of await client.attach({ resume: "contrib_stream@2" })) events.push(item);
    assert.equal(received, "2");
    assert.equal(events[0]?.[1], "contrib_stream@3");
  });

  it("reports a missing Brook reader without selecting Workflow Streams", async () => {
    const location: AgentStream = {
      transport: "contrib_stream", agent_id: "P", stream_id: "events",
      store: "primary", ancestor_ids: [],
    };
    const client = new AgentClient(fakeClient([], location), "P");
    await assert.rejects(client.attach(), /No TypeScript reader is installed for contrib_stream/);
  });
});

it("attach reads setup patches after the registration snapshot", async () => {
  const events: AgentEvent[] = [
    { ...ev({
      type: "state_snapshot", state_id: "plan", version: 0, value: { ready: false },
    }), turn_number: 0, turn_id: "" },
    { ...ev({
      type: "state_patch", state_id: "plan", version: 1,
      ops: [{ op: "replace", path: "/ready", value: true }],
    }), turn_number: 0, turn_id: "" },
  ];
  mock.method(WorkflowStreamClient, "create", () => ({
    getOffset: async () => events.length,
    subscribe: async function* () {
      for (const [offset, data] of events.entries()) yield { data, offset, topic: "turn_events" };
    },
  }) as unknown as WorkflowStreamClient);
  const temporal = fakeClient();
  mock.method(temporal.workflow, "getHandle", () => ({
    describe: async () => ({ memo: { agent_stream: reply.stream } }),
    query: async () => ({ current_turn: 0, turn_active: false, pending_turns: [] }),
  }) as never);
  const received = [];
  for await (const [event] of await new AgentClient(temporal, "P").attach()) received.push(event);
  assert.deepEqual(received, events);
});

it("reads a declared stream when its Worker cannot answer a status query", async () => {
  const location: AgentStream = {
    transport: "contrib_stream", agent_id: "P", stream_id: "events",
    store: "primary", ancestor_ids: [],
  };
  const temporal = fakeClient([], location);
  mock.method(temporal.workflow, "getHandle", () => ({
    describe: async () => ({ memo: { agent_stream: location } }),
    query: async () => { throw new ServiceError("Worker unavailable"); },
  }) as never);
  const client = new AgentClient(temporal, "P", () => ({
    atHead: async () => false,
    async *read(options) {
      const ended = ev({ type: "turn_end" });
      assert.equal(await options.shouldStop(true, ended, "1"), false);
      yield [ended, "1"] as const;
    },
  }));
  const received = [];
  for await (const [event] of await client.attach()) received.push(event.event.type);
  assert.deepEqual(received, ["turn_end"]);
});

for (const tail of ["state_patch", "agent_closed"] as const) {
  it(`attach reads ${tail} after the latest turn ends`, async () => {
    const afterTurn = tail === "agent_closed"
      ? ev({ type: "agent_closed", reason: "requested" })
      : { ...ev({ type: "state_patch", state_id: "plan", version: 1, ops: [] }), turn_number: 0 };
    const events = [ev({ type: "turn_end" }), afterTurn];
    mock.method(WorkflowStreamClient, "create", () => ({
      getOffset: async () => events.length,
      subscribe: async function* () {
        for (const [offset, data] of events.entries()) yield { data, offset, topic: "turn_events" };
      },
    }) as unknown as WorkflowStreamClient);
    const temporal = fakeClient();
    mock.method(temporal.workflow, "getHandle", () => ({
      describe: async () => ({ memo: { agent_stream: reply.stream } }),
      query: async () => ({
        current_turn: 1, turn_active: false, pending_turns: [],
        close_reason: tail === "agent_closed" ? "requested" : null,
      }),
    }) as never);
    const received = [];
    for await (const [event] of await new AgentClient(temporal, "P").attach()) received.push(event);
    assert.deepEqual(received, events);
  });
}


it("waits for pending writes before it decides that an idle stream is at its head", async () => {
  const location: AgentStream = {
    transport: "contrib_stream", agent_id: "P", stream_id: "events",
    store: "primary", ancestor_ids: [],
  };
  const temporal = fakeClient([], location);
  let queries = 0;
  mock.method(temporal.workflow, "getHandle", () => ({
    describe: async () => ({ memo: { agent_stream: location } }),
    query: async () => ({
      current_turn: 1, turn_active: false, pending_turns: [],
      stream_pending: ++queries < 3,
    }),
  }) as never);
  const client = new AgentClient(temporal, "P", () => ({
    atHead: async () => {
      assert.equal(queries, 3);
      return true;
    },
    async *read(options) {
      const ended = ev({ type: "turn_end" });
      assert.equal(await options.shouldStop(true, ended, "1"), true);
      yield [ended, "1"] as const;
    },
  }));
  const received = [];
  for await (const [event] of await client.attach()) received.push(event.event.type);
  assert.deepEqual(received, ["turn_end"]);
});


for (const active of [false, true]) {
  it(`rejects a future cursor while the agent is ${active ? "busy" : "idle"}`, async () => {
    liveStream([]);
    const temporal = fakeClient();
    mock.method(temporal.workflow, "getHandle", () => ({
      describe: async () => ({ memo: { agent_stream: reply.stream } }),
      query: async () => ({ current_turn: 1, turn_active: active, pending_turns: [] }),
    }) as never);
    const client = new AgentClient(temporal, "P");
    await assert.rejects(async () => {
      const stream = await client.attach({ resume: "workflow_streams@99" });
      await stream.next();
    }, /cursor is beyond the stream head/);
  });
}
