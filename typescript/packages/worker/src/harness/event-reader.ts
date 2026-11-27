import type { Client } from "@temporalio/client";
import { WorkflowStreamClient } from "@temporalio/workflow-streams/client";
import type { AgentEvent, AgentStream } from "@temporalio/agent-harness/harness/agent-protocol";
import { mergeStream, selectLive, selectReplay } from "./stream-merge/index.ts";

export interface ReadEventsOptions {
  cursor: string;
  skipUntilTurnId?: string | null;
  live?: boolean;
  stallGraceSeconds?: number;
  signal?: AbortSignal;
  shouldStop(own: boolean, event: AgentEvent, cursor: string): Promise<boolean>;
}

export interface EventReader {
  atHead(cursor: string): Promise<boolean>;
  read(options: ReadEventsOptions): AsyncGenerator<readonly [AgentEvent, string], void, unknown>;
}

export type EventReaderFactory = (
  client: Client, workflowId: string, location: AgentStream,
) => EventReader;

export function decodeResume(text: string, location: AgentStream): string {
  if (!text) return "";
  const separator = text.indexOf("@");
  if (separator < 0 || text.slice(0, separator) !== location.transport) {
    throw new TypeError("The resume point does not match the agent's stream transport");
  }
  return text.slice(separator + 1);
}

function offset(cursor: string): number {
  if (!/^\d*$/.test(cursor) || !Number.isSafeInteger(Number(cursor))) {
    throw new TypeError("Invalid Workflow Streams cursor");
  }
  return Number(cursor);
}

export const createEventReader: EventReaderFactory = (client, workflowId, location) => {
  if (location.transport !== "workflow_streams") {
    throw new TypeError(
      "No TypeScript reader is installed for contrib_stream. Supply an EventReaderFactory.",
    );
  }
  const headFor = async (cursor: string) => {
    const requested = offset(cursor);
    const head = await WorkflowStreamClient.create(client, workflowId).getOffset();
    if (requested > head) throw new TypeError("Workflow Streams cursor is beyond the stream head");
    return head;
  };
  return {
    async atHead(cursor) {
      return await headFor(cursor) === offset(cursor);
    },
    async *read(options) {
      await headFor(options.cursor);
      const events = mergeStream({
        client,
        rootWorkflowId: workflowId,
        rootFromOffset: offset(options.cursor),
        skipUntilTurnId: options.skipUntilTurnId ?? null,
        select: options.live ? selectLive : selectReplay,
        shouldStop: (source, event) => options.shouldStop(
          !source.isChild, event, String(source.headOffset + 1),
        ),
        ...(options.stallGraceSeconds === undefined ? {} : {
          stallGraceSeconds: options.stallGraceSeconds,
        }),
        ...(options.signal === undefined ? {} : { signal: options.signal }),
      });
      for await (const [event, position] of events) yield [event, String(position)];
    },
  };
};
