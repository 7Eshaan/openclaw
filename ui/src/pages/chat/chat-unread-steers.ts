import { readSessionMessageIdentity } from "@openclaw/gateway-client/browser";
import type { ChatPendingInputsPage } from "../../../../packages/gateway-protocol/src/schema/logs-chat.js";
import type { ChatQueueDisplayItem } from "../../lib/chat/chat-types.ts";
import { isRealUserInput } from "../../lib/chat/message-normalizer.ts";
import { readPendingSendStatus } from "./chat-thread-items.ts";

type PendingInput = ChatPendingInputsPage["items"][number];
export type UnreadSteer = PendingInput &
  Pick<ChatQueueDisplayItem, "waitingFor" | "steering" | "sendNow" | "unconfirmed">;

type ActiveRun = { runId?: string | null };
type Split = { opener: string | null | undefined; read: unknown[]; unread: Map<string, unknown> };

const splits = new WeakMap<readonly unknown[], Split>();

export function splitUnreadSteers(messages: unknown[], run: ActiveRun): Split {
  let split = splits.get(messages);
  if (!split || split.opener !== run.runId) {
    const unread = new Map<string, unknown>();
    const read = messages.filter((message) => {
      const runId =
        readPendingSendStatus(message)?.state === "sending" &&
        readSessionMessageIdentity(message)?.sendId;
      if (!runId || runId === run.runId) {
        return true;
      }
      unread.set(runId, message);
      return false;
    });
    split = { opener: run.runId, read: unread.size ? read : messages, unread };
    splits.set(messages, split);
  }
  return split;
}

export function collectUnreadSteers(
  unread: ReadonlyMap<string, unknown>,
  inputs: readonly PendingInput[],
  activeRunId: string | null | undefined,
): UnreadSteer[] {
  const waiting = inputs.filter(
    (input) =>
      input.state === "queued" &&
      input.runId &&
      (input.steerNow || !input.queued) &&
      isRealUserInput(input.message),
  );
  const opener = activeRunId ?? waiting.find((input) => !input.steerNow)?.runId;
  const steers: UnreadSteer[] = waiting.filter(
    (input) => input.runId !== opener || unread.has(input.runId ?? ""),
  );
  const accepted = new Set(inputs.map((input) => input.runId));
  for (const [runId, message] of unread) {
    if (!accepted.has(runId)) {
      const { timestamp = 0, __openclaw } = message as {
        timestamp?: number;
        __openclaw?: { followUp?: true };
      };
      steers.push({
        id: runId,
        runId,
        acceptedAt: timestamp,
        state: "queued",
        unconfirmed: true,
        message,
        ...(__openclaw?.followUp ? { queued: true as const } : {}),
      });
    }
  }
  const sendable = steers
    .filter((input) => input.steerNow?.status === "available")
    .toSorted((left, right) => left.acceptedAt - right.acceptedAt)
    .at(-1);
  return steers.map((input) => ({
    ...input,
    ...(input.queued && !input.steerNow ? {} : { steering: true as const }),
    ...(input === sendable ? { sendNow: true as const } : {}),
  }));
}
