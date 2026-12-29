import { describe, expect, it } from "vitest";
import { isSteerableQueuedMessage } from "./chat-queue.ts";
import { nativeMessage } from "./chat-thread-fixtures.test-support.ts";
import { collectUnreadSteers, splitUnreadSteers } from "./chat-unread-steers.ts";

type Input = Parameters<typeof collectUnreadSteers>[1][number];

const sending = (runId: string) =>
  nativeMessage("user", runId, 1, {
    kind: "pending-send",
    state: "sending",
    idempotencyKey: `${runId}:user`,
  });
const input = (runId: string, extra: Partial<Input> = {}): Input => ({
  id: runId,
  runId,
  acceptedAt: 1,
  state: "queued",
  message: nativeMessage("user", runId, 1, {}),
  ...extra,
});
const available = { status: "available" as const, tools: [] };
const blocked = { status: "blocked" as const, tools: ["exec"] };
const ids = (steers: { runId?: string }[]) => steers.map((steer) => steer.runId);

describe("unread steers", () => {
  it("keeps a sent steer out of the chat until it is read or starts its own turn", () => {
    const messages = [nativeMessage("user", "Saved", 1, { seq: 1 }), sending("steer")];
    const active = splitUnreadSteers(messages, { runId: "run" });
    expect(active.read).toEqual([messages[0]]);
    expect([...active.unread.keys()]).toEqual(["steer"]);
    expect(splitUnreadSteers(messages, { runId: null }).read).toEqual([messages[0]]);
    expect(splitUnreadSteers(messages, { runId: "steer" }).read).toBe(messages);
  });

  it("does not call a follow-up a steer", () => {
    const message = sending("later") as { __openclaw: object };
    const followUp = { ...message, __openclaw: { ...message.__openclaw, followUp: true } };
    const [later, steer] = collectUnreadSteers(
      new Map<string, unknown>([
        ["later", followUp],
        ["steer", sending("steer")],
      ]),
      [],
      "run",
    );
    expect(later?.steering).toBeUndefined();
    expect(steer?.steering).toBe(true);
    expect([later, steer].every((item) => item?.unconfirmed)).toBe(true);
    const shown = (unconfirmed?: true) => ({
      id: "later",
      text: "later",
      createdAt: 1,
      serverQueued: true as const,
      pendingRunId: "later",
      unconfirmed,
    });
    expect(isSteerableQueuedMessage(shown(true))).toBe(false);
    expect(isSteerableQueuedMessage(shown())).toBe(true);
  });

  it("lists an accepted steer before the Gateway says whether it can be sent now", () => {
    const inputs = [input("run"), input("steer")];
    expect(ids(collectUnreadSteers(new Map(), inputs, "run"))).toEqual(["steer"]);
    expect(ids(collectUnreadSteers(new Map(), inputs, null))).toEqual(["steer"]);
  });

  it("leaves queued follow-ups and mail from other chats to their own places", () => {
    const mail = nativeMessage("user", "Mail", 1, {}, { provenance: { kind: "inter_session" } });
    const inputs = [input("later", { queued: true }), input("mail", { message: mail })];
    expect(collectUnreadSteers(new Map(), inputs, "run")).toEqual([]);
  });

  it("offers Send now only on the newest sendable steer", () => {
    const steers = collectUnreadSteers(
      new Map([["d", sending("d")]]),
      [
        input("a", { acceptedAt: 1, steerNow: available }),
        input("b", { acceptedAt: 2, steerNow: available }),
        input("c", { acceptedAt: 3, steerNow: blocked, queued: true }),
      ],
      "run",
    );
    expect(ids(steers)).toEqual(["a", "b", "c", "d"]);
    expect(ids(steers.filter((steer) => steer.sendNow))).toEqual(["b"]);
    expect(steers.every((steer) => steer.steering)).toBe(true);
  });
});
