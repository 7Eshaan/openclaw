/* @vitest-environment jsdom */

import { GatewayProtocolRequestTimeoutError as Timeout } from "@openclaw/gateway-client/browser";
import { expect, it, vi } from "vitest";
import { GatewayRequestError } from "../../api/gateway-connect-errors.ts";
import { listStoredChatOutboxes } from "../../lib/chat/outbox-store-projection.ts";
import { sessionsResult } from "../../lib/sessions/session-capability.test-support.ts";
import { useFakeClock } from "../../test-helpers/fake-clock.ts";
import { switchChatHistoryBranch } from "./chat-history-actions.ts";
import { getChatHistoryLoadState } from "./chat-history-state.ts";
import { loadChatHistory } from "./chat-history.ts";
import { requestCalls } from "./chat-host.test-support.ts";
import { chatOutboxOwner } from "./chat-outbox-owner.ts";
import {
  input,
  makeChatPageHost,
  page,
  sessionId,
  sessionKey,
} from "./chat-pending-inputs.test-support.ts";
import { applyChatPendingInputs, loadChatPendingInputs } from "./chat-pending-inputs.ts";
import { holdProviderReviewQueuedInputs } from "./chat-provider-review.ts";
import { updateQueuedMessage } from "./chat-queue.ts";
import { flushChatQueueForEvent, retryQueuedChatMessage } from "./chat-send-actions.ts";
import { handleSendChat } from "./chat-send-submit.ts";
import { chatQueueCleanupError as cleanupError } from "./chat-send-support.ts";
import { patchChatSessionSettings } from "./chat-settings-patches.ts";
import { handlePageGatewayEvent } from "./chat-state-events.test-support.ts";
import { useChatSendBrowserFixture } from "./outbox-browser.test-support.ts";
import { setChatHistoryCursor } from "./session-message-cache.ts";

const runId = "train";
const seed = { role: "assistant", content: "Earlier answer", __openclaw: { id: "start", seq: 1 } };
const user = {
  role: "user",
  content: "Which train?",
  __openclaw: { id: "input", seq: 2, idempotencyKey: runId + ":user" },
};
useChatSendBrowserFixture();

async function live(selectedKey = sessionKey, branch?: { activeLeafEntryId: string | null }) {
  const active = {
    sessionKey: selectedKey,
    sessionId,
    agentId: "main",
    hasActiveRun: true,
    activeRunIds: [runId],
  };
  const pendingInputs = { items: [], total: 0, queuedCount: 0 };
  const sessionInfo = {
    key: selectedKey,
    kind: "direct",
    sessionId,
    activeLeafEntryId: "start",
    hasActiveRun: false,
    ...branch,
  };
  const host = makeChatPageHost({
    sessionKey: selectedKey,
    currentSessionId: sessionId,
    requestHandlers: {
      "chat.history": {
        sessionId,
        messages: branch?.activeLeafEntryId === null ? [] : [seed],
        sessionInfo,
        deltaCursor: "from-start",
        pendingInputs,
      },
    },
  });
  await loadChatHistory(host, { deferBranches: true });
  expect(getChatHistoryLoadState(host).phase).toBe("committed");
  expect(host.chatHistoryCursor?.cursor).toBe("from-start");
  host.chatRunId = runId;
  host.chatStream = "";
  host.request.mockClear();
  const savedHistory = {
    sessionId,
    messages: [seed, user],
    sessionInfo: { ...sessionInfo, ...active, activeLeafEntryId: "input" },
    deltaCursor: "through-input",
    pendingInputs,
  };
  host.request.mockResolvedValue(savedHistory);
  const deliver = (message: unknown = user, fields: Record<string, unknown> = {}) =>
    handlePageGatewayEvent(host, {
      type: "event",
      event: "session.message",
      payload: { ...active, messageId: "input", messageSeq: 2, message, ...fields },
    });
  const change = (reason: string, fields: Record<string, unknown> = {}) =>
    handlePageGatewayEvent(host, {
      type: "event",
      event: "sessions.changed",
      payload: { ...active, reason, ...fields },
    });
  const settle = async () => {
    const load = getChatHistoryLoadState(host);
    if (load.phase === "in-flight") {
      await load.promise;
    }
  };
  const reads = () => requestCalls(host.request, "chat.history");
  return { host, deliver, change, settle, reads, savedHistory };
}

async function acknowledged(ack: Record<string, unknown> = {}, subscribedLeaf?: string | null) {
  const chat = await live(sessionKey, {
    activeLeafEntryId: subscribedLeaf === undefined ? "prior" : subscribedLeaf,
  });
  const { host } = chat;
  if (subscribedLeaf !== undefined) {
    host.chatSessionMessageSubscription = { key: sessionKey };
    host.chatSessionMessageSubscriptionRequestedKey = sessionKey;
  }
  vi.stubGlobal("crypto", { randomUUID: vi.fn(() => "next").mockReturnValueOnce(runId) });
  host.request.mockResolvedValueOnce({ runId, status: "started", messageSeq: 2, ...ack });
  await handleSendChat(Object.assign(host, { chatRunId: null, chatStream: null }), user.content);
  expect(host.chatRunId).toBe(runId);
  return chat;
}

type Chat = Awaited<ReturnType<typeof live>>;
const reconnect = ({ host }: Chat) => host.connectionEpoch++;
const move = ({ host }: Chat) => Object.assign(host, { chatDisplayedLeafEntryId: "elsewhere" });
const settlement = "agent.input.settled";
const settleOther = ({ change }: Chat) => change(settlement, { runId: "x", clientRunId: "x" });

it.each([
  { name: "wrong sequence", ack: { messageSeq: 4 } },
  { name: "no sequence", ack: { messageSeq: undefined } },
  { name: "missing run ID", ack: { runId: undefined } },
  { name: "other run", event: { activeRunIds: ["other"] } },
  { name: "other session", event: { sessionId: "other" } },
  { name: "new epoch", before: reconnect },
  { name: "changed leaf", before: move },
  { name: "pending input", before: ({ host }: Chat) => applyChatPendingInputs(host, page) },
])("refreshes history when a start after acknowledgment has $name", async (scenario) => {
  const chat = await acknowledged(scenario.ack);
  scenario.before?.(chat);
  chat.change("agent.run.started", scenario.event);
  await chat.settle();
  expect(chat.reads()).toHaveLength(1);
});

const siblingRow = { ...user, __openclaw: { id: "sibling", seq: 2 } };
const descendant = { id: "descendant", seq: 3 };
const unproven = [seed, user, { ...seed, __openclaw: descendant }];
const child = [seed, user, { ...seed, __openclaw: { ...descendant, runId } }];
const resultRow = { role: "toolResult", toolName: "read", toolCallId: "call", content: "Done" };
const tool = [seed, user, { ...resultRow, __openclaw: { ...descendant, runId } }];
const silent = { idle: runId, receipt: { silentReplyRunId: runId }, reads: 1, send: "quiet" };
const concurrent = { concurrent: true, before: settleOther, reads: 2, send: "input" };
const replace = ({ host }: Chat) => Object.assign(host, { chatRunId: "replacement" });
const remote = ({ change }: Chat) => change("branch-switch");
const reject = (message: string) => new GatewayRequestError({ code: "UNAVAILABLE", message });
const busy = reject("Branch switch is unavailable while the agent is working.");
const lost = new Timeout({ method: "sessions.branches.switch", requestSent: true, timeoutMs: 1 });
it.each([
  { name: "confirmed prompt", reads: 1, send: "input" },
  { name: "sibling branch", reads: 1, rows: [seed, siblingRow] },
  { name: "unproven descendant", reads: 1, rows: unproven },
  { name: "same-run descendant", reads: 1, rows: child, send: "descendant" },
  { name: "completed run", idle: runId, reads: 1, rows: child, send: "descendant" },
  { name: "silent completion", ...silent },
  { name: "silent completion after tool", ...silent, rows: tool },
  { name: "no silent receipt", idle: runId, reads: 1 },
  { name: "different completed run", idle: "other", reads: 1, rows: child },
  { name: "same-run tool result", reads: 1, rows: tool, send: "descendant" },
  { name: "branch switch", reads: 2, target: "selected" },
  { name: "refused switch", failure: busy, reads: 1, send: "input" },
  { name: "already switching", from: sessionKey, reads: 1, send: "input" },
  { name: "late timeout in another chat", from: "agent:main:other", reads: 1, send: "input" },
  { name: "refusal after remote switch", failure: busy, reads: 2, before: remote, rows: child },
  { name: "uncertain switch", failure: reject("Storage unavailable"), reads: 1 },
  { name: "switch timeout", failure: lost, reads: 1 },
  { name: "completed branch switch", reads: 2, target: "descendant", rows: child },
  { name: "remote branch switch", reads: 2, rows: child, before: remote },
  { name: "replacement run", reads: 1, ids: ["replacement"], before: replace },
  { name: "reported replacement run", reads: 1, ids: ["replacement"] },
  { name: "empty active IDs", reads: 1, ids: [] },
  { name: "multiple active IDs", reads: 1, ids: [runId, "other"] },
  { name: "failed refresh", reads: 1 },
  { name: "prior failed refresh", reads: 2, send: "input" },
  { name: "unrelated invalidation", reads: 2, send: "input", before: settleOther },
  { name: "connection changed", reads: 1, before: reconnect, send: "input" },
  { name: "replacement after reconnect", reads: 1, before: reconnect, ids: ["other"] },
  { name: "concurrent settlement: complete run IDs", ...concurrent },
  { name: "concurrent settlement: missing run IDs", ...concurrent, ids: undefined },
  { name: "settings: unchanged", settings: [], reads: 1, send: "input" },
  { name: "settings: unrelated refresh", settings: [settlement], reads: 2, send: "input" },
  { name: "settings: branch switch", settings: ["branch-switch"], reads: 2 },
])("checks an interrupt before its saved echo: $name", async (scenario) => {
  const chat = await acknowledged();
  const { host, change, settle, reads, savedHistory: base } = chat;
  const { name, target, settings, from, send, idle, rows = base.messages, receipt } = scenario;
  const unavailable = new Error("History unavailable");
  const history = Promise.withResolvers<unknown>();
  const branch = Promise.withResolvers<object>();
  const rpc: Record<string, unknown> = {
    "chat.history": history.promise,
    "sessions.branches.switch": branch.promise,
    "sessions.list": sessionsResult([]),
  };
  host.request.mockImplementation(async (key) => rpc[key] ?? { runId: "next", status: "started" });
  const sends = () => requestCalls(host.request, "chat.send").map(([, params]) => params);
  change("agent.run.started");
  if (!("concurrent" in scenario) && !settings) {
    expect(reads()).toHaveLength(0);
    await settle();
    expect(reads()).toHaveLength(0);
  }
  if (name === "prior failed refresh") {
    host.request.mockRejectedValueOnce(unavailable);
    await loadChatHistory(host, { deferBranches: true });
    expect(getChatHistoryLoadState(host).phase).toBe("failed");
  }
  host.sessionKey = from ?? sessionKey;
  const pending = from && switchChatHistoryBranch(host, "selected");
  host.sessionKey = sessionKey;
  const sending = handleSendChat(host, "Change trains", { followUpMode: "interrupt" });
  await vi.dynamicImportSettled();
  if (pending) {
    expect([sends().length, reads().length]).toEqual([1, from === sessionKey ? 0 : 1]);
    branch.reject(from === sessionKey ? busy : lost);
    expect(await pending).toBe(false);
    await vi.dynamicImportSettled();
  }
  expect([sends().length, reads().length]).toEqual([1, name === "prior failed refresh" ? 2 : 1]);
  scenario.before?.(chat);
  if (scenario.failure) {
    host.request.mockRejectedValueOnce(scenario.failure);
    expect(await switchChatHistoryBranch(host, "selected")).toBe(false);
    expect(requestCalls(host.request, "sessions.branches.switch")).toHaveLength(1);
  }
  const switching = target && switchChatHistoryBranch(host, target);
  if (target === "descendant") {
    branch.resolve({});
    await vi.dynamicImportSettled();
    expect(reads()).toHaveLength(2);
  }
  const activeRunIds = "ids" in scenario ? scenario.ids : [runId];
  const activeLeafEntryId = receipt ? "quiet" : rows.at(-1)?.["__openclaw"].id;
  const done = idle && { hasActiveRun: false, activeRunIds: [], status: "done", lastRunId: idle };
  const sessionInfo = { ...base.sessionInfo, activeRunIds, activeLeafEntryId, ...done, ...receipt };
  const result = { ...base, sessionInfo, messages: rows };
  history.resolve(name === "failed refresh" ? Promise.reject(unavailable) : result);
  if (settings) {
    const patch = Promise.withResolvers<Awaited<ReturnType<typeof host.sessions.patch>>>();
    vi.spyOn(host.sessions, "patch").mockReturnValue(patch.promise);
    const updating = patchChatSessionSettings(host, sessionKey, { model: "openai/example" });
    await vi.dynamicImportSettled();
    expect(host.chatQueue[0]?.sendState).toBe("waiting-model");
    settings.forEach((event) => change(event));
    patch.resolve({ ok: true, path: "", key: sessionKey, entry: { sessionId } });
    await updating;
  }
  if (target === "selected") {
    await vi.dynamicImportSettled();
    expect(sends()).toHaveLength(1);
    sessionInfo.activeLeafEntryId = target;
    branch.resolve({});
  }
  await sending;
  if (switching) {
    expect([await switching, host.chatDisplayedLeafEntryId]).toEqual([true, target]);
  }
  if (name === "failed refresh") {
    expect(host.chatQueue[0]?.sendState).toBe("failed");
    expect(host.chatQueue[0]?.sendError).toContain("History unavailable");
    await flushChatQueueForEvent(host);
  }
  expect(reads()).toHaveLength(scenario.reads);
  if (scenario.before === reconnect) {
    const [row] = listStoredChatOutboxes(host).flatMap((outbox) => outbox.queue);
    expect([sends().length, row?.sendError]).toEqual([1, undefined]);
    expect(row).toMatchObject({ sendState: "waiting-idle", sendAttempts: 0, sendRunId: "next" });
    host.chatRunId = null;
    await loadChatHistory(host, { fresh: true, deferBranches: true });
    await flushChatQueueForEvent(host);
    expect(reads()).toHaveLength(2);
  }
  const followUp = { expectedLeafEntryId: send, ...(idle ? {} : { queueMode: "interrupt" }) };
  expect(sends()).toMatchObject([{ message: user.content }, ...(send ? [followUp] : [])]);
  if (idle && send) {
    expect(sends()[1]).not.toHaveProperty("queueMode");
  }
});

it.each([
  { name: "still pending", leaf: "prior", send: true },
  { name: "empty chat", leaf: null, send: true },
  { name: "another input", leaf: "prior", other: true },
  { name: "cancelled", leaf: "prior", cancelled: true },
  { name: "cancelled after listing", leaf: "prior", stopped: runId },
  { name: "another cancellation", leaf: "prior", stopped: "other", send: true },
  { name: "already consumed", leaf: "prior", consumed: true },
  { name: "pending on reconnect", leaf: null, restore: true, send: true },
  { name: "cancelled on reconnect", leaf: null, restore: true, stopped: runId },
  { name: "refreshed pending page", leaf: null, refresh: true, send: true },
  { name: "cancelled on refresh", leaf: null, refresh: true, stopped: runId },
  { name: "consumed on refresh", leaf: null, refresh: true, consumed: true },
  { name: "moved", leaf: "prior", moved: true },
  { name: "replaced", leaf: "prior", replaced: true },
])("checks pending history before interrupting a staged send: $name", async (scenario) => {
  const { leaf, other, cancelled, moved, replaced, send, stopped, consumed, restore, refresh } =
    scenario;
  const { host, change, reads, savedHistory } = await acknowledged({ messageSeq: undefined }, leaf);
  change("send");
  expect(reads()).toHaveLength(0);
  const staged = {
    ...input,
    message: { ...input.message, content: user.content },
    state: cancelled ? "cancelled" : "queued",
    runId: other ? "other" : runId,
  };
  const receipt = consumed
    ? { runId, state: "consumed", consumedByEventId: "input" }
    : { runId, state: "pending", ...(cancelled || stopped === runId ? { cancelled: true } : {}) };
  const snapshot = {
    kind: "delta",
    messages: [],
    deltaCursor: "from-start",
    sessionInfo: {
      ...savedHistory.sessionInfo,
      activeRunIds: [replaced ? "next" : runId],
      activeLeafEntryId: moved ? "moved" : leaf,
    },
    pendingInputs: { items: [staged], total: 1, queuedCount: 0 },
    inputReceipts: other
      ? []
      : [
          receipt,
          ...(stopped && stopped !== runId
            ? [{ runId: stopped, state: "pending", cancelled: true }]
            : []),
        ],
  };
  const first = Promise.withResolvers<unknown>();
  host.request
    .mockResolvedValueOnce(first.promise)
    .mockResolvedValue({ runId: "next", status: "started" });
  const sending = handleSendChat(host, "Change trains", { followUpMode: "interrupt" });
  await vi.dynamicImportSettled();
  if (restore || refresh) {
    host.connectionEpoch++;
  }
  first.resolve(snapshot);
  await sending;
  expect(reads()).toMatchObject([
    [
      "chat.history",
      { cursor: "from-start", inputRunIds: expect.arrayContaining([runId]) },
      expect.anything(),
    ],
  ]);
  if (restore || refresh) {
    const [row] = listStoredChatOutboxes(host).flatMap((outbox) => outbox.queue);
    expect(row).toMatchObject({ sendAttempts: 0, interruptPrompt: { runId, leaf } });
    expect(requestCalls(host.request, "chat.send")).toHaveLength(1);
    const restored = makeChatPageHost({
      sessionKey,
      currentSessionId: sessionId,
      client: host.client,
      sessions: host.sessions,
      requestHandlers: {},
    });
    expect(restored.chatQueue).toHaveLength(0);
    const { kind: _kind, ...latest } = snapshot;
    const full = { ...latest, sessionId };
    host.request.mockResolvedValueOnce(
      refresh ? { ...full, inputReceipts: [{ runId, state: "pending" }] } : full,
    );
    await loadChatHistory(restored, { fresh: true, deferBranches: true });
    const requested = { inputRunIds: expect.arrayContaining([runId]) };
    expect(reads()[1]?.[1]).toMatchObject(requested);
    if (refresh) {
      chatOutboxOwner(restored).syncHost(restored, { notify: false });
      host.request.mockResolvedValueOnce(full);
      await loadChatPendingInputs(restored);
      expect(reads()[2]?.[1]).toMatchObject({ ...requested, limit: 20 });
    }
    await flushChatQueueForEvent(restored);
    expect(reads()).toHaveLength(refresh ? 3 : 2);
  }
  const followUp = { message: "Change trains", expectedLeafEntryId: leaf, queueMode: "interrupt" };
  const sends = requestCalls(host.request, "chat.send").map(([, params]) => params);
  expect(sends).toMatchObject([{ message: user.content }, ...(send ? [followUp] : [])]);
});

const phases = [
  "committed",
  "idle",
  "add",
  "idless",
  "cleanup",
  "read",
  "redirect",
  "retry",
  "edited",
];
it.each(phases)("echo: %s", async (phase) => {
  const review = phase === "retry" || phase === "edited";
  const storage = (review || phase === "cleanup" || phase === "read") && sessionStorage;
  const { host: ui, ...chat } = await live(sessionKey, { activeLeafEntryId: "prior" });
  vi.stubGlobal("crypto", { randomUUID: vi.fn(() => "next").mockReturnValueOnce(runId) });
  useFakeClock();
  ui.request.mockImplementationOnce(() => {
    chat.deliver();
    vi.stubGlobal("sessionStorage", phase === "read" ? undefined : sessionStorage);
    const timeout = { method: "chat.send", timeoutMs: 30_000, requestSent: true };
    return storage ? Promise.reject(new Timeout(timeout)) : { runId, status: "started" };
  });
  await handleSendChat(Object.assign(ui, { chatRunId: null, chatStream: null }), user.content);
  expect(ui.chatDisplayedLeafEntryId).toBe("input");
  if (storage) {
    vi.stubGlobal("sessionStorage", storage);
    if (phase === "cleanup" || review) {
      vi.spyOn(storage, "removeItem").mockThrowOnce(new Error("Storage blocked"));
      await vi.advanceTimersByTimeAsync(500);
      expect([ui.chatError, ui.chatQueue[0]?.sendRunId]).toEqual([cleanupError(), runId]);
    }
    if (review) {
      const { id } = ui.chatQueue[0]!;
      const row = {
        key: sessionKey,
        kind: "direct" as const,
        agentId: "main",
        sessionId,
        updatedAt: 20,
      };
      const providerReview = {
        id: "review",
        runId,
        explanation: "Confirm the next step.",
        continuationMessage: "Continue.",
        canContinue: true,
      };
      ui.sessionsResult = sessionsResult([{ ...row, providerReview }], 20);
      expect(holdProviderReviewQueuedInputs(ui)).toBe(true);
      await retryQueuedChatMessage(ui, id, { source: "user" });
      expect(ui.chatQueue).toMatchObject([{ id, sendState: "held", sendRunId: runId }]);
      ui.sessionsResult = sessionsResult([{ ...row, updatedAt: 21 }], 21);
      if (phase === "edited") {
        updateQueuedMessage(ui, id, (item) => ({ ...item, text: "Another train?" }));
      }
      await retryQueuedChatMessage(ui, id, { source: "user" });
      const stored = listStoredChatOutboxes(ui).flatMap((outbox) => outbox.queue);
      const expected = phase === "edited" ? [{ id, text: "Another train?" }] : [];
      expect(requestCalls(ui.request, "chat.send")).toHaveLength(1);
      expect([ui.chatQueue, stored]).toMatchObject([expected, expected]);
      if (phase === "retry") {
        ui.request.mockResolvedValueOnce({ status: "started", runId: "next", messageSeq: 4 });
        await handleSendChat(ui, "From which platform?");
        const sends = requestCalls(ui.request, "chat.send").map(([, params]) => params);
        expect(sends).toMatchObject([
          { message: user.content },
          { message: "From which platform?" },
        ]);
      }
      return;
    }
    chat.change("mailbox");
    await vi.dynamicImportSettled();
    return expect([requestCalls(ui.request, "chat.send").length, ui.chatQueue]).toEqual([1, []]);
  }
  chat.change("agent.run.started");
  const message = { role: "assistant", content: "In ten minutes." };
  const answer = { ...message, stopReason: "stop", __openclaw: { id: "answer", seq: 3, runId } };
  chat.deliver(answer, { runId, messageId: "answer", messageSeq: 3 });
  expect.soft(chat.reads()).toHaveLength(0);
  const session = { status: "done", hasActiveRun: false, activeRunIds: [], lastRunId: runId };
  const sessionInfo = { key: sessionKey, sessionId, activeLeafEntryId: "tip", ...session };
  const row = { sessionId, sessionInfo, messages: [seed, user, answer], deltaCursor: "saved" };
  const io = Promise.withResolvers<typeof row>();
  ui.request.mockClear().mockReturnValue(io.promise);
  const payload = { sessionKey, runId, state: "final", message };
  handlePageGatewayEvent(ui, { type: "event", event: "chat", payload });
  if (phase === "redirect") {
    ui.request.mockResolvedValueOnce({ status: "started", runId: "next" });
    await handleSendChat(ui, "/redirect Take the bus").then(() => io.resolve(row));
    await vi.advanceTimersByTimeAsync(64).then(chat.settle);
    return expect([ui.chatRunId, chat.reads().length]).toEqual(["next", 1]);
  }
  chat.change("agent.input.settled", { ...session, session, clientRunId: runId });
  const change = phase === "idless" ? "agent.input.settled" : "agent.input.queued";
  chat.change(phase === "idle" ? "mailbox" : change, { ...session, session });
  await vi.advanceTimersByTimeAsync(phase === "committed" ? 64 : 60064).then(() => io.resolve(row));
  await chat.settle();
  const want = ["add", "idless"].includes(phase) ? { phase: "failed", retryable: true } : { phase };
  expect([chat.reads().length, getChatHistoryLoadState(ui)]).toMatchObject([1, want]);
  if (phase !== "committed") {
    return expect(ui.chatMessages.at(-1)).toMatchObject(message);
  }
  expect([ui.chatDisplayedLeafEntryId, ui.chatMessages]).toEqual(["tip", [seed, user, answer]]);
  const correction = { ...answer, content: "In five minutes." };
  ui.request.mockReset().mockResolvedValueOnce({ ...row, messages: [seed, user, correction] });
  chat.deliver(correction, { runId, messageId: "answer", messageSeq: 3, session });
  await chat.settle();
  expect([chat.reads().length, ui.chatMessages.at(-1)]).toEqual([1, correction]);
  await handleSendChat(ui, "From which platform?");
  const sends = requestCalls(ui.request, "chat.send").map(([, params]) => params);
  expect(sends).toMatchObject([{ sessionId, expectedLeafEntryId: "tip" }]);
});
it("folds only the selected Matrix thread's echo when stored keys coincide", async () => {
  const selected = "agent:main:matrix:direct:@alice:example.org:thread:$Ab";
  const sibling = { sessionKey: selected.toLowerCase() };
  const { host, deliver, change, settle, reads } = await live(selected);
  deliver(user, sibling);
  change("agent.run.started", sibling);
  await settle();
  expect(host.chatMessages).toEqual([seed]);
  expect(host.chatDisplayedLeafEntryId).toBe("start");
  expect(reads()).toHaveLength(0);

  deliver();
  change("agent.run.started");
  await settle();
  expect(host.chatMessages).toMatchObject([seed, user]);
  expect(host.chatDisplayedLeafEntryId).toBe("input");
  expect(host.chatHistoryCursor?.cursor).toBe("from-start");
  expect(reads()).toHaveLength(0);
});

it("folds the local echo, same-run start and repeated echo into terminal catch-up", async () => {
  const { host, deliver, change, settle, reads } = await live();
  deliver();
  await settle();
  change("agent.run.started");
  await settle();
  deliver();
  await settle();
  expect(reads()).toHaveLength(0);
  expect(host.chatRunId).toBe(runId);
  expect(host.chatMessages).toHaveLength(2);
  expect(host.chatMessages.at(-1)).toMatchObject(user);
  expect(host.chatHistoryCursor?.cursor).toBe("from-start");
  handlePageGatewayEvent(host, {
    type: "event",
    event: "chat",
    payload: {
      sessionKey,
      runId,
      state: "delta",
      seq: 1,
      deltaText: "The train",
      message: { role: "assistant", content: "The train" },
    },
  });
  expect(host.chatStream).toContain("The train");
  expect(reads()).toHaveLength(0);
  const answer = {
    role: "assistant",
    content: "The train leaves now.",
    __openclaw: { id: "answer", seq: 3, runId },
  };
  host.request.mockResolvedValue({
    sessionId,
    messages: [seed, user, answer],
    sessionInfo: {
      key: sessionKey,
      sessionId,
      kind: "direct",
      activeLeafEntryId: "answer",
      hasActiveRun: false,
      lastRunId: runId,
    },
    deltaCursor: "through-answer",
  });
  handlePageGatewayEvent(host, {
    type: "event",
    event: "chat",
    payload: { sessionKey, runId, state: "final", message: answer },
  });
  await settle();
  expect(reads()).toHaveLength(1);
  expect(reads()[0]?.[1]).toMatchObject({ cursor: "from-start" });
  expect(host.chatMessages).toMatchObject([seed, user, answer]);
  expect(host.chatRunId).toBeNull();
});

it.each([
  "cursor",
  "epoch",
  "branch",
  "pending",
  "queue",
  "other-run",
  "other-session",
  "gap",
  "steer",
  "idless",
  "unconfirmed",
])("reads fresh history for %s instead of trusting a similar user row", async (variant) => {
  const { host, deliver, reads, settle } = await live();
  const fields: Record<string, unknown> = {};
  const meta: Record<string, unknown> = { ...user["__openclaw"] };
  switch (variant) {
    case "cursor":
      setChatHistoryCursor(host, undefined);
      break;
    case "epoch":
      host.connectionEpoch++;
      break;
    case "branch":
      host.chatDisplayedLeafEntryId = "other-branch";
      break;
    case "pending":
      applyChatPendingInputs(host, page);
      break;
    case "queue":
      host.chatQueue = [
        { id: "held", text: "Another input", createdAt: 2, sendRunId: "next", sendAttempts: 1 },
      ];
      break;
    case "other-run":
      meta.idempotencyKey = "other:user";
      break;
    case "other-session":
      fields.sessionId = "replaced";
      break;
    case "gap":
      meta.seq = 5;
      fields.messageSeq = 5;
      break;
    case "steer":
      meta.steerTargetRunId = "prior";
      break;
    case "idless":
      delete meta.id;
      delete meta.idempotencyKey;
      fields.messageId = undefined;
      break;
    case "unconfirmed":
      fields.activeRunIds = undefined;
      break;
  }
  deliver({ ...user, __openclaw: meta }, fields);
  await settle();
  expect(reads()).toHaveLength(1);
});

it.each([
  "send",
  "agent.input.queued",
  "agent.input.steering",
  "agent.input.settled",
  "agent.input.queue-status",
  "reset",
  "branch-switch",
])("does not absorb a %s invalidation", async (reason) => {
  const { deliver, change, settle, reads } = await live();
  deliver();
  await settle();
  const prior = reads().length;
  change(reason);
  await settle();
  expect(reads()).toHaveLength(prior + 1);
});

it("does not absorb a run start without a matching projected message", async () => {
  const { change, settle, reads } = await live();
  change("agent.run.started");
  await settle();
  expect(reads()).toHaveLength(1);
});

it("targets the projected input rather than its shared parent when interrupting", async () => {
  const { host, deliver, settle, reads } = await live();
  deliver();
  await settle();
  expect(reads()).toHaveLength(0);
  expect(host.chatHistoryCursor?.cursor).toBe("from-start");
  host.request.mockResolvedValue({ status: "started" });
  host.chatMessage = "Book that train.";
  await handleSendChat(host, undefined, { followUpMode: "interrupt" });
  const sends = requestCalls(host.request, "chat.send");
  expect(sends, host.chatError ?? undefined).toHaveLength(1);
  expect(sends[0]?.[1]).toMatchObject({
    sessionId,
    expectedLeafEntryId: "input",
    queueMode: "interrupt",
  });
});
