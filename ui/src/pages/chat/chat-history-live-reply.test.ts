/* @vitest-environment jsdom */
import { asOptionalRecord } from "@openclaw/normalization-core/record-coerce";
import { assert, expect, it, onTestFinished, vi } from "vitest";
import { startConnect, useSocketHarness } from "../../api/gateway-handshake.test-support.ts";
import * as setup from "../../lib/sessions/session-capability.test-support.ts";
import { parseControlUiMockRequestFrame } from "../../test-helpers/control-ui-mock-wire.ts";
import * as frames from "../../test-helpers/gateway-frames.test-support.ts";
import { syncSelectedSessionMessageSubscription } from "./chat-history-subscription.ts";
import { loadChatHistory } from "./chat-history.ts";
import { makeChatPageHost, sessionId, sessionKey } from "./chat-pending-inputs.test-support.ts";
import { checkQuietRunHistory } from "./chat-quiet-run.runtime.ts";
import { handleSendChat } from "./chat-send-submit.ts";
import { handlePageGatewayEvent } from "./chat-state-events.test-support.ts";
import { useChatSendBrowserFixture } from "./outbox-browser.test-support.ts";

useChatSendBrowserFixture();
const createClient = useSocketHarness();
const target = { sessionKey, currentSessionId: sessionId, requestHandlers: {} };
const row = { key: sessionKey, sessionId, kind: "direct", hasActiveRun: false };
const earlier = { role: "assistant", content: "Earlier", __openclaw: { id: "prior", seq: 1 } };
const orders = ["prompt first", "start first", "stalled status", "missing final"];
const scenarios = [
  ...orders,
  "pre-ack",
  "post-ack",
  "late echo",
  "late echo, stalled status",
  "late echo, normal probe",
];
const methods = ["health.ping", "chat.send", "chat.history", "sessions.describe"];

it.each(scenarios)("keeps live Chat connected after acknowledgment: %s", async (order) => {
  vi.stubGlobal("window", document.defaultView);
  vi.spyOn(document, "visibilityState", "get").mockReturnValue("visible");
  const client = createClient({ url: "ws://example.test", clientName: "openclaw-control-ui" });
  const { ws, connectFrame } = await startConnect(client);
  const reply = (id: string, data: unknown) => ws.emitMessage(frames.gatewaySuccessFrame(id, data));
  const emit = (key: string, data: unknown) => ws.emitMessage(frames.gatewayEventFrame(key, data));
  reply(connectFrame.id, {
    type: "hello-ok",
    protocol: 4,
    auth: { role: "operator", scopes: ["operator.read", "operator.write"], recoveryScope: "test" },
    features: { methods: [...methods, "sessions.messages.subscribe"] },
    policy: { tickIntervalMs: 30_000 },
  });
  await vi.advanceTimersByTimeAsync(0);
  const sessions = setup.createTestSessionCapability(setup.createGatewayHarness(client).gateway);
  const host = makeChatPageHost({ ...target, client, sessions });
  client.addEventListener((event) => handlePageGatewayEvent(host, event));
  const pendingInputs = { items: [], total: 0, queuedCount: 0 };
  const seed = { sessionId, messages: [earlier], deltaCursor: "first", pendingInputs };
  let history: unknown = { ...seed, sessionInfo: { ...row, activeLeafEntryId: "branch" } };
  let status: unknown;
  const normal = order === "late echo, normal probe";
  let pendingDescribe: string | undefined;
  const sent = Promise.withResolvers<string>();
  const sends: unknown[] = [];
  const [reads, probes]: [number[], number[]] = [[], []];
  const timings: Record<string, number[]> = { "chat.history": reads, "sessions.describe": probes };
  vi.spyOn(ws, "send").mockImplementation((data) => {
    const { id, method, params } = parseControlUiMockRequestFrame(data) ?? {};
    assert(typeof id === "string" && typeof method === "string");
    timings[method]?.push(performance.now());
    const result =
      method === "chat.history"
        ? history
        : method === "sessions.describe"
          ? status
          : { key: sessionKey };
    if (method === "sessions.describe" && normal) {
      pendingDescribe = id;
    } else if (method === "chat.send" && sends.push(params) === 1) {
      sent.resolve(id);
    } else if (result && method !== "health.ping") {
      queueMicrotask(() => reply(id, result));
    }
  });
  expect(await syncSelectedSessionMessageSubscription(host)).toBe(true);
  await loadChatHistory(host, { deferBranches: true });
  history = undefined;
  reads.length = 0;
  const sending = handleSendChat(host, "Where?");
  const requestId = await sent.promise;
  const runId = asOptionalRecord(sends[0])?.idempotencyKey;
  assert(typeof runId === "string");
  expect(sends[0]).toMatchObject({ expectedLeafEntryId: "branch" });
  const ticks = setInterval(() => emit("tick", {}), 3_500);
  onTestFinished(() => clearInterval(ticks));
  const live = { sessionKey, sessionId, hasActiveRun: true, activeRunIds: [runId] };
  const early = order === "pre-ack";
  const late = order === "post-ack";
  const lateEcho = order.startsWith("late echo");
  const staged = early || late;
  const change = (reason: string) => emit("sessions.changed", { ...live, reason });
  if (staged) {
    setTimeout(() => change("send"), early ? 20_925 : 17_675);
  }
  await vi.advanceTimersByTimeAsync(early ? 20_940 : late ? 17_592 : normal ? 0 : 7_000);
  reply(requestId, { status: "started", runId, ...(staged || lateEcho ? {} : { messageSeq: 2 }) });
  expect(await sending).toBe(true);
  const ack = performance.now();
  const at = (elapsed: number) => vi.advanceTimersByTimeAsync(ack + elapsed - performance.now());
  const sample = checkQuietRunHistory.bind(null, {}, host, sessions, () => true);
  const input = { id: "input", seq: 2, idempotencyKey: runId + ":user" };
  const user = { role: "user", content: "Where?", __openclaw: input };
  const statusOnly = order === "stalled status";
  const echo = () =>
    emit("session.message", { ...live, messageId: "input", messageSeq: 2, message: user });
  await at(normal ? 0 : 2_300).then(sample);
  if (!statusOnly && !late && !lateEcho) {
    const start = () => change("agent.run.started");
    const [first, second] = order === "start first" || early ? [start, echo] : [echo, start];
    await at(4_800).then(first);
    await at(4_810).then(second);
  }
  await at(normal ? 30_000 : 7_300);
  if (order === "late echo") {
    status = { session: { ...row, ...live, status: "running" } };
  }
  const checking = sample();
  if (statusOnly) {
    await at(8_300);
    void sessions.describe({ key: sessionKey }, { timeoutMs: 25_000 }).catch(() => {});
  }
  const message = { role: "assistant", content: "Here!" };
  const answer = { ...message, stopReason: "stop", __openclaw: { id: "reply", seq: 3, runId } };
  const messages = [earlier, user, answer];
  const sessionInfo = { ...row, activeLeafEntryId: "tip", status: "done", lastRunId: runId };
  const completed = { sessionId, messages, sessionInfo, deltaCursor: "done" };
  if (normal) {
    await at(33_000).then(echo);
    expect(host.chatDisplayedLeafEntryId).toBe("input");
    await at(35_000).then(sample);
    expect(probes).toEqual([ack + 30_000]);
    await at(50_000);
    assert(pendingDescribe);
    history = completed;
    reply(pendingDescribe, { session: sessionInfo });
    await checking;
    await vi.advanceTimersByTimeAsync(0);
    expect(ws.lastClose).toBeNull();
    expect({ reads, probes }).toEqual({ reads: [ack + 50_000], probes: [ack + 30_000] });
  } else if (lateEcho) {
    await at(25_000).then(echo);
    await at(27_300).then(sample);
    expect(host.chatDisplayedLeafEntryId).toBe("input");
    history = completed;
    status = { session: sessionInfo };
    await Promise.all([at(32_300), checking]);
    await sample();
    await vi.advanceTimersByTimeAsync(0);
    expect(ws.lastClose).toBeNull();
    expect({ reads, probes }).toEqual({
      reads: [ack + 32_300],
      probes: [ack + 7_300, ack + 32_300],
    });
  } else if (order === "missing final") {
    await at(37_299);
    expect({ reads, probes }).toEqual({ reads: [], probes: [ack + 7_300] });
    history = completed;
    await Promise.all([at(37_300), checking]);
    expect(reads).toEqual([ack + 37_300]);
  } else {
    await at(statusOnly || staged ? 10_000 : 32_700);
    emit("chat", { sessionKey, runId, state: "delta", message: { ...message, content: "Here" } });
    expect(host.chatStream).toBe("Here");
    if (late) {
      await at(35_900).then(echo);
    }
    await Promise.all([at(44_600), checking]);
    expect.soft(reads).toEqual([]);
    expect.soft(probes.map((time) => time - ack)).toEqual(statusOnly ? [7_300, 8_300] : [7_300]);
    emit("session.message", { ...live, runId, message: answer, messageId: "reply", messageSeq: 3 });
    history = completed;
    emit("chat", { sessionKey, runId, state: "final", message });
    await at(68_299);
    expect([ws.lastClose, reads.length]).toEqual([null, 1]);
  }
  expect([host.chatRunId, host.chatMessages]).toEqual([null, messages]);
  if (statusOnly) {
    await at(68_300);
    expect(ws.lastClose).toEqual({ code: 4000, reason: "gateway first reply timeout" });
  } else if (order !== "missing final" && !lateEcho) {
    await handleSendChat(host, "And tomorrow?");
    const next = { message: "And tomorrow?", expectedLeafEntryId: "tip" };
    expect(sends).toMatchObject([{ message: "Where?" }, next]);
  }
});
