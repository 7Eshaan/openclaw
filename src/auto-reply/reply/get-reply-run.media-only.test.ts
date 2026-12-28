import {
  executeQueuedFollowupTurnForTest,
  getFollowupTurnTestState,
  resetFollowupTurnTestState,
} from "./followup-turn-execution.test-support.js";
import "./get-reply-run.runtime-mocks.test-support.js";
import * as preparedQueue from "./get-reply-run-queue.js";

vi.mock("./get-reply-run-queue.js", { spy: true });
vi.mock("./reply-tool-authority.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./reply-tool-authority.js")>()),
  prepareReplyRunToolAuthority: () => ({
    fingerprint: async () => "isolated-channel-owner",
    release: () => {},
  }),
}));
import { expectDefined } from "@openclaw/normalization-core";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { formatMediaUnderstandingBody } from "../../../packages/media-understanding-common/src/format.js";
import * as runFixtures from "../../agents/admitted-run-context.test-support.js";
import { splitExtraSystemPrompt } from "../../agents/internal-runtime-context.js";
import { sessionManagerReleaseTranscript } from "../../agents/sessions/session-manager-core.js";
import { createCronTool } from "../../agents/tools/cron-tool.js";
import {
  getGatewayToolCallerIdentity,
  withGatewayToolCallerIdentity,
} from "../../agents/tools/gateway-caller-context.js";
import * as gatewayModule from "../../agents/tools/gateway.js";
import { clearRuntimeConfigSnapshot, setRuntimeConfigSnapshot } from "../../config/config.js";
import type { SessionEntry } from "../../config/sessions.js";
import { resolveSessionStorePathCore } from "../../config/sessions/paths.js";
import { usePendingInputRedeliveryFixture } from "../../config/sessions/session-accessor.pending-input-redelivery.test-support.js";
import { replaceSessionEntry } from "../../config/sessions/session-accessor.sqlite-entry.js";
import type { AgentRuntimeIdentity } from "../../gateway/agent-runtime-identity-token.js";
import {
  getCronManagementAuthority,
  getCronManagementChannelRequester,
  withCronManagementGrant,
} from "../../gateway/cron-creator-authority-grant.js";
import {
  claimAgentRunDelegatedAuthority,
  releaseAgentRunDelegatedAuthority,
} from "../../infra/agent-run-registry.js";
import {
  enqueueSystemEvent,
  peekSystemEventEntries,
  resetSystemEventsForTest,
} from "../../infra/system-events.js";
import { MESSAGE_TOOL_ONLY_DELIVERY_HINT } from "../../plugin-sdk/message-tool-delivery-hints.js";
import { createReplyOperation } from "../../sessions/session-controller.js";
import {
  beginSessionEffect,
  captureSessionTarget,
} from "../../sessions/session-controller.lifecycle.js";
import {
  holdSessionControllerSourceWithdrawal,
  reserveSessionControllerSource,
} from "../../sessions/session-controller.mailbox.js";
import * as sessionNativeRuntime from "../../sessions/session-controller.native-runtime.js";
import * as sessionQueries from "../../sessions/session-controller.queries.js";
import { testing as controllerTesting } from "../../sessions/session-controller.test-support.js";
import { prepareSessionParticipantInput } from "../../sessions/session-participant-input.js";
import type { PersistedUserTurnMessage } from "../../sessions/user-turn-input.types.js";
import { normalizeSessionDeliveryState } from "../../utils/delivery-context.shared.js";
import { hasControlCommand } from "../command-detection.js";
import { runReplyAgent } from "./agent-runner-run.js";
import { resolveAgentTurnAttachments } from "./agent-turn-attachments.js";
import {
  loadAgentRunnerRuntime,
  loadEmbeddedAgentRuntime,
  loadSessionUpdatesRuntime,
} from "./get-reply-run-helpers.js";
import { runPreparedReply } from "./get-reply-run.js";
import {
  bindOwnerIngress,
  createOwnerIngress,
} from "./get-reply-run.owner-ingress.test-support.js";
import { registerQueuedReplyRoutingCases } from "./get-reply-run.queued-routing.test-support.js";
import { registerPendingRequesterAuthorityCases } from "./get-reply-run.requester-authority.test-support.js";
import { registerSteeringIntentProducerCases } from "./get-reply-run.steering-intent.test-support.js";
import { registerSystemEventAdmissionCases } from "./get-reply-run.system-event-admission.test-support.js";
import {
  activatePreparedRun,
  baseParams,
  cleanupPreparedReplyFixtures,
  createInboundBody,
  jsonContext,
  createInboundUserContextMock,
  createInboundTurn,
  createPreparedReplyTurn as turn,
  createSessionBody,
  createSessionTurn,
  createProviderSurface,
  createTelegramGroupSession,
  ownerParams,
  nonReasoningModelState,
  preparedTarget,
  resetPreparedReplySessionStore,
} from "./get-reply-run.test-support.js";
import type { InternalGetReplyOptions } from "./get-reply.types.js";
import { buildSourceConversationContexts } from "./groups.js";
import { CURRENT_MESSAGE_MARKER } from "./history.js";
import {
  buildInboundMetaSystemPrompt,
  buildInboundUserContext,
  refreshQueuedThreadStarter,
  resolveInboundUserContextPromptJoiner,
} from "./inbound-meta.js";
import { prepareReplyConversation } from "./prompt-session-context.js";
import { enqueueFollowupRun, scheduleFollowupDrain } from "./queue.js";
import { resolveFollowupAuthorizationKey } from "./queue/delivery-context.js";
import { getExistingFollowupQueue, clearFollowupQueue } from "./queue/state.js";
import {
  resolveFollowupAbortSignal,
  type FollowupRun,
  type InternalFollowupRun,
  type QueuedGroupHistory,
  type QueuedSteeringContext,
} from "./queue/types.js";
import { bindReplySourceInput } from "./reply-source-binding.js";
import { drainFormattedSystemEvents } from "./session-system-events.js";
import {
  readSourceReplyDeliveryRuntime,
  type SourceReplyDeliveryRuntimeOptions,
} from "./source-reply-delivery-runtime.js";
import { buildChannelSourceTurnId } from "./source-turn-id.js";
import { withReplySystemEventContext } from "./system-event-session-key.js";

const mockInboundUserContext = createInboundUserContextMock(buildInboundUserContext);

vi.mock("../../agents/auth-profiles/session-override.js", () => ({
  resolveSessionAuthSelection: vi.fn().mockResolvedValue(undefined),
}));

vi.mock("../../agents/embedded-agent.runtime.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../agents/embedded-agent.runtime.js")>()),
  abortEmbeddedAgentRun: vi.fn().mockReturnValue(false),

  resolveActiveEmbeddedRunSessionIdBySessionFile: vi.fn().mockReturnValue(undefined),
}));

vi.mock("../../sessions/session-controller.native-runtime.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../sessions/session-controller.native-runtime.js")>()),
  waitForSessionRunEnd: vi.fn().mockResolvedValue(true),
}));

vi.mock("../../sessions/session-controller.queries.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../sessions/session-controller.queries.js")>()),
  isSessionRunActive: vi.fn().mockReturnValue(false),
  resolveActiveSessionRunId: vi.fn().mockReturnValue(undefined),
}));

vi.mock("../../agents/harness/hook-helpers.js", () => ({
  runAgentHarnessBeforeMessageWriteHook: vi.fn((params: { message: unknown }) => params.message),
}));

const envMockState = vi.hoisted(() => ({ fastTestRuntime: true }));

vi.mock("../../infra/env.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../infra/env.js")>()),
  isFastTestRuntimeEnv: () => envMockState.fastTestRuntime,
}));

vi.mock("../../plugins/provider-thinking.js", () => ({
  resolveEffectiveThinkingProfile: () => undefined,
}));

// mock-isolation: ingress cases provide config policy without loading active channel or subagent state.
vi.mock("../../agents/agent-tools.policy.js", () => ({
  resolveEffectiveToolPolicy: (params: {
    config?: { tools?: { allow?: string[]; deny?: string[] } };
  }) => ({
    globalPolicy: params.config?.tools
      ? { allow: params.config.tools.allow, deny: params.config.tools.deny }
      : undefined,
    globalProviderPolicy: undefined,
    agentPolicy: undefined,
    agentProviderPolicy: undefined,
    profile: undefined,
    providerProfile: undefined,
    profileAlsoAllow: undefined,
    providerProfileAlsoAllow: undefined,
  }),
  resolveGroupToolPolicy: () => undefined,
  resolveInheritedToolPolicyForSession: () => undefined,
  resolveSubagentToolPolicyForSession: () => undefined,
}));

vi.mock("../../agents/subagents/spawn/subagent-capabilities.js", () => ({
  isSubagentEnvelopeSession: vi.fn().mockReturnValue(false),
  resolveSubagentCapabilityStore: vi.fn().mockReturnValue(undefined),
}));

const resolveAgentHarnessDeliveryDefaultsMock = vi.hoisted(() =>
  vi.fn((_params: { provider: string; modelId?: string }) => ({})),
);
vi.mock("../../agents/harness/selection-decision.js", () => ({
  resolveAgentHarnessDeliveryDefaults: resolveAgentHarnessDeliveryDefaultsMock,
}));

vi.mock("../../agents/model-selection.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../agents/model-selection.js")>()),
  buildModelAliasIndex: vi.fn(() => ({ byAlias: new Map(), byKey: new Map() })),
  resolveDefaultModelForAgent: vi.fn(() => ({ provider: "anthropic", model: "claude-opus-4-1" })),
  resolveModelRefFromString: vi.fn(() => undefined),
}));

// mock-isolation: fixture runtime overrides must not discover installed host harnesses.
vi.mock("../../agents/session-runtime-compat.js", () => ({
  resolveSessionRuntimeOverrideForProvider: vi.fn(() => undefined),
}));

vi.mock("../../plugins/provider-policy-surface.js", () => ({
  resolveDirectBundledProviderPolicySurface: () => null,
  resolveTrustedExternalProviderPolicySurface: () => null,
}));

vi.mock("../../config/sessions/group.js", () => ({
  resolveGroupSessionKey: vi.fn().mockReturnValue(undefined),
}));

vi.mock("../../config/sessions/paths.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../config/sessions/paths.js")>();
  return {
    ...actual,
    resolveSessionFilePathCore: vi.fn().mockReturnValue("/tmp/session.jsonl"),
    resolveSessionFilePathOptions: vi.fn().mockReturnValue({}),
    resolveSessionStorePathCore: vi.fn().mockReturnValue("/tmp/session-store"),
  };
});

const loadSessionEntryMock = vi.hoisted(() => vi.fn());
vi.mock("../../gateway/session-sharing-preparation.js", async (importOriginal) => {
  const actual =
    await importOriginal<typeof import("../../gateway/session-sharing-preparation.js")>();
  return {
    ...actual,
    prepareSessionMutationFacts: async (params: { sessionKey: string; agentId: string }) => {
      let active = true;
      const target = {
        agentId: params.agentId,
        canonicalKey: params.sessionKey,
        storeKey: params.sessionKey,
        storeKeys: [params.sessionKey],
        storePath: "/synthetic/requester.sqlite",
      };
      return {
        storageTarget: target,
        bindCreation: vi.fn(),
        readCurrent: () => {
          if (!active) {
            throw new Error("Requester session facts retired");
          }
          const entry = loadSessionEntryMock();
          return { target: entry ? { ...target, entry } : null, membership: new Set() };
        },
        release: () => {
          active = false;
        },
      };
    },
  };
});
const updateAmbientTranscriptWatermarkMock = vi.hoisted(() => vi.fn().mockResolvedValue(null));

vi.mock("../../config/sessions/session-accessor.js", () => ({
  listSessionEntriesCore: vi.fn().mockReturnValue([]),
  loadSessionEntry: loadSessionEntryMock,
  loadSessionEntryReadOnly: loadSessionEntryMock,
  patchSessionEntryCore: vi.fn(),
  persistSessionTranscriptTurn: vi.fn(),
}));

vi.mock("../../config/sessions/session-entry-read-runtime.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../config/sessions/session-entry-read-runtime.js")>()),
  readSessionEntryInWorker: async (...args: unknown[]) => loadSessionEntryMock(...args),
}));

vi.mock("../../config/sessions/ambient-transcript-watermark.js", () => ({
  updateAmbientTranscriptWatermark: updateAmbientTranscriptWatermarkMock,
}));

vi.mock("../../globals.js", () => ({
  logVerbose: vi.fn(),
}));

vi.mock("../../process/command-queue.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../process/command-queue.js")>()),
  getQueueSize: vi.fn().mockReturnValue(0),
}));

vi.mock(import("../../routing/session-key.js"), async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../routing/session-key.js")>();
  return {
    ...actual,
    normalizeMainKey: () => "main",
    normalizeAgentId: vi.fn((id: string | undefined | null) => id ?? "default"),
  };
});

vi.mock("../../utils/provider-utils.js", () => ({
  isReasoningTagProvider: vi.fn().mockReturnValue(false),
}));

vi.mock("../command-detection.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../command-detection.js")>()),
  hasControlCommand: vi.fn().mockReturnValue(false),
}));

vi.mock("./agent-turn-attachments.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./agent-turn-attachments.js")>()),
  resolveAgentTurnAttachments: vi.fn(async () => ({ attachments: [], recentHistoryImages: [] })),
}));

function resolveSecondAttachment() {
  vi.mocked(resolveAgentTurnAttachments).mockResolvedValueOnce({
    attachments: [{ data: "c3ludGhldGlj", mediaType: "image/png" }],
    attachmentIndexes: [1],
    recentHistoryImages: [],
  });
}

vi.mock("./get-reply-fast-path.js", () => ({
  shouldUseReplyFastTestRuntime: vi.fn().mockReturnValue(false),
}));

function conversationModes(automatic = "", message_tool_only = automatic) {
  return {
    sourceConversationContextByMode: { automatic, message_tool_only },
    assessedConversationContextByMode: undefined,
  };
}

vi.mock("./groups.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./groups.js")>()),
  buildSourceConversationContexts: vi.fn(),
}));

vi.mock("./inbound-meta.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./inbound-meta.js")>()),
  buildInboundMetaSystemPrompt: vi.fn().mockReturnValue(""),
  buildInboundUserContext: vi.fn().mockReturnValue({ text: "", hasHistory: false }),
  formatActiveGoalContext: vi.fn().mockReturnValue(undefined),
  refreshActiveGoalContext: (context: unknown) => context,
  resolveInboundUserContextPromptJoiner: vi.fn().mockReturnValue(undefined),
}));

vi.mock("./queue/settings-runtime.js", () => ({
  resolveQueueSettings: vi.fn().mockReturnValue({ mode: "steer" }),
}));

vi.mock("./session-system-events.js", () => ({
  drainFormattedSystemEvents: vi.fn().mockResolvedValue(undefined),
}));

// mock-isolation: reply orchestration uses fixture model overrides without opening host session stores.
vi.mock("../../sessions/stored-model-overrides.js", () => {
  return {
    resolveStoredModelOverride: vi.fn(() => null),
    resolveStoredModelOverrideAsync: async () => null,
  };
});

vi.mock("./session-reset-prompt.js", () => ({
  resolveBareResetBootstrapFileAccess: vi.fn().mockReturnValue(false),
  resolveBareSessionResetPromptState: vi.fn().mockResolvedValue({
    bootstrapMode: "none",
    prompt: "A new session was started via /new or /reset.",
    shouldPrependStartupContext: true,
  }),
}));

vi.mock("./typing-mode.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./typing-mode.js")>()),
  resolveTypingMode: vi.fn().mockReturnValue("off"),
}));

const ROOM_EVENT_MESSAGE_TOOL_DIRECTIVE =
  "Treat this message as observed room activity, not a request. You were not explicitly tagged or mentioned in this room event. Default: stay silent. Only respond if you have something useful, substantial, or important to add. A previous mention or reply is not an invitation to keep talking. To respond visibly, use message(action=send); your final text here stays private either way.";

type ReplyRunParams = Parameters<typeof runPreparedReply>[0];

async function embeddedRuntime() {
  return vi.mocked(await import("../../agents/embedded-agent.runtime.js"));
}

async function useQueueMode(mode: "steer" | "collect" | "interrupt" | "followup") {
  const { resolveQueueSettings } = await import("./queue/settings-runtime.js");
  vi.mocked(resolveQueueSettings).mockReturnValueOnce({ mode });
}

function createOperation(
  sessionId: string,
  overrides: Partial<Parameters<typeof createReplyOperation>[0]> = {},
) {
  return createReplyOperation({
    sessionId,
    sessionKey: "session-key",
    resetTriggered: false,
    ...overrides,
  });
}

async function prepareActiveQueue(
  mode: "steer" | "collect" | "interrupt" | "followup",
  overrides?: Partial<Parameters<typeof createReplyOperation>[0]>,
) {
  const operation = overrides
    ? createOperation("active-session", overrides)
    : activatePreparedRun();
  if (overrides) {
    operation.setPhase("running");
  }
  const queueSettings = await import("./queue/settings-runtime.js");
  const runtime = await embeddedRuntime();
  vi.mocked(queueSettings.resolveQueueSettings).mockReturnValueOnce({
    mode,
    debounceMs: 500,
    cap: 20,
    dropPolicy: "summarize",
  });
  vi.mocked(sessionQueries.resolveActiveSessionRunId)
    .mockReturnValueOnce("active-session")
    .mockReturnValueOnce("active-session");
  vi.mocked(sessionQueries.isSessionRunActive).mockReturnValueOnce(true);
  return { runtime, operation };
}

function runPrepared(overrides: Partial<ReplyRunParams> = {}) {
  return runPreparedReply(baseParams(overrides));
}

function createConfig(overrides: Partial<ReplyRunParams["cfg"]> = {}): ReplyRunParams["cfg"] {
  return { session: {}, channels: {}, agents: { defaults: {} }, ...overrides };
}

async function useActualSystemEventDrain() {
  const actual = await vi.importActual<typeof import("./session-system-events.js")>(
    "./session-system-events.js",
  );
  vi.mocked(drainFormattedSystemEvents).mockImplementation(actual.drainFormattedSystemEvents);
}

function requireRunReplyAgentCall(index = 0) {
  return expectDefined(
    vi.mocked(runReplyAgent).mock.calls.at(index)?.[0],
    `runReplyAgent call ${index}`,
  );
}

function expectTurnText(call: ReturnType<typeof requireRunReplyAgentCall>, text: string) {
  expect(call).toMatchObject({
    commandBody: text,
    transcriptCommandBody: text,
    followupRun: { prompt: text, transcriptPrompt: text },
  });
}

describe("runPreparedReply media-only handling", () => {
  describe.each(["followup", "collect"] as const)("queued owner authority: %s", (mode) => {
    it.each([
      "owner",
      "telegram-named-account",
      "owner-overflow",
      "owner-batch",
      "mixed-source-authority",
      "revoked-before-drain",
      "configured-owner",
      "configured-owner-revoked",
      "discord-owner-alias",
      "discord-promoted-before-drain",
      "owner-source-replaced",
      "without-source-factory",
      "maintenance-copy",

      "room-event",
      "foreign-defaults",
      "internal",
      "replay",
      "spawned",
      "non-owner",
    ] as const)(
      "retains the actual channel owner ingress through queued execution: %s",
      async (kind) => {
        resetFollowupTurnTestState();
        const promoted = kind === "discord-promoted-before-drain";
        const refreshOwner = promoted || kind === "owner-source-replaced";
        const channel = kind === "discord-owner-alias" || promoted ? "discord" : "telegram";
        const params = createOwnerIngress(
          kind,
          channel,
          "list all automations",
          "original-ingress",
        );
        const key = expectDefined(params.sessionKey, "queued execution session key");
        const cfg = {
          commands: { ownerAllowFrom: [`${channel}:${promoted ? "other" : "owner-1"}`] },
        };
        setRuntimeConfigSnapshot(cfg);
        let current = !promoted;
        let capturedOpts: ReplyRunParams["opts"];
        let scope: unknown;
        const scopes: unknown[] = [];
        let queuedCapability: NonNullable<ReplyRunParams["opts"]>["cronCreatorAuthorityCapability"];
        let executionError: unknown;
        const queuedSources: FollowupRun[] = [];
        const executedPrompts: string[] = [];
        let completedRuns = 0;
        vi.mocked(runReplyAgent).mockImplementationOnce(async ({ followupRun, opts }) => {
          capturedOpts = opts;
          if (refreshOwner) {
            await replaceSessionEntry(
              { agentId: "default", sessionKey: key, storePath: resolveSessionStorePathCore() },
              { sessionId: followupRun.run.sessionId, updatedAt: 1 },
            );
          }
          if (kind === "without-source-factory") {
            followupRun.createChannelCronAuthority = undefined;
          }
          if (kind === "maintenance-copy") {
            followupRun.run.senderIsOwner = false;
          }
          const count =
            kind === "owner-overflow"
              ? 3
              : ["owner-batch", "mixed-source-authority"].includes(kind)
                ? 2
                : 1;
          const settings = {
            mode,
            debounceMs: 0,
            cap: kind === "owner-overflow" ? 1 : 20,
            dropPolicy: "summarize" as const,
          };
          for (let index = 0; index < count; index++) {
            const source = {
              ...followupRun,
              controllerInput: undefined,
              controllerClaim: undefined,
              turnAdoptionLifecycle: undefined,
              sourceTurnId: `source-${index}`,
              messageId: `source-${index}`,
            };
            if (kind === "mixed-source-authority" && index === 1) {
              source.createChannelCronAuthority = undefined;
            }
            expect(enqueueFollowupRun(key, source, settings, "none", undefined, false)).toBe(true);
            queuedSources.push(source);
          }
          return undefined;
        });
        getFollowupTurnTestState().execute.mockImplementation(async (queued) => {
          executedPrompts.push(queued.commandBody);
          queuedCapability = queued.opts.cronCreatorAuthorityCapability;
          const instance = { runId: queued.opts.runId, instanceId: "isolated-queued-instance" };
          const authority = claimAgentRunDelegatedAuthority(instance);
          const identity: AgentRuntimeIdentity = {
            kind: "agentRuntime",
            agentId: "default",
            sessionKey: "session-key",
            operationalRunInstance: instance,
            delegatedAuthority: { kind: "local", ...authority },
          };
          try {
            await withGatewayToolCallerIdentity(
              { ...identity, approvalAuthority: authority },
              async () => {
                using _ = vi
                  .spyOn(gatewayModule, "callGatewayTool")
                  .mockImplementation(async <T>(method: string) => {
                    const grant = getGatewayToolCallerIdentity()?.cronManagementGrant;
                    return grant
                      ? withCronManagementGrant(grant, identity, method, async () => {
                          getCronManagementAuthority(identity)!();
                          expect(getCronManagementChannelRequester(identity)).toEqual(
                            channel === "discord" || channel === "telegram"
                              ? {
                                  version: 1,
                                  channel,
                                  accountId: kind === "telegram-named-account" ? "work" : "default",
                                  senderId:
                                    kind === "discord-owner-alias" ? "transport-alias" : "owner-1",
                                }
                              : undefined,
                          );
                          return { jobs: [], total: 0, hasMore: false } as T;
                        })
                      : ({ jobs: [], total: 0, hasMore: false } as T);
                  });
                const options = { runId: instance.runId, agentSessionKey: "session-key" };
                const tool = createCronTool(options);
                const { details } = await tool.execute("list", { action: "list" });
                expect(details).toMatchObject({ scope: expect.any(String) });
                const scopedDetails = details as { scope: string };
                scope = scopedDetails.scope;
              },
            );
            scopes.push(scope);
            return {
              runId: instance.runId,
              outcome: { kind: "rejected", payload: { text: "done" } },
            };
          } finally {
            releaseAgentRunDelegatedAuthority(authority);
          }
        });
        bindOwnerIngress(params, channel, kind, () => current);
        try {
          await runPrepared({ ...params, cfg });
          if (capturedOpts?.cronCreatorAuthorityCapability) {
            expect(capturedOpts.cronCreatorAuthorityCapability.active).toBe(false);
          }
          if (kind === "owner-overflow") {
            expect(getExistingFollowupQueue(key)?.items).toHaveLength(1);
            expect(getExistingFollowupQueue(key)?.summarySources).toHaveLength(2);
          }
          if (kind === "revoked-before-drain") {
            current = false;
          }
          if (kind === "configured-owner-revoked") {
            setRuntimeConfigSnapshot({});
          }
          if (refreshOwner) {
            current = false;
            setRuntimeConfigSnapshot({ commands: { ownerAllowFrom: [`${channel}:owner-1`] } });
          }
          scheduleFollowupDrain(key, async (queued) => {
            try {
              await executeQueuedFollowupTurnForTest(queued, {
                runId: `new-queued-execution-${mode}-${kind}-${completedRuns}`,
                admit: refreshOwner,
                opts:
                  kind === "foreign-defaults"
                    ? { ...capturedOpts, runId: "unrelated-run" }
                    : capturedOpts,
              });
              if (refreshOwner) {
                expect(queued.run.senderIsOwner).toBe(!promoted);
              }
            } catch (error) {
              executionError = error;
            } finally {
              completedRuns += 1;
            }
          });
          await Promise.all(
            queuedSources.map(
              (source) => expectDefined(source.controllerInput, "queued source").settlement.promise,
            ),
          );
          await vi.waitFor(() => expect(getExistingFollowupQueue(key)).toBeUndefined(), {
            timeout: 10_000,
          });
          expect(executionError).toBeUndefined();
          if (queuedCapability) {
            expect(queuedCapability.active).toBe(false);
          }
          if (kind === "mixed-source-authority") {
            expect(scopes).toEqual(["gateway", "caller"]);
          }
          if (kind === "owner-overflow") {
            expect(executedPrompts).toEqual([
              "[Queued messages while agent was busy]\n\n---\nQueued #1 (from owner-1)\nlist all automations\n\n---\nQueued #2 (from owner-1)\nlist all automations",
              "list all automations",
            ]);
            expect(scopes).toEqual(["gateway", "gateway"]);
          }
          if (kind === "owner-batch") {
            expect(scopes).toEqual(mode === "collect" ? ["gateway"] : ["gateway", "gateway"]);
          }
          expect(scope).toBe(
            kind === "owner" ||
              kind === "telegram-named-account" ||
              kind === "owner-overflow" ||
              kind === "owner-batch" ||
              kind === "foreign-defaults" ||
              kind === "owner-source-replaced"
              ? "gateway"
              : "caller",
          );
        } finally {
          clearFollowupQueue(key, "reset");
          clearRuntimeConfigSnapshot();
        }
      },
    );
  });

  registerSteeringIntentProducerCases({
    runPrepared,
    requireRunReplyAgentCall,
    activatePreparedRun,
  });

  registerPendingRequesterAuthorityCases({
    runPrepared,
    loadSessionEntryMock,
    requireRunReplyAgentCall,
    turn,
  });
  it.each([
    "owner",
    "owner-alias",
    "non-owner",

    "room-event",
    "spawned",
    "inter-session",
    "replay",
  ] as const)(
    "admits host-bound Discord owner management through the reply ingress and real automation tool: %s",
    async (kind) => {
      const runId = "discord-owner-management";
      const cfg = { commands: { ownerAllowFrom: ["discord:owner-1"] } };
      const admitted = kind === "owner";
      setRuntimeConfigSnapshot(cfg);
      const { operationalRunInstance } = runFixtures.createTestAdmittedRunContext(runId);
      const authority = claimAgentRunDelegatedAuthority(operationalRunInstance);
      const identity: AgentRuntimeIdentity = {
        kind: "agentRuntime",
        agentId: "default",
        sessionKey: "agent:default:discord:channel:123",
        operationalRunInstance,
        delegatedAuthority: { kind: "local", ...authority },
      };
      const calls: string[] = [];
      vi.mocked(runReplyAgent).mockImplementationOnce(async ({ opts }) => {
        await withGatewayToolCallerIdentity(
          { ...identity, approvalAuthority: authority },
          async () => {
            using _ = vi
              .spyOn(gatewayModule, "callGatewayTool")
              .mockImplementation(async <T>(method: string) => {
                const grant = getGatewayToolCallerIdentity()?.cronManagementGrant;
                if (!admitted) {
                  expect(grant).toBeUndefined();
                  calls.push("restricted");
                  return { jobs: [], total: 0, hasMore: false } as T;
                }
                expect(grant, "configured owner must receive a management grant").toBeDefined();
                return await withCronManagementGrant(grant!, identity, method, async () => {
                  const assertActive = getCronManagementAuthority(identity)!;
                  assertActive();
                  await Promise.resolve();
                  assertActive();
                  calls.push(method);
                  return { jobs: [], total: 0, hasMore: false } as T;
                });
              });
            const options = { runId: opts?.runId, agentSessionKey: identity.sessionKey };
            const tool = createCronTool(options);
            await tool.execute("list", { action: "list" });
          },
        );
        return undefined;
      });
      const params = createOwnerIngress(kind, "discord", "list automations", runId);
      bindOwnerIngress(params, "discord", kind);
      try {
        await runPrepared({ ...params, cfg });
        expect(calls).toEqual(admitted ? ["cron.list"] : ["restricted"]);
      } finally {
        releaseAgentRunDelegatedAuthority(authority);
        clearRuntimeConfigSnapshot();
      }
    },
  );
  beforeAll(async () => {
    await Promise.all([
      loadEmbeddedAgentRuntime(),
      loadAgentRunnerRuntime(),
      loadSessionUpdatesRuntime(),
    ]);
  });

  it("loads workspace skills and runs in the visible child's managed worktree", async () => {
    const params = baseParams({
      sessionKey: "agent:default:dashboard:worktree-session",
      workspaceDir: "/tmp/agent-workspace",
      sessionEntry: {
        sessionId: "session-1",
        updatedAt: Date.now(),
        spawnedBy: "agent:default:main",
        spawnedCwd: "/tmp/session-worktree",
        worktree: {
          id: "worktree-1",
          branch: "openclaw/worktree-1",
          repoRoot: "/tmp/project",
          canonicalWorkspaceDir: "/tmp/project/packages/app",
        },
      },
    });
    envMockState.fastTestRuntime = false;
    try {
      await runPreparedReply(params);
      const { ensureSkillSnapshot } = await loadSessionUpdatesRuntime();
      expect(ensureSkillSnapshot).toHaveBeenCalledWith(
        expect.objectContaining({
          workspaceDir: "/tmp/agent-workspace",
          executionWorkspaceDir: "/tmp/session-worktree",
        }),
      );
    } finally {
      envMockState.fastTestRuntime = true;
    }
    expect(requireRunReplyAgentCall().followupRun.run.workspaceDir).toBe("/tmp/session-worktree");
  });

  beforeEach(async () => {
    loadSessionEntryMock.mockReset();
    vi.clearAllMocks();
    resetPreparedReplySessionStore();
    vi.mocked(buildSourceConversationContexts).mockReturnValue(conversationModes());
    vi.mocked(buildInboundUserContext).mockReset().mockReturnValue({ text: "", hasHistory: false });
    vi.mocked(resolveInboundUserContextPromptJoiner).mockReturnValue(undefined);
    vi.mocked(hasControlCommand).mockReturnValue(false);
    controllerTesting.resetSessionControllerForTest();
  });

  afterEach(async () => {
    await cleanupPreparedReplyFixtures();
    vi.useRealTimers();
    resetSystemEventsForTest();
  });

  describe("prepared hidden media recovery", () => {
    const replay = usePendingInputRedeliveryFixture();
    it.each([
      { name: "host image" },
      { name: "workspace image", workspaceOnly: true },
      {
        name: "deleted workspace inputs",
        workspaceOnly: true,
        removeOriginalFiles: true,
        repeatFailure: true,
      },
      {
        name: "deleted described workspace inputs",
        workspaceOnly: true,
        removeOriginalFiles: true,
        described: true,
      },
      {
        name: "deleted workspace byte conflict",
        workspaceOnly: true,
        removeOriginalFiles: true,
        changedBytes: true,
        conflict: true,
      },
      {
        name: "normal visible replay with deleted workspace inputs",
        workspaceOnly: true,
        removeOriginalFiles: true,
        normalVisibleReplay: true,
      },
      { name: "workspace byte conflict", workspaceOnly: true, changedBytes: true, conflict: true },
      { name: "described host image", described: true, repeatFailure: true },
      { name: "described workspace image", described: true, workspaceOnly: true },
      {
        name: "multiline description without link",
        described: true,
        detail: "First paragraph\n\nSecond paragraph",
      },
      {
        name: "prepared page omitted",
        described: true,
        page: "Original page",
        currentPage: null,
        conflict: true,
      },
      {
        name: "described image with prepared page",
        described: true,
        page: "Prepared page excerpt.\nSecond line.",
      },
      {
        name: "unchanged public paragraph fixture remains ambiguous",
        described: true,
        page: "First chunk\n\nSecond chunk",
        conflict: true,
      },
      {
        name: "changed prepared page",
        described: true,
        page: "Original page",
        currentPage: "Changed page",
        conflict: true,
      },
      {
        name: "changed page shortened to suffix",
        described: true,
        page: "Prefix\n\nSuffix",
        currentPage: "Suffix",
        conflict: true,
      },
      {
        name: "changed page consumes description paragraph",
        described: true,
        detail: "First paragraph\n\nSecond paragraph",
        page: "Original page",
        currentPage: "Second paragraph\n\nOriginal page",
        conflict: true,
      },
      {
        name: "page with authored description delimiter",
        described: true,
        page: "Original page",
        raw: "Describe https://example.test/page\nDescription:\nAuthored detail",
        conflict: true,
      },
      {
        name: "authored inline lookalikes",
        described: true,
        raw: "Keep [Image] and Description: literal. Describe this photo.",
      },
      {
        name: "changed caption",
        described: true,
        visible: "Describe a different photo",
        conflict: true,
      },
      {
        name: "authored description delimiter",
        described: true,
        raw: "Describe this photo\nDescription:\nAuthored suffix",
        visible: "Describe this photo",
        conflict: true,
      },
      {
        name: "description delimiter consumed as caption",
        described: true,
        detail: "A cobalt grid\nDescription:\nAn amber stripe",
        visible: "Describe this photo\nDescription:\nA cobalt grid",
        conflict: true,
      },
      {
        name: "authored full image lookalike",
        described: true,
        raw: "[Image]\nUser text:\nAuthored prose\nDescription:\nAlso authored",
        conflict: true,
      },
      { name: "hook-modified description", described: true, hookChanged: true, conflict: true },
      {
        name: "explicit suppression with authored image section",
        hydrationSuppressed: true,
        raw: "[Image]\nUser text:\nDescribe this photo\nDescription:\nAuthored detail",
        visible: "Describe this photo",
        conflict: true,
      },
    ])(
      "preserves hidden media recovery identity: $name",
      async ({
        workspaceOnly = false,
        described = false,
        repeatFailure = false,
        page,
        currentPage = page,
        raw = page === undefined
          ? "Describe this photo"
          : "Describe this photo and https://example.test/page",
        visible: visibleText = raw,
        detail = "A cobalt checkerboard crosses one amber stripe.",
        conflict = false,
        hookChanged = false,
        hydrationSuppressed = false,
        changedBytes = false,
        removeOriginalFiles = false,
        normalVisibleReplay = false,
      }) => {
        const path = await import("node:path");
        const fs = await import("node:fs/promises");
        const { listDirectoryTreeStrict } = await import("../../infra/directory-walk.js");
        const { saveMediaBuffer } = await import("../../media/store.js");
        const staging = await import("./stage-reply-media.js");
        const { applyMediaUnderstanding } = await import("../../media-understanding/apply.js");
        const runner = await import("../../media-understanding/runner.js");
        const { applyLinkUnderstanding } = await import("../../link-understanding/apply.js");
        const fetchGuard = await import("../../infra/net/fetch-guard.js");
        const harness = await import("../../agents/harness/hook-helpers.js");
        const { settleUserTurnPendingInput } =
          await import("../../sessions/user-turn-transcript-processing.js");
        const { closeOpenClawAgentDatabasesAsync, closeOpenClawAgentDatabasesForTest } =
          await import("../../state/openclaw-agent-db.js");
        const { upsertSessionEntryCore } =
          await import("../../config/sessions/session-accessor.entry.js");
        replay.setProvider("whatsapp");
        const scope = replay.scope();
        vi.mocked(resolveSessionStorePathCore).mockReturnValue(scope.storePath);
        const workspaceDir = path.resolve(replay.fixture.sessionsDir(), "../../../workspace");
        const cfg = {
          session: { store: scope.storePath },
          tools: {
            fs: { workspaceOnly },
            links: { models: [{ command: "curl", args: ["{{LinkUrl}}"] }] },
          },
        };
        await fs.mkdir(workspaceDir, { recursive: true });
        const workspaceFiles = async () =>
          Promise.all(
            (await listDirectoryTreeStrict(workspaceDir)).map(async ({ relativePath, dirent }) => [
              relativePath,
              dirent.isFile()
                ? (await fs.readFile(path.join(workspaceDir, relativePath))).toString("hex")
                : "directory",
            ]),
          );
        const preparedBody = (text: string) =>
          currentPage == null ? text : `${text}\n\n${currentPage}`;
        const entry = { sessionId: replay.sessionId, updatedAt: 1 };
        loadSessionEntryMock.mockReturnValue(entry);
        setRuntimeConfigSnapshot(cfg);
        await upsertSessionEntryCore(scope, entry);
        const bytes = Buffer.from(
          "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAAC0lEQVR42mP8/x8AAwMCAO+j5S8AAAAASUVORK5CYII=",
          "base64",
        );
        const context = (
          media: NonNullable<ReplyRunParams["ctx"]["media"]>,
          id = "42",
          caption = raw,
        ): ReplyRunParams["ctx"] => ({
          Body: caption,
          agentText: caption,
          BodyForAgent: caption,
          RawBody: caption,
          CommandBody: caption,
          Provider: "whatsapp",
          Surface: "whatsapp",
          OriginatingChannel: "whatsapp",
          OriginatingTo: "123@g.us",
          From: "123@g.us",
          ChatId: "123@g.us",
          ChatType: "group",
          SessionKey: scope.sessionKey,
          MessageSid: id,
          SenderId: "+222",
          SenderName: "Bob",
          Timestamp: 1700000000000,
          WasMentioned: true,
          InboundAccessAuthorized: true,
          media,
        });
        const download = async (change = false) => {
          const saved = await saveMediaBuffer(
            change ? Buffer.concat([bytes, Buffer.from("changed")]) : bytes,
            "image/png",
            "inbound",
            undefined,
            "photo.png",
          );
          return {
            path: saved.path,
            url: saved.path,
            contentType: "image/png",
            kind: "image" as const,
            ...(hydrationSuppressed ? { hydrationSuppressed: true } : {}),
          };
        };
        const previousAttachments = vi.mocked(resolveAgentTurnAttachments).getMockImplementation();
        const previousRun = vi.mocked(runReplyAgent).getMockImplementation();
        const hook = vi.mocked(harness.runAgentHarnessBeforeMessageWriteHook);
        const previousHook = hook.getMockImplementation();
        if (hookChanged) {
          hook.mockImplementationOnce(({ message }) =>
            message.role === "user" ? { ...message, content: "HOOK_APPROVED_TEXT" } : message,
          );
        }
        const understanding = vi
          .spyOn(runner, "runCapability")
          .mockImplementation(async ({ capability }) => ({
            decision: { capability, outcome: "success", attachments: [] },
            outputs:
              capability === "image"
                ? [
                    {
                      kind: "image.description",
                      attachmentIndex: 0,
                      provider: "fixture",
                      text: detail,
                    },
                  ]
                : [],
          }));
        let fetchedPage: string | null | undefined = page;
        const fetch = vi
          .spyOn(fetchGuard, "fetchWithSsrFGuard")
          .mockImplementation(async ({ url }) => ({
            response: new Response(fetchedPage),
            finalUrl: url,
            release: async () => {},
          }));
        vi.mocked(resolveAgentTurnAttachments).mockResolvedValue({
          attachments: [{ data: bytes.toString("base64"), mediaType: "image/png" }],
          attachmentIndexes: [0],
          recentHistoryImages: [],
        });
        type Outcome = {
          staged?: boolean;
          saved?: PersistedUserTurnMessage;
          failure?: unknown;
          error?: unknown;
          messageId?: string;
          appended?: boolean;
          prompt?: string;
          images?: FollowupRun["images"];
          media?: FollowupRun["media"];
        };
        const prepare = async (
          ctx: ReplyRunParams["ctx"],
          runId: string,
          fail: boolean,
          recoverWithheldMedia?: NonNullable<InternalGetReplyOptions["recoverWithheldMedia"]>,
        ) => {
          const outcome: Outcome = {};
          if (currentPage !== undefined && !ctx.LinkUnderstanding?.length) {
            fetchedPage = currentPage;
            await applyLinkUnderstanding({ ctx, cfg });
            expect(ctx.LinkUnderstanding).toEqual(currentPage === null ? undefined : [currentPage]);
          }
          vi.mocked(runReplyAgent).mockImplementationOnce(async ({ followupRun }) => {
            const recorder = followupRun.userTurnTranscriptRecorder;
            try {
              if (!recorder) {
                throw new Error("missing prepared recorder");
              }
              outcome.staged = await recorder.stageApproved?.({ runId, assertCurrent: () => {} });
              outcome.saved = await recorder.resolveMessage();
              if (fail) {
                outcome.failure = await replay.failAppend(recorder);
              } else {
                await recorder.validateCommittedReplay?.();
                const committed = await recorder.persistApproved();
                outcome.saved = committed?.message;
                outcome.messageId = committed?.messageId;
                outcome.appended = committed?.appended;
              }
              outcome.images = followupRun.images;
              outcome.media = followupRun.media;
              outcome.prompt = followupRun.prompt;
            } catch (error) {
              outcome.error = error;
            } finally {
              if (recorder) {
                try {
                  await settleUserTurnPendingInput(
                    recorder,
                    undefined,
                    outcome.failure ?? outcome.error,
                  );
                } catch (error) {
                  outcome.error ??= error;
                }
              }
            }
            return undefined;
          });
          try {
            await runPrepared({
              ctx,
              sessionCtx: { ...ctx, BodyStripped: ctx.agentText ?? ctx.Body },
              cfg,
              sessionKey: scope.sessionKey,
              sessionId: replay.sessionId,
              sessionEntry: entry,
              sessionStore: { [scope.sessionKey]: entry },
              storePath: scope.storePath,
              agentId: "main",
              workspaceDir,
              opts: recoverWithheldMedia ? { recoverWithheldMedia } : undefined,
            });
          } catch (error) {
            outcome.error ??= error;
          }
          return outcome;
        };
        const stage = vi.spyOn(staging, "stageReplyMedia");
        try {
          const originalDownload = await download();
          const originalNativePath = originalDownload.path;
          const original = context([originalDownload]);
          if (described) {
            await applyMediaUnderstanding({ ctx: original, cfg });
          }
          if (page !== undefined) {
            await applyLinkUnderstanding({ ctx: original, cfg });
            expect(original.LinkUnderstanding).toEqual([page]);
          }
          await staging.stageReplyMedia({
            run: undefined,
            ctx: original,
            sessionCtx: original,
            cfg,
            agentId: "main",
            sessionKey: scope.sessionKey,
            workspaceDir,
            sessionEntry: entry,
          });
          if (workspaceOnly) {
            expect(original.media?.[0]?.workspaceDir).toBe(workspaceDir);
          }
          const first = await prepare(original, "workspace-original", true);
          expect(first.error).toBeUndefined();
          expect(first.staged).toBe(true);
          expect(String(first.failure)).toContain("UNIQUE constraint failed");
          const accepted = replay.storedRow();
          expect(accepted).toMatchObject({ state: "cancelled", consumed_event_id: null });
          if (described) {
            expect(first.saved?.content).toBe(
              hookChanged
                ? "HOOK_APPROVED_TEXT"
                : `[Image]\nUser text:\n${raw}\nDescription:\n${detail}${page === undefined ? "" : `\n\n${page}`}`,
            );
            expect(first.saved?.["__openclaw"]?.mediaImageLayout).toEqual({
              slots: [],
              suppressedFactIndexes: [0],
            });
          }
          const understandingCalls = understanding.mock.calls.length;
          const hookCalls = hook.mock.calls.length;
          const attachmentCalls = vi.mocked(resolveAgentTurnAttachments).mock.calls.length;
          let originalFiles = await workspaceFiles();
          await closeOpenClawAgentDatabasesAsync();
          closeOpenClawAgentDatabasesForTest();
          expect(replay.storedRow()).toEqual(accepted);
          const originalStagedPath = path.resolve(
            workspaceDir,
            expectDefined(original.media?.[0]?.path, "expected original staged media path"),
          );
          if (removeOriginalFiles) {
            expect(path.dirname(path.dirname(originalStagedPath))).toBe(
              path.join(workspaceDir, "media", "inbound"),
            );
            expect(await fs.readFile(originalStagedPath)).toEqual(bytes);
            expect(await fs.readFile(originalNativePath)).toEqual(bytes);
            await fs.rm(path.dirname(originalStagedPath), { recursive: true });
            await fs.unlink(originalNativePath);
            await expect(fs.stat(originalStagedPath)).rejects.toMatchObject({ code: "ENOENT" });
            await expect(fs.stat(originalNativePath)).rejects.toMatchObject({ code: "ENOENT" });
            expect(replay.storedRow()).toEqual(accepted);
            originalFiles = await workspaceFiles();
          }
          const fresh = await download(changedBytes);
          expect(fresh.path).not.toBe(originalNativePath);
          if (normalVisibleReplay) {
            const control = context([fresh]);
            await staging.stageReplyMedia({
              run: undefined,
              ctx: control,
              sessionCtx: control,
              cfg,
              agentId: "main",
              sessionKey: scope.sessionKey,
              workspaceDir,
              sessionEntry: entry,
            });
            const restored = await prepare(control, "normal-visible-retry", false);
            expect(restored.error).toBeUndefined();
            expect(restored.staged).toBe(true);
            expect(restored.appended).toBe(true);
            expect(restored.saved?.content).toBe(raw);
            expect(restored.saved).toHaveProperty("__openclaw.media");
            const currentPath = path.resolve(
              workspaceDir,
              expectDefined(control.media?.[0]?.path, "expected visible replay media path"),
            );
            expect(currentPath).not.toBe(originalStagedPath);
            expect(await fs.readFile(currentPath)).toEqual(bytes);
            await expect(fs.stat(originalStagedPath)).rejects.toMatchObject({ code: "ENOENT" });
            await expect(fs.stat(originalNativePath)).rejects.toMatchObject({ code: "ENOENT" });
            expect(stage).toHaveBeenCalledTimes(2);
            return;
          }
          const recover = vi.fn(() => [fresh]);
          const visible = context([], "42", visibleText);
          if (repeatFailure) {
            const failed = await prepare(visible, "failed-retry", true, recover);
            expect(failed.error).toBeUndefined();
            expect(String(failed.failure)).toContain("UNIQUE constraint failed");
            expect(failed.saved?.content).toBe(preparedBody(raw));
            expect(await workspaceFiles()).toEqual(originalFiles);
            expect(stage).toHaveBeenCalledOnce();
            expect(failed.saved).not.toHaveProperty("__openclaw.media");
            expect(replay.storedRow()).toMatchObject({
              request_hash: accepted?.request_hash,
              message_json: accepted?.message_json,
              state: "cancelled",
              consumed_event_id: null,
            });
            await closeOpenClawAgentDatabasesAsync();
            closeOpenClawAgentDatabasesForTest();
            recover.mockReturnValue([await download()]);
          }
          const restored = await prepare(visible, "workspace-retry", false, recover);
          expect(understanding).toHaveBeenCalledTimes(understandingCalls);
          expect(hook).toHaveBeenCalledTimes(hookCalls);
          if (conflict) {
            expect(String(restored.error)).toContain("Pending input idempotency key conflicts");
            expect(replay.storedRow()).toEqual(accepted);
            expect(await workspaceFiles()).toEqual(originalFiles);
            expect(stage).toHaveBeenCalledOnce();
            expect(resolveAgentTurnAttachments).toHaveBeenCalledTimes(attachmentCalls);
            const freshHidden = await prepare(
              context([], "new-question"),
              "fresh-hidden",
              false,
              recover,
            );
            expect(freshHidden.error).toBeUndefined();
            expect(freshHidden.saved?.content).toBe(preparedBody(raw));
            expect(freshHidden.saved).not.toHaveProperty("__openclaw.media");
            expect(recover).toHaveBeenCalledTimes(repeatFailure ? 2 : 1);
            expect(await workspaceFiles()).toEqual(originalFiles);
            expect(stage).toHaveBeenCalledOnce();
            return;
          }
          expect(restored.error).toBeUndefined();
          expect(restored.staged).toBe(true);
          expect(restored.appended).toBe(true);
          expect(restored.saved?.content).toBe(preparedBody(raw));
          expect(await workspaceFiles()).toEqual(originalFiles);
          expect(stage).toHaveBeenCalledOnce();
          expect(resolveAgentTurnAttachments).toHaveBeenCalledTimes(attachmentCalls);
          expect(restored.saved).not.toHaveProperty("__openclaw.media");
          expect(restored.saved).not.toHaveProperty("__openclaw.mediaImageLayout");
          expect(restored.images ?? []).toEqual([]);
          expect(restored.media ?? []).toEqual([]);
          expect(restored.prompt).not.toContain("[media attached:");
          if (described) {
            expect(restored.prompt).not.toContain(detail);
          }
          expect(restored.prompt).toContain(raw);
          expect(visible.media).toEqual([]);
          expect(recover).toHaveBeenCalledTimes(repeatFailure ? 2 : 1);
          const stagedCalls = stage.mock.calls.length;
          await closeOpenClawAgentDatabasesAsync();
          closeOpenClawAgentDatabasesForTest();
          const duplicate = await prepare(context([]), "workspace-duplicate", false, recover);
          expect(duplicate.error).toBeUndefined();
          expect(duplicate.appended).toBe(false);
          expect(duplicate.messageId).toBe(restored.messageId);
          expect(hook).toHaveBeenCalledTimes(hookCalls + 1);
          const freshHidden = await prepare(
            context([], "new-question"),
            "fresh-hidden",
            false,
            recover,
          );
          expect(freshHidden.error).toBeUndefined();
          expect(freshHidden.appended).toBe(true);
          expect(freshHidden.saved).not.toHaveProperty("__openclaw.media");
          expect(freshHidden.saved?.content).toBe(preparedBody(raw));
          expect(understanding).toHaveBeenCalledTimes(understandingCalls);
          expect(hook).toHaveBeenCalledTimes(hookCalls + 2);
          expect(stage).toHaveBeenCalledTimes(stagedCalls);
          expect(await workspaceFiles()).toEqual(originalFiles);
          expect(recover).toHaveBeenCalledTimes(repeatFailure ? 2 : 1);
        } finally {
          understanding.mockRestore();
          fetch.mockRestore();
          hook.mockReset();
          if (previousHook) {
            hook.mockImplementation(previousHook);
          }
          stage.mockRestore();
          vi.mocked(resolveAgentTurnAttachments).mockReset();
          if (previousAttachments) {
            vi.mocked(resolveAgentTurnAttachments).mockImplementation(previousAttachments);
          }
          vi.mocked(runReplyAgent).mockReset();
          if (previousRun) {
            vi.mocked(runReplyAgent).mockImplementation(previousRun);
          }
        }
      },
    );
  });

  it("passes approved elevated defaults to the runner", async () => {
    await runPrepared({
      resolvedElevatedLevel: "on",
      elevatedEnabled: true,
      elevatedAllowed: true,
    });

    expect(requireRunReplyAgentCall().followupRun.run.bashElevated).toEqual({
      enabled: true,
      allowed: true,
      defaultLevel: "on",
      fullAccessAvailable: true,
    });
  });

  it("carries exec state with the current turn and keeps the persistent prompt stable", async () => {
    const directTurn = turn("hello", {
      ...createProviderSurface("discord"),
      ChatType: "direct",
      GroupSystemPrompt: "Persistent policy.",
    });
    await runPrepared({
      ...directTurn,
      execOverrides: { host: "gateway", security: "full", ask: "always", node: "worker-1" },
      resolvedElevatedLevel: "on",
      elevatedEnabled: true,
      elevatedAllowed: true,
    });
    await runPrepared({ ...directTurn, resolvedElevatedLevel: "off" });

    const execRun = requireRunReplyAgentCall(0).followupRun.run;
    const plainRun = requireRunReplyAgentCall(1).followupRun.run;
    const execPrompt = splitExtraSystemPrompt(execRun);
    const hint = [
      "## Current Exec Session State",
      "Current session exec defaults: host=gateway security=full ask=always node=worker-1.",
      "Current elevated level: on.",
      "If the user asks to run a command, use the current exec state above. Do not assume a prior denial still applies after `/exec` or `/elevated` changed.",
    ].join("\n");
    expect(execPrompt.turn).toBe(hint);
    expect(execPrompt.persistent).toBe("Persistent policy.");
    expect(splitExtraSystemPrompt(plainRun)).toEqual({
      persistent: "Persistent policy.",
      turn: undefined,
    });
    expect(execRun.cliSessionBindingFacts?.extraSystemPromptStatic).toBe(
      `Persistent policy.\n\n${hint}`,
    );
  });

  it("admits fallback thinking during a primary probe", async () => {
    const primary = { provider: "openai", model: "chat-latest" };
    await runPrepared({
      ...primary,
      autoFallbackPrimaryProbe: {
        ...primary,
        fallbackProvider: "openai",
        fallbackModel: "gpt-6.3-astra",
      },
      modelState: {
        ...nonReasoningModelState(),
        resolveThinkingCatalog: async (selection) =>
          selection?.model === "gpt-6.3-astra"
            ? [
                {
                  provider: "openai",
                  id: selection.model,
                  api: "openai-responses",
                  baseUrl: "https://api.openai.com/v1",
                  name: "Astra",
                  reasoning: true,
                  compat: {
                    thinkingLevels: ["medium", "persistent"],
                    supportedReasoningEfforts: ["medium", "persistent"],
                  },
                },
              ]
            : [],
      },
      resolvedThinkLevel: "persistent",
      opts: { thinkingLevelOverride: "persistent" },
    });
    expect(requireRunReplyAgentCall().followupRun.run.thinkLevel).toBe("persistent");
  });

  it.each(["explicit", "stored"] as const)(
    "validates %s thinking while preserving the stored preference",
    async (source) => {
      const sessionEntry: SessionEntry = {
        sessionId: "session-thinking",
        thinkingLevel: "high",
        updatedAt: 1,
      };
      const sessionStore = { "session-key": sessionEntry };
      const result = await runPrepared({
        provider: "openai",
        model: "chat-latest",
        modelState: nonReasoningModelState(),
        ...(source === "explicit"
          ? { resolvedThinkLevel: "xhigh", opts: { thinkingLevelOverride: "xhigh" } }
          : {
              resolvedThinkLevel: "high",
              sessionEntry,
              sessionStore,
              storePath: "/tmp/openclaw-sessions.json",
            }),
      });
      if (source === "explicit") {
        expect(Array.isArray(result) ? undefined : result?.text).toContain(
          'Thinking level "xhigh" is not supported',
        );
        expect(runReplyAgent).not.toHaveBeenCalled();
      } else {
        expect(requireRunReplyAgentCall().followupRun.run.thinkLevel).toBe("high");
        expect(sessionEntry.thinkingLevel).toBe("high");
        expect(sessionStore["session-key"]?.thinkingLevel).toBe("high");
      }
    },
  );

  it.each([
    ["off", "low"],
    ["low", "low"],
    ["high", "high"],
  ] as const)(
    "resolves Talk preference %s against the selected consult model",
    async (requested, expected) => {
      const catalog = [
        {
          provider: "anthropic",
          id: "claude-opus-5-5",
          name: "Claude Opus",
          reasoning: true,
          compat: { thinkingLevels: ["low", "medium", "high"], defaultThinkingLevel: "medium" },
        },
      ];
      await runPrepared({
        provider: "anthropic",
        model: "claude-opus-5-5",
        modelState: {
          ...nonReasoningModelState(),
          allowedModelCatalog: catalog,
          resolveThinkingCatalog: async () => catalog,
        },
        resolvedThinkLevel: requested,
        opts: { thinkingLevelOverride: requested, normalizeThinkingLevelOverride: true },
      });
      const run = requireRunReplyAgentCall().followupRun.run;
      expect(run.thinkLevel).toBe(expected);
      expect(run.thinkLevelOverride).toBe(requested);
    },
  );

  it("does not clamp inherited thinking without a Talk override", async () => {
    await runPrepared({
      provider: "openai",
      model: "chat-latest",
      modelState: nonReasoningModelState(),
      resolvedThinkLevel: "high",
      opts: { normalizeThinkingLevelOverride: true },
    });
    const run = requireRunReplyAgentCall().followupRun.run;
    expect(run.thinkLevel).toBe("high");
    expect(run.thinkLevelOverride).toBeUndefined();
  });

  it("projects prepared embedded prompt variants without changing CLI session guidance", async () => {
    vi.mocked(buildInboundMetaSystemPrompt).mockReturnValueOnce("Inbound metadata.");
    vi.mocked(buildSourceConversationContexts).mockReturnValue(
      conversationModes("direct:automatic", "direct:message_tool_only"),
    );
    await runPrepared({
      opts: {
        sourceReplyDeliveryMode: "message_tool_only",
        sourceReplyDeliveryModeOrigin: "runtime_default",
      } as NonNullable<ReplyRunParams["opts"]> & SourceReplyDeliveryRuntimeOptions,
      ...turn("hello", {
        ...createProviderSurface("discord"),
        ChatType: "direct",
        GroupSystemPrompt: "Persistent policy.",
      }),
    });

    const { run } = requireRunReplyAgentCall(-1).followupRun;
    const initialTurnContext = { start: 0, text: "Inbound metadata.\n\ndirect:message_tool_only" };
    const automaticTurnContext = { start: 0, text: "Inbound metadata.\n\ndirect:automatic" };
    const staticPrompt = "direct:message_tool_only\n\nPersistent policy.";
    const persistentSuffix = "\n\nPersistent policy.\n\npost-compaction refresh";
    const sourceReplyDeliveryRuntime = readSourceReplyDeliveryRuntime(run);
    expect(run.extraSystemPrompt).toBe(`${initialTurnContext.text}\n\nPersistent policy.`);
    expect(run.extraSystemPromptTurnContext).toEqual(initialTurnContext);
    expect(run.extraSystemPromptStatic).toBe(staticPrompt);
    run.extraSystemPrompt += "\n\npost-compaction refresh";
    sourceReplyDeliveryRuntime?.applyMode(run, "automatic");
    expect(run.extraSystemPrompt).toBe(`${initialTurnContext.text}${persistentSuffix}`);
    expect(run.extraSystemPromptTurnContext).toEqual(initialTurnContext);
    sourceReplyDeliveryRuntime?.applyPreparedMode(run, "automatic");
    expect(sourceReplyDeliveryRuntime?.currentMode).toBe("automatic");
    expect(run.extraSystemPrompt).toBe(`${automaticTurnContext.text}${persistentSuffix}`);
    expect(run.extraSystemPromptTurnContext).toEqual(automaticTurnContext);
    expect(run.extraSystemPromptStatic).toBe(staticPrompt);
    sourceReplyDeliveryRuntime?.applyPreparedMode(run, "message_tool_only");
    expect(run.extraSystemPrompt).toBe(`${initialTurnContext.text}${persistentSuffix}`);
    expect(run.extraSystemPromptTurnContext).toEqual(initialTurnContext);
    expect(run.cliSessionBindingFacts).toEqual({
      extraSystemPromptStatic: staticPrompt,
      sourceReplyDeliveryMode: "message_tool_only",
    });
  });

  it("keeps addressed message-tool delivery hints out of persisted transcript rows", async () => {
    mockInboundUserContext("Current message:\nchat_id=-100123\ninbound_event_kind: user_request");

    await runPrepared({
      opts: { sourceReplyDeliveryMode: "message_tool_only" },
      ...turn(
        "@bot please answer here",
        { OriginatingChannel: "telegram", OriginatingTo: "-100123", ChatType: "group" },
        {
          BodyStripped: "please answer here",
          Provider: "telegram",
          InboundEventKind: "user_request",
        },
        { CommandBody: "please answer here" },
      ),
    });

    const call = requireRunReplyAgentCall(-1);
    expectTurnText(call, "please answer here");
    expect(call.followupRun.currentInboundContext?.text).toBe(
      [
        "Current message:\nchat_id=-100123\ninbound_event_kind: user_request",
        MESSAGE_TOOL_ONLY_DELIVERY_HINT,
      ].join("\n\n"),
    );
    const persistedUserMessage = call.followupRun.userTurnTranscriptRecorder?.message;
    if (!persistedUserMessage) {
      throw new Error("persisted user turn message missing");
    }
    expect(persistedUserMessage).toMatchObject({ role: "user", content: "please answer here" });
    expect(persistedUserMessage.content).not.toContain(MESSAGE_TOOL_ONLY_DELIVERY_HINT);
  });

  it("persists pure media turns without the model-facing placeholder", async () => {
    const params = baseParams();
    params.ctx.ThreadHistoryBody = undefined;
    params.ctx.media = [{ path: "/tmp/input.png" }];
    params.sessionCtx.ThreadHistoryBody = undefined;

    await runPreparedReply(params);

    const { followupRun } = requireRunReplyAgentCall();
    expect(followupRun.prompt).toContain("[User sent media without caption]");
    expect(followupRun.userTurnTranscriptRecorder?.message).toMatchObject({
      role: "user",
      content: "",
      __openclaw: { media: [expect.objectContaining({ path: "/tmp/input.png" })] },
    });
  });

  it.each([
    ["", "A new caption", "", "", false],
    ["", "Caption after description", "", "A lighthouse", false],
    ["An old caption", "", "", "", false],
    [
      "See https://example.com/page",
      "Explain https://example.com/page",
      "Prepared page",
      "",
      false,
    ],
    ["Use the draft version", "Use the final version", "", "A lighthouse", true],
    ["Use the draft version", "", "", "A lighthouse", true],
    [
      "See https://example.com/page",
      "Explain https://example.com/page",
      "Prepared page",
      "A lighthouse",
      true,
    ],
  ] as const)(
    "refreshes a queued Telegram media caption from '%s' to '%s'",
    async (initial, latest, page, description, audio) => {
      resetFollowupTurnTestState();
      const key = "agent:default:telegram:direct:123";
      const media = [
        { path: "/tmp/input.png", contentType: "image/png" },
        ...(audio
          ? [
              { path: "/tmp/current.ogg", contentType: "audio/ogg" },
              { path: "/tmp/quoted.ogg", contentType: "audio/ogg", source: "quote" as const },
            ]
          : []),
      ];
      let caption: string = initial;
      const withPage = (text: string) => (page ? `${text}\n\n${page}` : text);
      const saved = audio
        ? withPage(`Transcript:\nCurrent speech${latest ? `\n\n${latest}` : ""}`)
        : description
          ? "[Image]\nUser text:\nCaption after description\nDescription:\nA lighthouse"
          : withPage(latest);
      const modelText = audio
        ? withPage(
            [
              latest ? `User text:\n${latest}` : "",
              "[Image]\nDescription:\nA lighthouse",
              "[Audio 1/2]\nTranscript:\nCurrent speech",
              "[Audio 2/2]\nTranscript:\nQuoted reference budget is 42",
            ]
              .filter(Boolean)
              .join("\n\n"),
          )
        : saved;
      const input = turn(withPage(initial), {
        ...createProviderSurface("telegram"),
        ChatType: "direct",
        RawBody: initial,
        CommandBody: initial,
        ChannelContext: { chat: { commandSource: { text: initial, ranges: [] } } },
        LinkUnderstanding: page ? [page] : undefined,
        media,
      });
      if (description) {
        const { applyMediaUnderstanding } = await import("../../media-understanding/apply.js");
        const runner = await import("../../media-understanding/runner.js");
        const runCapability = vi
          .spyOn(runner, "runCapability")
          .mockImplementation(async ({ capability }) => ({
            decision: {
              capability,
              outcome: "success",
              attachments:
                audio && capability === "audio"
                  ? [
                      { attachmentIndex: 1, attempts: [] },
                      { attachmentIndex: 2, attempts: [] },
                    ]
                  : [],
            },
            outputs:
              capability === "image"
                ? [
                    {
                      kind: "image.description",
                      attachmentIndex: 0,
                      provider: "test",
                      text: description,
                    },
                  ]
                : audio && capability === "audio"
                  ? [
                      {
                        kind: "audio.transcription",
                        attachmentIndex: 1,
                        provider: "test",
                        text: "Current speech",
                      },
                      {
                        kind: "audio.transcription",
                        attachmentIndex: 2,
                        provider: "test",
                        text: "Quoted reference budget is 42",
                      },
                    ]
                  : [],
          }));
        try {
          input.ctx.Body = "[Telegram Ada]";
          input.ctx.agentText = initial;
          await applyMediaUnderstanding({ ctx: input.ctx, cfg: {} });
        } finally {
          runCapability.mockRestore();
        }
        expect(input.ctx.Body).toContain("[Telegram Ada]");
        expect(input.ctx).toMatchObject({
          RawBody: initial,
          CommandBody: initial,
          BodyForCommands: initial,
        });
        expect(input.ctx.agentText).toContain(description);
        if (audio && page) {
          input.ctx.agentText = withPage(input.ctx.agentText ?? "");
          input.ctx.MediaUnderstandingTranscriptText = withPage(
            input.ctx.MediaUnderstandingTranscriptText ?? "",
          );
        }
        Object.assign(input.sessionCtx, input.ctx, { BodyStripped: input.ctx.agentText });
      }
      await runPrepared({
        ...input,
        selectPreparedLinks: page ? () => page : undefined,
        sessionKey: key,
        opts: {
          turnAdoptionLifecycle: {
            admission: "exclusive",
            readQueuedEdit: async () => caption,
            onAdopted: () => {},
          },
        },
      });
      const { followupRun } = requireRunReplyAgentCall();
      await replaceSessionEntry(
        { agentId: "default", sessionKey: key, storePath: resolveSessionStorePathCore() },
        { sessionId: followupRun.run.sessionId, updatedAt: 1 },
      );
      expect(enqueueFollowupRun(key, followupRun, { mode: "followup", debounceMs: 0 })).toBe(true);
      caption = latest;
      if (audio) {
        getFollowupTurnTestState().execute.mockImplementationOnce(async () => {
          await followupRun.userTurnTranscriptRecorder?.persistApproved();
          return { runId: "audio", outcome: { kind: "rejected", payload: { text: "done" } } };
        });
      }
      let failure: unknown;
      scheduleFollowupDrain(key, async (queued) => {
        try {
          await executeQueuedFollowupTurnForTest(queued, { runId: "photo", admit: true });
        } catch (error) {
          failure = error;
        }
      });
      await expectDefined(followupRun.controllerInput, "queued photo").settlement.promise;
      expect(failure).toBeUndefined();
      expect(getFollowupTurnTestState().execute).toHaveBeenCalledExactlyOnceWith(
        expect.objectContaining({
          commandBody: expect.stringContaining(modelText || "[User sent media without caption]"),
          transcriptCommandBody: expect.stringContaining(
            saved || "[User sent media without caption]",
          ),
        }),
      );
      const persistedMedia = media.map(({ path, contentType }) =>
        expect.objectContaining({
          path,
          contentType,
          ...(contentType === "audio/ogg" ? { transcribed: true } : {}),
        }),
      );
      expect(followupRun.userTurnTranscriptRecorder?.message).toMatchObject({
        content: saved,
        __openclaw: { media: persistedMedia },
      });
      if (audio) {
        expect(input.ctx.media?.[2]).toMatchObject({
          path: "/tmp/quoted.ogg",
          source: "quote",
          transcribed: true,
        });
        const { SessionManager } = await import("../../agents/sessions/session-manager.js");
        const session = await SessionManager.openAsync({
          agentId: "default",
          sessionKey: key,
          sessionId: followupRun.run.sessionId,
          storePath: resolveSessionStorePathCore(),
        });
        try {
          const users = session
            .buildSessionContext()
            .messages.filter((message) => message.role === "user");
          expect(users).toHaveLength(1);
          expect(users[0]).toMatchObject({
            content: saved,
            __openclaw: {
              media: persistedMedia,
            },
          });
          if (latest) {
            const [call] = getFollowupTurnTestState().execute.mock.calls;
            expect(call?.[0].commandBody.split(latest)).toHaveLength(2);
          }
        } finally {
          session[sessionManagerReleaseTranscript]();
        }
      }
    },
  );

  it("uses the thread starter when history is absent", async () => {
    const params = baseParams({ isNewSession: false });
    for (const context of [params.ctx, params.sessionCtx]) {
      context.ThreadStarterBody = "starter message";
      context.ThreadHistoryBody = undefined;
    }
    await expect(runPreparedReply(params)).resolves.toEqual({ text: "ok" });
    const { followupRun } = requireRunReplyAgentCall();
    const context = followupRun.currentInboundContext;
    expect(context?.text).toContain("[Thread starter - for context]");
    expect(context?.text).toContain("starter message");
    expect(context?.fragments).toContainEqual({
      kind: "conversation-data",
      text: "[Thread starter - for context]\nstarter message",
    });
    expect(followupRun.prompt).toBe("[User sent media without caption]");
    expect(followupRun.transcriptPrompt).not.toContain("starter message");
  });

  it.each([
    ["reused session", false, false, "unseen reply", "unseen reply"],
    ["answered window", false, false, "", ""],
    ["idle rollover", true, false, "", "prior reply and unseen reply"],
    ["explicit reset with prompt", true, true, "", "prior reply and unseen reply"],
  ] as const)(
    "selects thread context for %s at prompt admission",
    async (_turn, isNewSession, resetTriggered, reduced, expected) => {
      vi.mocked(buildInboundUserContext).mockReturnValue({
        text: "Conversation info",
        hasHistory: false,
      });
      const starter = {
        body: reduced,
        history: true,
        read: async () => ({ body: "edited reply" }),
      };
      const params = {
        ...baseParams({
          isNewSession,
          resetTriggered,
          ...turn("continue", {
            OriginatingChannel: "slack",
            OriginatingTo: "D123",
            ChatType: "direct",
          }),
        }),
        opts: {
          turnAdoptionLifecycle: {
            admission: "exclusive" as const,
            onAdopted: () => {},
            queuedThreadStarter: starter,
          },
        },
      };
      for (const context of [params.ctx, params.sessionCtx]) {
        context.ThreadHistoryBody = "prior reply and unseen reply";
        context.ThreadStarterBody = "out-of-window root";
        context.ThreadHistoryBodyForReusedSession = {
          sessionKey: expectDefined(params.sessionKey, "thread history session key"),
          body: reduced,
        };
        context.ChannelContext = {
          chat: { commandInvocationText: "continue" },
        };
      }
      await expect(runPreparedReply(params)).resolves.toEqual({ text: "ok" });
      const { followupRun } = requireRunReplyAgentCall();
      const threadFragments = followupRun.currentInboundContext?.fragments
        ?.filter((fragment) => fragment.text.startsWith("[Thread"))
        .map((fragment) => fragment.text);
      expect(threadFragments ?? []).toEqual(
        expected ? [`[Thread history - for context]\n${expected}`] : [],
      );
      expect(followupRun.currentInboundContext?.text ?? "").not.toContain("out-of-window root");
      expect(followupRun.transcriptPrompt).not.toContain("prior reply");
      expect(followupRun.run.channelContext).toEqual(params.ctx.ChannelContext);
      const authorizationKey = resolveFollowupAuthorizationKey(followupRun);
      expect(authorizationKey).toContain("continue");
      expect(authorizationKey).not.toContain("unseen reply");
      expect(authorizationKey).not.toContain("prior reply");
      const context = expectDefined(followupRun.currentInboundContext, "inbound context");
      const admitted = structuredClone(context);
      await refreshQueuedThreadStarter(context, starter, new AbortController().signal);
      if (isNewSession) {
        expect(context).toEqual(admitted);
      } else {
        const note = "[Thread history - for context]\nedited reply";
        const layout = ["Conversation info", note, CURRENT_MESSAGE_MARKER];
        expect(context.fragments?.map((fragment) => fragment.text)).toEqual(layout);
        expect(context.text).toBe(layout.join("\n\n"));
      }
    },
  );

  it.each([
    ["disabled text command", "discord", "text-slash", false, true],
    ["suppressed Gateway command", "webchat", "normal", true, true],
    ["unauthorized text command", "discord", "text-slash", true, false],
    ["legacy unauthorized command", "slack", undefined, true, false],
    ["unauthorized native command", "discord", "native", false, false],
  ] as const)(
    "%s preserves the command interpretation boundary",
    async (_name, channel, kind, enabled, allowed) => {
      const source = kind === "text-slash" ? "text" : kind === "native" ? "native" : undefined;
      const body = kind === "normal" ? "/new" : "/model openai/gpt-5.5";
      const onDeliberateSilentTerminalReply = vi.fn();
      vi.mocked(hasControlCommand).mockReturnValue(true);
      const params = baseParams({
        ctx: {
          ...createInboundTurn(body, channel, "direct"),
          CommandAuthorized: false,
          ...(kind === "normal" ? { CommandInterpretationSuppressed: true } : {}),
          ...(source === "native" || source === "text" ? { CommandSource: source } : {}),
          ...(kind === "normal"
            ? { CommandTurn: { kind, source: "message", authorized: false, body } }
            : source
              ? {
                  CommandTurn: {
                    ...(source === "native"
                      ? { kind: "native" as const, source }
                      : { kind: "text-slash" as const, source }),
                    authorized: false,
                    commandName: "model",
                    body,
                  },
                }
              : {}),
        },
        sessionCtx: createSessionTurn(body, channel, "direct"),
        commandAuthorized: false,
        command: {
          ...baseParams().command,
          surface: channel,
          channel,
          isAuthorizedSender: false,
          rawBodyNormalized: body,
          commandBodyNormalized: body,
        },
        allowTextCommands: enabled,
        isNewSession: kind === "normal",
        opts: { onDeliberateSilentTerminalReply },
      });
      const result = await runPreparedReply(params);
      if (allowed) {
        expect(result).toEqual({ text: "ok" });
        expect(requireRunReplyAgentCall().followupRun.prompt).toBe(body);
        expect(onDeliberateSilentTerminalReply).not.toHaveBeenCalled();
      } else {
        expect(result).toBeUndefined();
        expect(runReplyAgent).not.toHaveBeenCalled();
        expect(onDeliberateSilentTerminalReply).toHaveBeenCalledOnce();
        expect(params.typing.cleanup).toHaveBeenCalledOnce();
      }
    },
  );

  it("rejects blank pending inbound history", async () => {
    mockInboundUserContext(
      jsonContext("Chat history since last reply:", [
        { sender: "Alice", timestamp_ms: 1_700_000_000_000, body: "" },
      ]),
    );

    const result = await runPrepared({
      ...turn(
        "",
        { ChatType: "group", WasMentioned: true },
        {
          Provider: "feishu",
          OriginatingChannel: "feishu",
          OriginatingTo: "chat-1",
          InboundHistory: [{ sender: "Alice", timestamp: 1_700_000_000_000, body: "\u0000  " }],
        },
      ),
    });

    expect(result).toEqual({
      text: "OpenClaw received no text. Send a message with text or add a caption.",
    });
    expect(vi.mocked(runReplyAgent)).not.toHaveBeenCalled();
  });

  const webchatRoute = {
    OriginatingChannel: "webchat",
    OriginatingTo: "webchat:local",
    ChatType: "direct",
  };

  it.each([
    { label: "message text", text: "A typed message", images: undefined },
    {
      label: "an image caption",
      text: "A typed caption",
      images: [{ type: "image" as const, data: "AAAA", mimeType: "image/png" }],
    },
  ])("prepares a reply when the next message contains $label", async ({ text, images }) => {
    const result = await runPrepared({
      ...turn(text, {}, { ...webchatRoute, Provider: "webchat" }),
      opts: { images },
    });

    expect(result).toEqual({ text: "ok" });
    expect(vi.mocked(runReplyAgent)).toHaveBeenCalledOnce();
    expectTurnText(requireRunReplyAgentCall(), text);
  });

  it("allows webchat pure-image turns when image content is carried outside MediaPath", async () => {
    mockInboundUserContext(
      jsonContext("Conversation info:", { provider: "webchat", chat_id: "webchat:local" }),
    );

    const image = { type: "image" as const, data: "AAAA", mimeType: "image/png" };
    const result = await runPrepared({
      ...turn("", {}, { ...webchatRoute, Provider: "webchat" }),
      opts: { images: [image] },
    });

    expect(result).toEqual({ text: "ok" });
    expect(vi.mocked(runReplyAgent)).toHaveBeenCalledOnce();
    const call = requireRunReplyAgentCall();
    expect(call.followupRun.images).toEqual([image]);
    expect(call?.followupRun.currentInboundContext?.text).toContain("webchat:local");
    expect(call?.followupRun.prompt).toContain("[User sent media without caption]");
  });

  it("normalizes second-based inbound timestamps before preparing user turns", async () => {
    await runPrepared({
      ...turn(
        "timestamped followup",
        { OriginatingChannel: "whatsapp", OriginatingTo: "+15550001", ChatType: "direct" },
        { Provider: "whatsapp" },
        { Timestamp: 1_710_000_000 },
      ),
    });

    const call = requireRunReplyAgentCall();
    expect(call.followupRun.userTurnTranscriptRecorder?.message).toMatchObject({
      role: "user",
      content: "timestamped followup",
      timestamp: 1_710_000_000_000,
    });
  });

  const quotedMediaCases = [
    "steer",
    "followup",
    "collect",
    "restored",
    "captionless",
    "direct",
    "described",
    "described-mixed",
    "described-edited",
    "notice",
    "notice-mixed",
    "notice-valid",
    "retry-described",
    "retry-notice",
    "notice-directive",
    "notice-directive-valid",
  ] as const;
  it.each(quotedMediaCases)("projects quoted attachments before %s persistence", async (mode) => {
    const key = `withdrawn-media-${mode}`;
    let withdrawn = mode === "restored";
    const entry = {
      messageId: "alice-photo",
      sender: "Alice",
      body: mode === "captionless" ? "" : "Caption",
    };
    const pending: QueuedGroupHistory = {
      owner: Symbol("quoted-media"),
      key,
      includesSender: () => true,
      own: [],
      carried: [],
      spare: 0,
      retainQueuedRows: () => (row) => row.body,
      replyTarget: {
        entry,
        original: "Quoted caption",
        snapshot: () =>
          withdrawn ? { messageId: "alice-photo", senderIds: ["alice"], body: null } : undefined,
        renderEdit: () => (withdrawn ? { quote: "Withdrawn quote" } : undefined),
      },
    };
    vi.mocked(buildInboundUserContext).mockReturnValue({
      text: "Quoted caption",
      hasHistory: false,
      pendingGroupHistory: pending,
    });
    const quoted = {
      path: "/tmp/alice-photo.png",
      contentType: "image/png",
      ...(mode === "direct" ? {} : { source: "quote" as const }),
      ...(mode === "notice-directive" || mode === "notice-directive-valid"
        ? { messageId: "alice-photo" }
        : {}),
    };
    const retry = mode === "retry-described" || mode === "retry-notice";
    const directive = mode === "notice-directive" || mode === "notice-directive-valid";
    const described =
      mode === "described" ||
      mode === "described-mixed" ||
      mode === "described-edited" ||
      mode === "retry-described";
    const notice =
      mode === "notice" ||
      mode === "notice-mixed" ||
      mode === "notice-valid" ||
      mode === "retry-notice" ||
      directive;
    const mixed = mode === "described-mixed" || mode === "notice-mixed";
    const marker = "[Image attachment could not be analyzed]";
    const userWords = "Describe this. Keep [Image] in my text." + (notice ? `\n\n${marker}` : "");
    const raw = (directive ? "/think high " : "") + userWords;
    let editedCaption =
      "Updated question. Keep [Image] in my text." + (notice ? `\n\n${marker}` : "");
    const media = [
      quoted,
      ...(mixed
        ? [
            {
              path: "/tmp/retained-photo.png",
              contentType: "image/png",
              source: "quote" as const,
              messageId: "other-photo",
            },
          ]
        : []),
    ];
    const outputs = described
      ? [
          {
            kind: "image.description" as const,
            attachmentIndex: 0,
            provider: "fixture",
            text: "WITHDRAWN_DETAIL",
          },
          ...(mixed
            ? [
                {
                  kind: "image.description" as const,
                  attachmentIndex: 1,
                  provider: "fixture",
                  text: "Retained description",
                },
              ]
            : []),
        ]
      : [];
    const body = formatMediaUnderstandingBody({ body: raw, outputs });
    const image = { type: "image" as const, data: "cXVvdGVk", mimeType: "image/png" };
    if (!described) {
      vi.mocked(resolveAgentTurnAttachments).mockResolvedValueOnce({
        attachments: [{ data: image.data, mediaType: image.mimeType }],
        attachmentIndexes: [0],
        recentHistoryImages: [],
      });
    }
    const input = turn(
      body,
      {
        OriginatingChannel: "whatsapp",
        OriginatingTo: "group@g.us",
        ChatType: "group",
        RawBody: raw,
        CommandBody: raw,
      },
      { Provider: "whatsapp", media, MediaUnderstanding: outputs },
      { media, MediaUnderstanding: outputs },
    );
    if (notice) {
      const { applyMediaUnderstanding } = await import("../../media-understanding/apply.js");
      const runner = await import("../../media-understanding/runner.js");
      const runCapability = vi
        .spyOn(runner, "runCapability")
        .mockImplementation(async ({ capability }) => ({
          decision: {
            capability,
            outcome: "failed",
            attachments: [],
            attachmentDispositions:
              capability === "image"
                ? {
                    0: { kind: "failed" },
                    ...(mixed ? { 1: { kind: "failed" as const, status: 503 } } : {}),
                  }
                : {},
          },
          outputs: [],
        }));
      try {
        await applyMediaUnderstanding({ ctx: input.ctx, cfg: {} });
      } finally {
        runCapability.mockRestore();
      }
      expect(input.ctx.agentText?.split(marker)).toHaveLength(3);
      expect(input.ctx.MediaUnderstanding).toEqual([]);
      Object.assign(input.sessionCtx, input.ctx, { BodyStripped: input.ctx.agentText });
    }
    let directiveParams: Partial<ReplyRunParams> = {};
    if (directive) {
      const { routeReplyDirectivesForTest } =
        await import("./get-reply-directives-routing.test-support.js");
      const { buildTestCtx } = await import("./test-ctx.js");
      const ctx = buildTestCtx({
        ...input.ctx,
        CommandAuthorized: true,
        Provider: "whatsapp",
        Surface: "whatsapp",
      });
      const sessionCtx = { ...ctx };
      const routed = await routeReplyDirectivesForTest(ctx, { sessionCtx });
      const levels = await routed.resolveModelLevels();
      expect(routed.directives).toMatchObject({ hasThinkDirective: true, thinkLevel: "high" });
      expect(sessionCtx.agentText).not.toContain("/think high");
      Object.assign(input.sessionCtx, sessionCtx);
      directiveParams = {
        directives: routed.directives,
        resolvedThinkLevel: levels.resolvedThinkLevel,
      };
    }
    await runPrepared({
      ...input,
      ...directiveParams,
      sessionKey: key,
      abortedLastRun: mode === "described-edited" || retry || mode === "notice-directive",
      opts:
        mode === "described-edited" || retry
          ? {
              turnAdoptionLifecycle: {
                admission: "exclusive",
                onAdopted: () => {},
                readQueuedEdit: async () => editedCaption,
              },
            }
          : undefined,
    });
    const source: InternalFollowupRun = requireRunReplyAgentCall().followupRun;
    const recorder = expectDefined(source.userTurnTranscriptRecorder, "quoted input recorder");
    await recorder.resolveMessage();
    expect(source.images ?? []).toEqual(described ? [] : [image]);
    if (retry) {
      const { createSteeredCliMessageInjection } =
        await import("../../agents/cli-runner/execute-plugin.steered-transcript.js");
      const cliHelpers = await import("../../agents/cli-runner/helpers.js");
      const loadImages = vi.spyOn(cliHelpers, "loadCliPromptImages").mockResolvedValue([]);
      const { MessageInjectionTargetUnavailableError } =
        await import("./message-injection-authority.js");
      const nativeQueue = vi.fn(async () => {
        throw new MessageInjectionTargetUnavailableError(
          "native turn closed before submission",
          "session_ended",
        );
      });
      const injection = createSteeredCliMessageInjection({
        getInjection: () => ({ isAvailable: () => true, queueMessage: nativeQueue }),
        signal: new AbortController().signal,
        context: {
          params: { runId: key, workspaceDir: source.run.workspaceDir },
          backendResolved: { id: "claude-cli" },
        },
      });
      const currentInboundContext: QueuedSteeringContext = {
        ...source.currentInboundContext,
        text: source.currentInboundContext?.text ?? "",
        refreshQueuedMessage: source.refreshQueuedMessage,
      };
      try {
        await expect(
          injection.queueMessage(
            requireRunReplyAgentCall().commandBody,
            {
              images: source.images,
              media: source.media,
              imageOrder: source.imageOrder,
              userTurnTranscriptRecorder: recorder,
              currentInboundContext,
            },
            () => {},
            "source-bound",
          ),
        ).rejects.toThrow("native turn closed before submission");
      } finally {
        loadImages.mockRestore();
      }
      expect(nativeQueue).toHaveBeenCalledOnce();
      expect(source.prompt).toContain(editedCaption);
      expect(source.prompt).toContain("previous agent run was interrupted");
      expect(recorder.hasPersisted()).toBe(false);
      editedCaption = "Final question. Keep [Image] in my text." + (notice ? `\n\n${marker}` : "");
    }
    const quoteRemains = mode === "notice-valid" || mode === "notice-directive-valid";
    withdrawn = mode !== "captionless" && !quoteRemains;
    if (notice && !retry) {
      const refreshed = await source.refreshQueuedMessage?.(
        mode === "notice-directive" ? requireRunReplyAgentCall().commandBody : source.prompt,
      );
      const recorded = await recorder.resolveMessage();
      expect(refreshed?.prompt?.split(marker)).toHaveLength(quoteRemains ? 3 : 2);
      expect(refreshed?.prompt).toContain(userWords);
      if (directive) {
        expect(refreshed?.prompt).not.toContain("/think high");
        if (withdrawn) {
          expect(refreshed?.prompt).toContain("previous agent run was interrupted");
        }
        expect(source.run.thinkLevel).toBe("high");
      }
      expect(recorded?.content).toBe(raw);
      if (mixed) {
        expect(refreshed?.prompt).toContain("[Image attachment could not be analyzed (HTTP 503)]");
        expect(JSON.stringify(recorded)).toContain("retained-photo.png");
      }
      if (withdrawn) {
        expect(refreshed?.attachments?.images).toEqual([]);
        expect(refreshed?.prompt).not.toContain("alice-photo.png");
        expect(JSON.stringify(recorded)).not.toContain("alice-photo.png");
      } else {
        expect(source.images).toEqual([image]);
        expect(refreshed?.prompt).toContain("alice-photo.png");
      }
      return;
    }
    if (mode === "captionless" || mode === "direct") {
      await source.refreshQueuedMessage?.(source.prompt);
      expect(source.images).toEqual([image]);
      expect(source.prompt).toContain("alice-photo.png");
      expect(await recorder.resolveMessage()).toHaveProperty("__openclaw.media", [
        expect.objectContaining({ path: "/tmp/alice-photo.png" }),
      ]);
      return;
    }
    if (mode === "described" || mode === "described-mixed" || mode === "described-edited") {
      const refreshed = await source.refreshQueuedMessage?.(
        mode === "described-edited" ? requireRunReplyAgentCall().commandBody : source.prompt,
      );
      if (mode === "described-edited") {
        expect(refreshed?.prompt).toContain("previous agent run was interrupted");
      }
      const recorded = await recorder.resolveMessage();
      for (const text of [refreshed?.prompt, refreshed?.transcriptPrompt, recorded?.content]) {
        expect(text).not.toContain("WITHDRAWN_DETAIL");
        expect(text).toContain(
          mode === "described-edited" ? "Updated question. Keep [Image] in my text." : raw,
        );
        if (mixed) {
          expect(text).toContain("Retained description");
        }
      }
      expect(JSON.stringify(recorded)).not.toContain("alice-photo.png");
      expect(refreshed?.prompt).not.toContain("alice-photo.png");
      return;
    }
    if (mode === "steer" || mode === "restored") {
      const refreshed = await source.refreshQueuedMessage?.(source.prompt);
      expect(refreshed?.attachments?.images).toEqual([]);
      expect(refreshed?.prompt).not.toContain("alice-photo.png");
      expect(await recorder.resolveMessage()).not.toHaveProperty("__openclaw.media");
      return;
    }
    await replaceSessionEntry(
      { agentId: "default", sessionKey: key, storePath: resolveSessionStorePathCore() },
      { sessionId: source.run.sessionId, updatedAt: 1 },
    );
    const queueMode = mode === "collect" ? "collect" : "followup";
    expect(enqueueFollowupRun(key, source, { mode: queueMode, debounceMs: 0 })).toBe(true);
    const others: FollowupRun[] = [];
    if (mode === "collect") {
      for (const validQuote of [false, true]) {
        vi.mocked(buildInboundUserContext).mockReturnValue({
          text: validQuote ? "Valid quote" : "",
          hasHistory: false,
          pendingGroupHistory: validQuote
            ? {
                ...pending,
                active: undefined,
                replyTarget: {
                  entry: { messageId: "other-photo", sender: "Carol", body: "" },
                  original: "Valid quote",
                  snapshot: () => undefined,
                  renderEdit: () => undefined,
                },
              }
            : undefined,
        });
        const retainedMedia = {
          path: validQuote ? "/tmp/valid-quote.png" : "/tmp/direct.png",
          contentType: "image/png",
          ...(validQuote ? { source: "quote" as const, messageId: "other-photo" } : {}),
        };
        vi.mocked(resolveAgentTurnAttachments).mockResolvedValueOnce({
          attachments: [{ data: validQuote ? "dmFsaWQ=" : "ZGlyZWN0", mediaType: "image/png" }],
          attachmentIndexes: [0],
          recentHistoryImages: [],
        });
        await runPrepared({
          ...turn(
            "Keep this photo",
            { OriginatingChannel: "whatsapp", OriginatingTo: "group@g.us", ChatType: "group" },
            { Provider: "whatsapp", media: [retainedMedia] },
            { media: [retainedMedia] },
          ),
          sessionKey: key,
          sessionId: source.run.sessionId,
        });
        const other = requireRunReplyAgentCall(-1).followupRun;
        expect(enqueueFollowupRun(key, other, { mode, debounceMs: 0 })).toBe(true);
        others.push(other);
      }
    }
    let submitted: InternalFollowupRun | undefined;
    let recorded: PersistedUserTurnMessage | undefined;
    getFollowupTurnTestState().execute.mockImplementationOnce(
      async ({ followupRun }: { followupRun: InternalFollowupRun }) => {
        submitted = followupRun;
        recorded = await followupRun.userTurnTranscriptRecorder?.resolveMessage();
        return { runId: key, outcome: { kind: "rejected", payload: { text: "done" } } };
      },
    );
    let failure: unknown;
    scheduleFollowupDrain(key, async (queued) => {
      try {
        await executeQueuedFollowupTurnForTest(queued, { runId: key, admit: true });
      } catch (error) {
        failure = error;
      }
    });
    await Promise.all(
      [source, ...others].map(
        (item) => expectDefined(item.controllerInput, "queued input").settlement.promise,
      ),
    );
    expect(failure).toBeUndefined();
    expect(getFollowupTurnTestState().execute).toHaveBeenCalledOnce();
    const followupRun = expectDefined(submitted, "submitted queued media");
    expect(followupRun.images).toEqual(
      mode === "collect"
        ? [
            { type: "image", data: "ZGlyZWN0", mimeType: "image/png" },
            { type: "image", data: "dmFsaWQ=", mimeType: "image/png" },
          ]
        : [],
    );
    expect(JSON.stringify({ prompt: followupRun.prompt, media: followupRun.media })).not.toContain(
      "alice-photo.png",
    );
    expect(JSON.stringify(recorded)).not.toContain("alice-photo.png");
    if (retry) {
      expect(followupRun.prompt).toContain("previous agent run was interrupted");
      for (const text of [followupRun.prompt, followupRun.transcriptPrompt, recorded?.content]) {
        expect(text).toContain(editedCaption);
        expect(text).not.toContain("WITHDRAWN_DETAIL");
        if (notice) {
          expect(typeof text === "string" ? text.split(marker) : []).toHaveLength(2);
        }
      }
    }
    expect(followupRun.currentInboundContext?.text).toContain("Withdrawn quote");
    expect(followupRun.currentInboundContext?.text).not.toContain("Quoted caption");
    if (mode === "collect") {
      expect(recorded).toHaveProperty("__openclaw.media", [
        expect.objectContaining({ path: "/tmp/direct.png" }),
        expect.objectContaining({ path: "/tmp/valid-quote.png" }),
      ]);
      expect(followupRun.mediaImageLayout?.slots).toEqual([
        { kind: "inline", factIndex: 0 },
        { kind: "inline", factIndex: 1 },
      ]);
    }
  });

  it("projects partially hydrated current images into the runner and transcript layout", async () => {
    const media = () => [
      { path: "/tmp/described-image.png", contentType: "image/png", workspaceDir: "/tmp" },
      { path: "/tmp/undescribed-image.png", contentType: "image/png", workspaceDir: "/tmp" },
    ];
    resolveSecondAttachment();

    const result = await runPrepared(
      turn(
        "describe this\n\n[Image]\nDescription:\na tiny dot image",
        webchatRoute,
        { Provider: "webchat", media: media() },
        {
          media: media(),
          MediaUnderstanding: [
            {
              kind: "image.description",
              attachmentIndex: 0,
              provider: "openai",
              model: "gpt-4o",
              text: "a tiny dot image",
            },
          ],
        },
      ),
    );

    expect(result).toEqual({ text: "ok" });
    expect(vi.mocked(runReplyAgent)).toHaveBeenCalledOnce();
    const { followupRun } = requireRunReplyAgentCall();
    expect(followupRun.images).toEqual([
      { type: "image", data: "c3ludGhldGlj", mimeType: "image/png" },
    ]);
    expect(followupRun.userTurnTranscriptRecorder?.message).toMatchObject({
      __openclaw: {
        mediaImageLayout: {
          slots: [{ kind: "inline", factIndex: 1 }],
          suppressedFactIndexes: [0],
        },
      },
    });
    expect(followupRun.imageOrder).toEqual(["inline"]);
    expect(followupRun.prompt).toContain("a tiny dot image");
  });

  it.each([false, true])(
    "keeps duplicate-path image positions after admission wait=%s",
    async (wait) => {
      const sharedPath = "/tmp/shared-media-index.png";
      const sessionId = "prepared-media-index-session";
      const queueSettings = await import("./queue/settings-runtime.js");
      vi.mocked(queueSettings.resolveQueueSettings)
        .mockReturnValueOnce({ mode: "interrupt" })
        .mockReturnValueOnce({ mode: "interrupt" });
      const previousRun = wait
        ? createOperation(sessionId, { target: preparedTarget(sessionId) })
        : undefined;
      previousRun?.setPhase("running");
      resolveSecondAttachment();
      const running = runPrepared({
        isNewSession: false,
        sessionId,
        ctx: {
          ...createInboundTurn("inspect both images", "webchat", "direct"),
          media: [
            { path: "/tmp/voice.ogg", contentType: "audio/ogg", transcribed: true },
            { path: sharedPath, contentType: "image/png" },
            { path: sharedPath, contentType: "image/png" },
          ],
        },
        sessionCtx: {
          ...createSessionTurn("inspect both images", "webchat", "direct"),
          SessionKey: "session-key",
          AgentId: "default",
        },
      });
      try {
        if (previousRun) {
          await vi.waitFor(() => expect(previousRun.abortSignal.aborted).toBe(true));
          previousRun.complete();
        }
        await expect(running).resolves.toEqual({ text: "ok" });
      } finally {
        previousRun?.complete();
        await running.catch(() => undefined);
      }

      const { followupRun } = requireRunReplyAgentCall();
      expect(followupRun.media).toHaveLength(2);
      expect(followupRun.media?.[0]).not.toHaveProperty("hydrationSuppressed");
      expect(followupRun).toMatchObject({
        media: [{ path: sharedPath }, { path: sharedPath, hydrationSuppressed: true }],
        mediaImageLayout: {
          slots: [{ kind: "inline", factIndex: 0 }],
          suppressedFactIndexes: [1],
        },
      });
      const recorded = followupRun.userTurnTranscriptRecorder?.message;
      expect(recorded).toHaveProperty("__openclaw.mediaImageLayout.slots", [
        { kind: "inline", factIndex: 1 },
        { kind: "offloaded", factIndex: 2 },
      ]);
      expect(recorded).not.toHaveProperty("__openclaw.mediaImageLayout.suppressedFactIndexes");
      expect(recorded).not.toHaveProperty(["__openclaw", "media", 2, "hydrationSuppressed"]);
    },
  );

  it("keeps /reset soft tails even when the bare reset prompt is empty", async () => {
    const result = await runPrepared({
      ctx: createInboundBody("/reset soft re-read persona files"),
      sessionCtx: {
        ...createSessionBody(""),
        Provider: "slack",
      },
      command: {
        ...(baseParams().command as Record<string, unknown>),
        commandBodyNormalized: "/reset soft re-read persona files",
        softResetTriggered: true,
        softResetTail: "re-read persona files",
      } as never,
      workspaceDir: "" as never,
    });

    expect(result).toEqual({ text: "ok" });
    const call = requireRunReplyAgentCall();
    expect(call?.followupRun.prompt).toContain("re-read persona files");
    expect(call?.replyThreadingOverride).toEqual({ implicitCurrentMessage: "deny" });
    expect(call.followupRun.originatingReplyThreading).toEqual({ implicitCurrentMessage: "deny" });
  });

  it("does not leave an active reply operation after auth preparation fails", async () => {
    const { resolveSessionAuthSelection } =
      await import("../../agents/auth-profiles/session-override.js");
    const sessionId = "reply-operation-auth-failure";
    const activeBefore = sessionQueries.listActiveSessionRunKeys().length;
    vi.mocked(resolveSessionAuthSelection).mockRejectedValueOnce(new Error("auth failed"));

    await expect(
      runPrepared({
        sessionId,
      }),
    ).rejects.toThrow("auth failed");

    expect(sessionQueries.listActiveSessionRunKeys().length).toBe(activeBefore);
  });

  it("routes a channel-configured interrupt through session-work admission", async () => {
    const runtime = await embeddedRuntime();
    const storePath = "/tmp/channel-interrupt-sessions.json";
    let embeddedRunActive = true;
    await useQueueMode("interrupt");
    vi.mocked(sessionQueries.resolveActiveSessionRunId).mockImplementation(() =>
      embeddedRunActive ? "session-embedded-only" : undefined,
    );
    vi.mocked(sessionQueries.isSessionRunActive).mockImplementation(() => embeddedRunActive);
    let releaseActiveAdmission = () => {};
    const activeAdmission = await beginSessionEffect({
      scope: storePath,
      identities: ["session-key", "session-embedded-only"],
      assertAllowed: () => {},
      onInterrupt: () => {
        releaseActiveAdmission();
      },
    });
    releaseActiveAdmission = () => {
      embeddedRunActive = false;
      activeAdmission.release();
    };

    try {
      await expect(
        runPrepared({ isNewSession: false, sessionId: "session-embedded-only", storePath }),
      ).resolves.toEqual({ text: "ok" });
    } finally {
      activeAdmission.release();
      vi.mocked(sessionQueries.resolveActiveSessionRunId).mockReturnValue(undefined);
      vi.mocked(sessionQueries.isSessionRunActive).mockReturnValue(false);
    }

    expect(runtime.abortEmbeddedAgentRun).not.toHaveBeenCalled();
    expect(sessionNativeRuntime.waitForSessionRunEnd).not.toHaveBeenCalled();
    expect(vi.mocked(runReplyAgent)).toHaveBeenCalledOnce();
  });
  it("refreshes goal context after interrupt admission waits", async () => {
    const inboundMeta = await import("./inbound-meta.js");
    const activeEntry: SessionEntry = {
      sessionId: "session-goal-interrupt",
      updatedAt: 1,
      goal: {
        schemaVersion: 1,
        id: "goal-interrupt",
        objective: "Finish the interrupted work",
        status: "active",
        createdAt: 1,
        updatedAt: 1,
        tokenStart: 0,
        tokenStartFresh: true,
        tokensUsed: 0,
        continuationTurns: 0,
      },
    };
    const completeEntry: SessionEntry = {
      ...activeEntry,
      goal: { ...activeEntry.goal!, status: "complete" },
    };
    await useQueueMode("interrupt");
    vi.mocked(inboundMeta.formatActiveGoalContext).mockImplementation((entry) =>
      entry?.goal?.status === "active" ? "Active goal: Finish the interrupted work" : undefined,
    );
    vi.mocked(inboundMeta.buildInboundUserContext).mockImplementation((_ctx, _envelope, entry) => ({
      text: entry?.goal?.status === "active" ? "Active goal: Finish the interrupted work" : "",
      hasHistory: false,
    }));
    const sessionStore = { "session-key": activeEntry };
    const target = captureSessionTarget({
      storeScope: "/tmp/openclaw-session-store.json",
      sessionKey: "session-key",
      incarnation: "session-goal-interrupt",
      agentId: "default",
    });
    const activeRun = createOperation("session-goal-interrupt", { target });
    activeRun.setPhase("running");
    activeRun.attachBackend({
      kind: "embedded",
      cancel: () => {
        sessionStore["session-key"] = completeEntry;
        activeRun.complete();
      },
    });
    const source = reserveSessionControllerSource("session-key", {
      policy: { mode: "interrupt" },
      target,
    });

    const runPromise = runPrepared({
      isNewSession: false,
      sessionId: "session-goal-interrupt",
      sessionEntry: activeEntry,
      sessionStore,
      storePath: "/tmp/openclaw-session-store.json",
      opts: bindReplySourceInput({}, source),
    });
    await expect(runPromise).resolves.toEqual({ text: "ok" });
    const call = requireRunReplyAgentCall(-1);
    expect(call.followupRun.currentInboundContext?.text ?? "").not.toContain("Active goal:");
    activeRun.complete();
  });

  it.each(
    (["interrupt", "reset"] as const).flatMap((kind) =>
      (["before", "during"] as const).flatMap((start) =>
        (["accepted", "refused"] as const).map((removal) => ({ kind, start, removal })),
      ),
    ),
  )(
    "keeps the running answer while Stop removes a newer $kind message, from $start preparation: $removal",
    async ({ kind, start, removal }) => {
      await useQueueMode(kind === "interrupt" ? "interrupt" : "followup");
      const sessionId = "session-held-interrupt";
      const storePath = "/tmp/openclaw-session-store.json";
      const target = captureSessionTarget({
        storeScope: storePath,
        sessionKey: "session-key",
        incarnation: sessionId,
        agentId: "default",
      });
      const activeRun = createOperation(sessionId, { target });
      activeRun.setPhase("running");
      const cancel = vi.fn(() => activeRun.complete());
      activeRun.attachBackend({ kind: "embedded", cancel });
      const input = reserveSessionControllerSource("session-key", {
        policy: { mode: "followup" },
        target,
      });
      let hold: ReturnType<typeof holdSessionControllerSourceWithdrawal> | undefined;
      const beginRemoval = () => {
        hold ??= holdSessionControllerSourceWithdrawal(input);
      };
      if (start === "before") {
        beginRemoval();
      }
      const queueWait = vi.mocked(preparedQueue.waitForPreparedReplyQueue);
      vi.mocked(runReplyAgent).mockClear();
      queueWait.mockClear();
      const reply = Promise.allSettled([
        runPrepared({
          resetTriggered: kind === "reset",
          isNewSession: false,
          sessionId,
          sessionEntry: { sessionId, updatedAt: 1 },
          storePath,
          opts: bindReplySourceInput(
            {
              onSessionPrepared: start === "during" ? beginRemoval : undefined,
            } as InternalGetReplyOptions,
            input,
          ),
        }),
      ]);
      try {
        await vi.waitFor(() =>
          expect(
            vi.mocked(runReplyAgent).mock.calls.length + queueWait.mock.calls.length,
          ).toBeGreaterThan(0),
        );
        if (removal === "accepted") {
          hold!.commit(new Error("removed"));
        }
        hold?.release();
        expect(cancel).not.toHaveBeenCalled();
        activeRun.complete();
        const [result] = await reply;
        if (removal === "refused") {
          expect(result).toEqual({ status: "fulfilled", value: { text: "ok" } });
          expect(vi.mocked(runReplyAgent)).toHaveBeenCalledOnce();
        }
      } finally {
        hold?.release();
        activeRun.complete();
        await reply;
      }
    },
  );

  it.each([false, true])(
    "interrupts other operations but preserves its own reset admission (owned: %s)",
    async (owned) => {
      const queueSettings = await import("./queue/settings-runtime.js");
      const runtime = await embeddedRuntime();
      vi.mocked(queueSettings.resolveQueueSettings).mockReturnValueOnce({ mode: "followup" });
      const sessionId = owned ? "session-reset-owner" : "session-active";
      vi.mocked(sessionQueries.resolveActiveSessionRunId).mockReturnValue(sessionId);
      const operation = createOperation(sessionId, { target: preparedTarget(sessionId) });
      if (!owned) {
        operation.attachBackend({
          kind: "embedded",
          cancel: () => operation.complete(),
        });
      }

      try {
        const result = await runPrepared({
          resetTriggered: true,
          isNewSession: true,
          sessionId: owned ? sessionId : "session-reset-new",
          sessionCtx: {
            ...baseParams().sessionCtx,
            SessionKey: "session-key",
            AgentId: "default",
          },
          ...(owned ? { opts: { replyOperation: operation } } : {}),
        });

        expect(result).toEqual({ text: "ok" });
        expect(runtime.abortEmbeddedAgentRun).not.toHaveBeenCalled();
        const call = requireRunReplyAgentCall();
        if (owned) {
          expect(call.replyOperation).toBe(operation);
          expect(operation.abortSignal.aborted).toBe(false);
        } else {
          expect(operation.result).toEqual({ kind: "aborted", code: "aborted_by_user" });
          expect(vi.mocked(runReplyAgent)).toHaveBeenCalledOnce();
          expect(call).toMatchObject({
            shouldSteer: false,
            shouldFollowup: false,
            resetTriggered: true,
          });
        }
      } finally {
        operation.complete();
        vi.mocked(sessionQueries.resolveActiveSessionRunId).mockReset().mockReturnValue(undefined);
      }
    },
  );

  it.each([
    ["message thread id", { MessageThreadId: "501.000" }],
    ["transport thread id", { TransportThreadId: "501.000" }],
  ] as const)(
    "queues same-session Slack DM turns instead of steering across Slack threads using %s",
    async (_label, threadContext) => {
      const { operation: activeRun } = await prepareActiveQueue("steer", {
        routeThreadId: "500.000",
      });

      try {
        await runPrepared({
          isNewSession: false,
          ...turn("second top-level DM", {
            ...createProviderSurface("slack"),
            ChatType: "direct",
            OriginatingChannel: "slack",
            OriginatingTo: "user:U1",
            ...threadContext,
          }),
        });
      } finally {
        activeRun.complete();
      }

      expect(requireRunReplyAgentCall(-1)).toMatchObject({
        shouldSteer: false,
        shouldFollowup: true,
        isActive: true,
        followupRun: { originatingThreadId: "501.000" },
      });
    },
  );

  it("does not queue a run behind its provided pre-dispatch reply operation", async () => {
    const operation = createOperation("session-pre-dispatch-owner");
    vi.mocked(sessionQueries.resolveActiveSessionRunId).mockReturnValue(
      "session-pre-dispatch-owner",
    );
    vi.mocked(sessionQueries.isSessionRunActive).mockReturnValue(true);

    try {
      await expect(
        runPrepared({
          isNewSession: false,
          sessionId: "session-pre-dispatch-owner",
          opts: { replyOperation: operation } as never,
        }),
      ).resolves.toEqual({ text: "ok" });

      const call = requireRunReplyAgentCall(-1);
      expect(call.replyOperation).toBe(operation);
      expect(vi.mocked(sessionQueries.isSessionRunActive)).not.toHaveBeenCalled();
    } finally {
      operation.complete();
      vi.mocked(sessionQueries.resolveActiveSessionRunId).mockReset().mockReturnValue(undefined);
      vi.mocked(sessionQueries.isSessionRunActive).mockReset().mockReturnValue(false);
    }
  });

  it.each(["rollover", "discovered"] as const)(
    "rebinds a pre-dispatch reply operation to the %s session",
    async (kind) => {
      const operation = createOperation(
        kind === "rollover" ? "session-before-rollover" : "provisional-session",
      );
      const sessionId = kind === "rollover" ? "session-after-rollover" : "existing-session";
      try {
        await expect(
          runPrepared({
            ...(kind === "rollover"
              ? { isNewSession: true, sessionId }
              : {
                  isNewSession: false,
                  sessionEntry: undefined,
                  sessionId: undefined,
                  sessionStore: { "session-key": { sessionId, updatedAt: 1 } },
                  storePath: "/tmp/sessions.json",
                }),
            opts: { replyOperation: operation } as never,
          }),
        ).resolves.toEqual({ text: "ok" });
        const call = requireRunReplyAgentCall(-1);
        expect(operation.sessionId).toBe(sessionId);
        expect(call.replyOperation).toBe(operation);
        expect(call.followupRun.run.sessionId).toBe(sessionId);
      } finally {
        operation.complete();
      }
    },
  );

  it("keeps route and dispatch system events queued when busy admission returns", async () => {
    vi.useFakeTimers();
    await useActualSystemEventDrain();
    await useQueueMode("interrupt");
    const routeSessionKey = "agent:main:slack:channel:c123";
    const dispatchSessionKey = `${routeSessionKey}:thread:123.456`;
    const cfg = createConfig();
    const storePath = resolveSessionStorePathCore(undefined, { agentId: "main" });
    let resolveCancelled!: () => void;
    const cancelled = new Promise<void>((resolve) => {
      resolveCancelled = resolve;
    });
    enqueueSystemEvent("Slack reaction added: :eyes:", { sessionKey: routeSessionKey });
    enqueueSystemEvent("Slack message in #claw-test from Alice", {
      sessionKey: dispatchSessionKey,
    });
    const previousTarget = captureSessionTarget({
      storeScope: storePath,
      sessionKey: dispatchSessionKey,
      incarnation: "session-before-wait",
      agentId: "main",
    });
    const previousRun = createReplyOperation({
      sessionId: "session-before-wait",
      sessionKey: dispatchSessionKey,
      resetTriggered: false,
      target: previousTarget,
    });
    previousRun.setPhase("running");
    previousRun.attachBackend({ kind: "embedded", cancel: resolveCancelled });
    const source = reserveSessionControllerSource(dispatchSessionKey, {
      policy: { mode: "interrupt" },
      target: previousTarget,
    });

    try {
      const runPromise = runPrepared({
        agentId: "main",
        cfg,
        isNewSession: false,
        sessionId: "session-before-wait",
        sessionKey: dispatchSessionKey,
        storePath,
        opts: bindReplySourceInput(
          withReplySystemEventContext({}, { sessionKey: routeSessionKey }),
          source,
        ),
        provider: "",
        model: "",
        resolvedThinkLevel: "off",
      });

      const assertion = expect(runPromise).resolves.toEqual({
        text: "⚠️ Previous run is still shutting down. Please try again in a moment.",
      });
      await cancelled;
      await vi.advanceTimersByTimeAsync(15_000);
      await assertion;
      expect(vi.mocked(runReplyAgent)).not.toHaveBeenCalled();
      expect(peekSystemEventEntries(routeSessionKey).map((event) => event.text)).toEqual([
        "Slack reaction added: :eyes:",
      ]);
      expect(peekSystemEventEntries(dispatchSessionKey).map((event) => event.text)).toEqual([
        "Slack message in #claw-test from Alice",
      ]);
    } finally {
      previousRun.complete();
    }
  });
  it("runs bare mention replies when the reply target is the current-turn context", async () => {
    mockInboundUserContext(
      jsonContext("Reply target of current user message:", {
        sender_label: "Bot",
        body: "quoted status body",
      }),
    );

    const result = await runPrepared({
      ...turn("", {
        ...createProviderSurface("telegram"),
        ChatType: "group",
        RawBody: "@bot",
        CommandBody: "@bot",
        ReplyToBody: "quoted status body",
        ReplyToSender: "Bot",
      }),
      command: {
        ...baseParams().command,
        rawBodyNormalized: "@bot",
        commandBodyNormalized: "",
      } as never,
    });

    expect(result).toEqual({ text: "ok" });
    const call = requireRunReplyAgentCall(-1);
    expect(call?.transcriptCommandBody).toBe("");
    expect(call?.followupRun.prompt).toBe("");
    expect(call?.followupRun.transcriptPrompt).toBe("");
    expect(call?.followupRun.currentInboundContext?.text).toContain(
      "Reply target of current user message",
    );
    expect(call?.followupRun.currentInboundContext?.text).toContain("quoted status body");
  });

  it("persists the external reply label separately from the inbound text and transport target", async () => {
    const externalReply = { channelLabel: "Nextcloud", messageId: "41" };
    await runPrepared({
      ...turn("My reply", {
        ...createProviderSurface("nextcloud-talk"),
        OriginatingChannel: "nextcloud-talk",
        MessageSid: "42",
        ChatType: "group",
        ExternalReply: externalReply,
      }),
    });
    const { userTurnTranscriptRecorder } = requireRunReplyAgentCall(-1).followupRun;
    const message = userTurnTranscriptRecorder?.message;
    expect(message).toMatchObject({
      role: "user",
      content: "My reply",
      __openclaw: { externalReply, transport: { channel: "nextcloud-talk", messageId: "42" } },
    });
    expect(message).not.toHaveProperty("__openclaw.replyToId");
    expect(message).not.toHaveProperty("__openclaw.transport.replyToId");
  });

  it("runs room events as contextual events instead of direct user prompts", async () => {
    mockInboundUserContext(
      [
        "Conversation info:\nroom metadata",
        "Conversation context (chronological, selected for current message):\n#35675 obviyus ->#35674: Are you fr fr",
      ].join("\n\n"),
      true,
    );

    await runPrepared({
      opts: { sourceReplyDeliveryMode: "message_tool_only" },
      cfg: { agents: { defaults: { silentReply: { group: "disallow" } } } },
      ...turn(
        "No wtf",
        {
          ...createProviderSurface("telegram"),
          OriginatingChannel: "telegram",
          OriginatingTo: "-100123",
          ChatType: "group",
          InboundEventKind: "room_event",
          WasMentioned: true,
        },
        {
          media: [{ contentType: "audio/ogg" }],
          MessageSid: "35676",
          MessageSidFull: "  ",
          SenderName: "Keśava",
          AmbientTranscriptWatermarkKey: '["telegram","","-100123",""]',
          AmbientTranscriptMessageId: "35676",
          AmbientTranscriptTimestampMs: 1_710_000_000_000,
        },
      ),
      storePath: "/tmp/openclaw-session-store.json",
    });

    const call = requireRunReplyAgentCall(-1);
    expectTurnText(call, "#35676 Keśava: No wtf");
    expect(call.followupRun).toMatchObject({
      currentInboundEventKind: "room_event",
      currentInboundAudio: true,
      run: { sourceReplyDeliveryMode: "message_tool_only", terminalReplyExpectation: "optional" },
    });
    const { run, userTurnTranscriptRecorder, currentInboundContext } = call.followupRun;
    expect(run.suppressNextUserMessagePersistence).toBeUndefined();
    expect(run.suppressTranscriptOnlyAssistantPersistence).toBe(true);
    expect(userTurnTranscriptRecorder?.message).toEqual({
      role: "user",
      content: "#35676 Keśava: No wtf",
      idempotencyKey: buildChannelSourceTurnId({
        provider: "telegram",
        conversationId: "-100123",
        messageId: "35676",
      }),
      timestamp: expect.any(Number),
      __openclaw: {
        requesterOrigin: {
          sessionKey: "session-key",
          messageProvider: "telegram",
          chatType: "group",
          senderName: "Keśava",
          senderId: undefined,
          operatorProfileId: undefined,
        },
        senderIsOwner: false,
        senderName: "Keśava",
        transport: {
          channel: "telegram",
          conversationRef: expect.stringMatching(/^conv_[a-f0-9]{32}$/),
          messageId: "35676",
        },
      },
    });
    userTurnTranscriptRecorder?.markRuntimePersisted({
      role: "user",
      content: "#35676 Keśava: No wtf",
      timestamp: 1_710_000_000_000,
    });
    expect(updateAmbientTranscriptWatermarkMock).toHaveBeenCalledWith({
      storePath: "/tmp/openclaw-session-store.json",
      sessionKey: "session-key",
      key: '["telegram","","-100123",""]',
      messageId: "35676",
      timestampMs: 1_710_000_000_000,
      expectedSessionId: expect.any(String),
    });
    expect(currentInboundContext?.text).toContain("#35675 obviyus ->#35674: Are you fr fr");
    expect(currentInboundContext?.text).toContain("[OpenClaw room event]");
    expect(currentInboundContext?.text).toContain(ROOM_EVENT_MESSAGE_TOOL_DIRECTIVE);
    expect(currentInboundContext?.text).not.toContain("visible_reply_contract:");
    expect(currentInboundContext?.text).not.toContain("Current event:");
  });

  it.each([
    { kind: "room_event", mode: "steer" },
    { kind: "user_request", mode: "collect" },
    { kind: "room_event", mode: "interrupt" },
  ] as const)("preserves queued $kind ownership in $mode mode", async ({ kind, mode }) => {
    const { runtime: embeddedAgentRuntime } = await prepareActiveQueue(mode);
    const abortController = new AbortController();
    const sourceAbortController = new AbortController();
    const operatorController = new AbortController();
    const operatorAuthority = runFixtures.createTestOperatorAuthority({
      profileId: "guest",
      scopes: ["operator.write"],
      signal: operatorController.signal,
    });
    const isUserRequest = kind === "user_request";
    mockInboundUserContext(isUserRequest ? "user request context" : "room context");
    await runPrepared({
      ...(mode === "interrupt"
        ? {}
        : {
            opts: {
              abortSignal: abortController.signal,
              ...(isUserRequest
                ? { operatorAuthority }
                : { queuedFollowupAbortSignal: sourceAbortController.signal }),
            },
          }),
      ...turn(
        isUserRequest ? "@bot keep this" : "ambient",
        { ...createProviderSurface("telegram"), ChatType: "group" },
        { InboundEventKind: kind, MessageSid: isUserRequest ? "994" : "993", SenderName: "Alice" },
      ),
    });
    const call = requireRunReplyAgentCall(-1);
    expect(call.shouldFollowup).toBe(true);
    expect(call.isActive).toBe(true);
    if (mode === "interrupt") {
      expect(call.shouldSteer).toBe(false);
      expect(call.resolvedQueue.mode).toBe("interrupt");
      expect(embeddedAgentRuntime.abortEmbeddedAgentRun).not.toHaveBeenCalled();
      expect(sessionNativeRuntime.waitForSessionRunEnd).not.toHaveBeenCalled();
    } else {
      expect(call.followupRun.currentInboundEventKind).toBe(kind);
      expect(call.followupRun.abortSignal).toBe(
        isUserRequest ? undefined : sourceAbortController.signal,
      );
      if (isUserRequest) {
        expect(call.followupRun.operatorAuthority).toBe(operatorAuthority);
        abortController.abort();
        expect(resolveFollowupAbortSignal(call.followupRun)?.aborted).toBe(false);
        operatorController.abort();
        expect(resolveFollowupAbortSignal(call.followupRun)?.aborted).toBe(true);
      }
    }
  });

  it("keeps webchat room events on automatic source delivery", async () => {
    await runPrepared({
      opts: { sourceReplyDeliveryMode: "automatic" },
      ...turn(
        "webchat prompt",
        { ...createProviderSurface("webchat"), ChatType: "direct" },
        {
          InboundEventKind: "room_event",
          MessageSid: "webchat-room-event",
          SenderName: "Operator",
        },
      ),
    });

    const { followupRun } = requireRunReplyAgentCall(-1);
    expect(followupRun.run.sourceReplyDeliveryMode).toBe("automatic");
    expect(followupRun.currentInboundContext?.text).not.toContain(
      "visible_reply_contract: message_tool_only",
    );
  });

  it.each([
    ["report", "result-required"],
    ["unrelated", "optional"],
  ] as const)(
    "restores the reply expectation for recovered command %s",
    async (execSourceRunId, expected) => {
      await runPrepared({
        isNewSession: false,
        sessionEntry: {
          sessionId: "report-session",
          updatedAt: 1,
          lastRunId: "report",
          status: "failed",
          suppressErrorNotice: true,
        },
        opts: {
          internalEventExecution: { execSourceRunId, onStarted: vi.fn(), onTerminal: vi.fn() },
        },
        ...turn("The report was interrupted.", {
          ...createProviderSurface("webchat"),
          InternalTurnSource: "event",
          InputProvenance: { kind: "internal_system", sourceTool: "exec", runId: execSourceRunId },
        }),
      });
      expect(requireRunReplyAgentCall(-1).followupRun.run.terminalReplyExpectation).toBe(expected);
    },
  );

  it.each(["background-task", "exec-event"])(
    "keeps event metadata private and preserves %s provenance",
    async (sourceTool) => {
      const eventPrompt = "Check the completed background task.";
      const syntheticConversationInfo =
        'Conversation info:\n```json\n{"chat_id":"discord:channel-123"}\n```';
      mockInboundUserContext(syntheticConversationInfo);

      await runPrepared({
        opts: { internalEventExecution: { onStarted: vi.fn(), onTerminal: vi.fn() } },
        ...turn(
          eventPrompt,
          {
            InternalTurnSource: "event",
            ChatType: "direct",
            OriginatingChannel: "discord",
            OriginatingTo: "discord:channel-123",
          },
          {},
          {
            InputProvenance: { kind: "internal_system", sourceTool },
          },
        ),
      });

      const call = requireRunReplyAgentCall(-1);
      expect(call?.commandBody).toContain(eventPrompt);
      expect(call?.followupRun.prompt).toContain(eventPrompt);
      expect(call?.followupRun.prompt).not.toContain(syntheticConversationInfo);
      expect(buildInboundUserContext).not.toHaveBeenCalled();
      expect(call?.sessionCtx).toMatchObject({
        OriginatingChannel: "discord",
        OriginatingTo: "discord:channel-123",
      });
      expect(call?.transcriptCommandBody).toBe(eventPrompt);
      expect(call?.followupRun.transcriptPrompt).toBe(eventPrompt);
      expect(call?.followupRun.userTurnTranscriptRecorder?.message).toMatchObject({
        provenance: { kind: "internal_system", sourceTool },
      });
    },
  );

  it.each([
    ["discord", "channel-1", "slack", "C999", undefined, false],
    ["telegram", "-100111", "telegram", "-100111", 42, true],
  ] as const)(
    "uses stored %s/%s facts only for a matching live %s/%s route",
    async (baseChannel, baseTo, liveChannel, liveTo, threadId, usesBaseSession) => {
      vi.mocked(buildSourceConversationContexts).mockImplementation(({ sessionCtx }) =>
        conversationModes(
          ["group", sessionCtx.Provider, sessionCtx.ChatType, sessionCtx.GroupChannel].join(":"),
        ),
      );
      const baseSessionKey = `agent:main:${baseChannel}:guild-1:${baseTo}`;
      const baseSessionEntry: SessionEntry = {
        sessionId: "base-session",
        updatedAt: 1,
        groupActivation: "always",
        chatType: "channel",
        groupId: "guild-1",
        groupChannel: "#ops",
        delivery: normalizeSessionDeliveryState({
          context: { channel: baseChannel, to: baseTo, accountId: "work", threadId },
          origin: {
            provider: baseChannel,
            surface: baseChannel,
            chatType: "channel",
            to: baseTo,
            accountId: "work",
          },
        }),
      };
      const route: ReplyRunParams["ctx"] = {
        OriginatingChannel: liveChannel,
        OriginatingTo: liveTo,
        MessageThreadId: threadId,
        AccountId: "work",
        ChatType: "channel",
        InternalTurnSource: "cron",
      };
      await runPrepared({
        conversation: prepareReplyConversation({ ctx: route, sessionEntry: baseSessionEntry }),
        opts: {},
        defaultActivation: "mention",
        isNewSession: false,
        systemSent: true,
        sessionStore: { [baseSessionKey]: baseSessionEntry },
        ctx: {
          ...createInboundBody("scheduled wake"),
          ...route,
          SessionKey: `${baseSessionKey}:cron`,
        },
        sessionCtx: { ...createSessionBody("scheduled wake"), ...route },
        sessionEntry: {
          sessionId: "isolated-session",
          updatedAt: 1,
          systemSent: true,
        },
      });
      const expectedGroupChannel = usesBaseSession ? "#ops" : undefined;
      const call = requireRunReplyAgentCall(-1);
      expect(buildSourceConversationContexts).toHaveBeenCalledWith(
        expect.objectContaining({
          group: {
            activation: usesBaseSession ? "always" : undefined,
            defaultActivation: "mention",
          },
        }),
      );
      expect(vi.mocked(buildInboundMetaSystemPrompt).mock.calls[0]?.[0]).toMatchObject({
        Provider: liveChannel,
        Surface: liveChannel,
        ChatType: "channel",
        AccountId: "work",
      });
      expect(call.followupRun.run.chatType).toBe("channel");
      expect(call.followupRun.run.extraSystemPromptStatic).toBe(
        ["group", liveChannel, "channel", expectedGroupChannel].join(":"),
      );
      expect(call.followupRun.originatingChannel).toBe(liveChannel);
      expect(call.followupRun.originatingTo).toBe(liveTo);
    },
  );

  it("keeps CLI binding facts stable across room-event, primary, and cron assembly", async () => {
    const stableMode = "message_tool_only";
    const expectedPrompt = "group:telegram:group:message_tool_only";
    vi.mocked(buildSourceConversationContexts).mockImplementation(({ sessionCtx }) => {
      const prefix = ["group", sessionCtx.Provider, sessionCtx.ChatType].join(":");
      return conversationModes(`${prefix}:automatic`, `${prefix}:message_tool_only`);
    });
    const cfg = createConfig({ messages: { visibleReplies: "message_tool" } });
    const sessionEntry = createTelegramGroupSession();
    const stableOptions: ReplyRunParams["opts"] = {
      sourceReplyDeliveryMode: stableMode,
      sessionPromptSourceReplyDeliveryMode: stableMode,
    };
    for (const kind of ["room_event", "primary", "cron"] as const) {
      const isWake = kind === "cron";
      const messageId = kind === "room_event" ? "msg-1" : "msg-2";
      await runPrepared({
        cfg,
        opts: { ...stableOptions },
        isNewSession: false,
        systemSent: true,
        sessionEntry,
        ...turn(
          isWake ? "scheduled wake" : "@bot check this",
          isWake
            ? { InternalTurnSource: kind }
            : { ...createProviderSurface("telegram"), ChatType: "group", MessageSid: messageId },
          kind === "room_event" ? { InboundEventKind: kind } : {},
          isWake ? { SessionKey: "agent:main:telegram:-100123" } : {},
        ),
      });
    }

    const roomEvent = requireRunReplyAgentCall(0).followupRun;
    const primary = requireRunReplyAgentCall(1).followupRun.run;
    const cron = requireRunReplyAgentCall(2).followupRun.run;
    expect(roomEvent.run.sourceReplyDeliveryMode).toBe("message_tool_only");
    expect(primary.sourceReplyDeliveryMode).toBe(stableMode);
    expect(cron.sourceReplyDeliveryMode).toBe(stableMode);
    expect(roomEvent.run.extraSystemPrompt).toBe(expectedPrompt);
    expect(roomEvent.currentInboundContext?.text).toContain(
      "You were not explicitly tagged or mentioned in this room event",
    );
    for (const prepared of [roomEvent.run, primary, cron]) {
      expect(prepared.extraSystemPromptStatic).toBe(expectedPrompt);
      expect(prepared.cliSessionBindingFacts).toEqual({
        extraSystemPromptStatic: expectedPrompt,
        sourceReplyDeliveryMode: stableMode,
      });
    }
  });

  it.each(["originless", "message-tool-denied"] as const)(
    "resolves automatic synthetic stable facts for %s sessions",
    async (kind) => {
      const originless = kind === "originless";
      if (originless) {
        vi.mocked(buildSourceConversationContexts).mockReturnValue(
          conversationModes("direct-context"),
        );
        resolveAgentHarnessDeliveryDefaultsMock.mockClear();
      } else {
        vi.mocked(buildSourceConversationContexts).mockReturnValue(
          conversationModes("group:automatic", "group:message_tool_only"),
        );
      }
      await runPrepared({
        cfg: createConfig(
          !originless
            ? { messages: { visibleReplies: "message_tool" }, tools: { deny: ["message"] } }
            : {},
        ),
        opts: {},
        isNewSession: false,
        systemSent: true,
        sessionEntry: originless
          ? { sessionId: "session-internal", updatedAt: 1, systemSent: true, chatType: "direct" }
          : createTelegramGroupSession(),
        ...turn(
          "scheduled wake",
          {
            InternalTurnSource: "event",
            InputProvenance: { kind: "internal_system", sourceTool: "background-task" },
          },
          originless ? { ChatType: "direct" } : {},
          { SessionKey: originless ? "agent:main:main" : "agent:main:telegram:-100123" },
        ),
      });
      expect(
        requireRunReplyAgentCall().followupRun.run.cliSessionBindingFacts?.sourceReplyDeliveryMode,
      ).toBe("automatic");
      if (originless) {
        expect(
          resolveAgentHarnessDeliveryDefaultsMock.mock.calls.map(([params]) => ({
            provider: params.provider,
            modelId: params.modelId,
          })),
        ).toEqual([{ provider: "anthropic", modelId: "claude-opus-4-1" }]);
      }
    },
  );

  it("keeps group intro in the session-stable CLI prompt after turn one", async () => {
    vi.mocked(buildSourceConversationContexts).mockReturnValue(
      conversationModes("group:telegram:group:automatic\n\nintro:mention"),
    );
    const sessionEntry = createTelegramGroupSession();
    const opts: ReplyRunParams["opts"] = {
      sourceReplyDeliveryMode: "automatic",
      sessionPromptSourceReplyDeliveryMode: "automatic",
    };

    await runPrepared({
      opts: { ...opts },
      isNewSession: true,
      systemSent: false,
      sessionEntry,
      ...turn("@bot first", { ...createProviderSurface("telegram"), ChatType: "group" }),
    });
    await runPrepared({
      opts: { ...opts },
      isNewSession: false,
      systemSent: true,
      sessionEntry,
      ...turn("second", { ...createProviderSurface("telegram"), ChatType: "group" }),
    });

    const firstRun = requireRunReplyAgentCall(0).followupRun.run;
    const secondRun = requireRunReplyAgentCall(1).followupRun.run;
    expect(firstRun.extraSystemPromptStatic).toBe(
      "group:telegram:group:automatic\n\nintro:mention",
    );
    expect(secondRun.extraSystemPromptStatic).toBe(firstRun.extraSystemPromptStatic);
    expect(secondRun.cliSessionBindingFacts).toEqual(firstRun.cliSessionBindingFacts);
  });

  registerQueuedReplyRoutingCases(async (overrides) => {
    await runPrepared(overrides);
    return requireRunReplyAgentCall().followupRun;
  });

  it("keeps cross-channel cron reply policy independent of remembered chat type", async () => {
    for (const liveChatType of [undefined, "direct"] as const) {
      vi.mocked(runReplyAgent).mockClear();
      const route = {
        InternalTurnSource: "cron" as const,
        OriginatingChannel: "slack" as const,
        OriginatingTo: "user:U1",
        ChatType: liveChatType,
      };
      await runPrepared({
        cfg: createConfig({
          channels: {
            slack: {
              replyToMode: "all",
              replyToModeByChatType: { channel: "off", direct: "first" },
            },
          },
        }),
        opts: {},
        ...turn("scheduled wake", route),
        sessionEntry: {
          sessionId: "session-1",
          updatedAt: 1,
          chatType: "channel",
          delivery: normalizeSessionDeliveryState({
            context: { channel: "discord", to: "channel:remembered" },
          }),
        },
      });

      const call = requireRunReplyAgentCall();
      expect(call.followupRun.originatingChannel).toBe("slack");
      expect(call.followupRun.originatingChatType).toBe(liveChatType);
      expect(call.followupRun.run.chatType).toBe(liveChatType);
      expect(call.followupRun.originatingReplyToMode).toBe(liveChatType ? "first" : "all");
    }
  });

  it("includes route system events in a thread-scoped turn", async () => {
    await useActualSystemEventDrain();
    enqueueSystemEvent("Slack reaction added: :eyes:", {
      sessionKey: "agent:main:slack:channel:c123",
    });
    enqueueSystemEvent("Slack message in #claw-test from Alice", {
      sessionKey: "agent:main:slack:channel:c123:thread:123.456",
    });

    await runPrepared({
      agentId: "main",
      ctx: createInboundBody("report queued reactions"),
      opts: withReplySystemEventContext({}, { sessionKey: "agent:main:slack:channel:c123" }),
      provider: "",
      model: "",
      resolvedThinkLevel: "off",
      sessionKey: "agent:main:slack:channel:c123:thread:123.456",
    });

    const followupRun = requireRunReplyAgentCall().followupRun;
    const context = followupRun.currentInboundContext;
    expect(followupRun.prompt).toBe("A new session was started via /new or /reset.");
    for (const event of [
      "Slack reaction added: :eyes:",
      "Slack message in #claw-test from Alice",
    ]) {
      expect(context?.text).toContain(event);
      expect(context?.fragments).toContainEqual({
        kind: "conversation-data",
        text: expect.stringContaining(event),
      });
      expect(followupRun.transcriptPrompt).not.toContain(event);
    }
    expect(peekSystemEventEntries("agent:main:slack:channel:c123")).toStrictEqual([]);
    expect(peekSystemEventEntries("agent:main:slack:channel:c123:thread:123.456")).toStrictEqual(
      [],
    );
  });

  it.each(["assigned", "session-internal"] as const)(
    "selects the session personal profile, never the incoming participant: %s",
    async (kind) => {
      const params = ownerParams();
      params.sessionEntry = {
        sessionId: "session-owner-profile",
        updatedAt: 1,
        createdActor: { type: "human", source: "profile", id: "alice" },
        ...(kind === "assigned"
          ? { owner: { actor: { type: "human" as const, id: "carol" } } }
          : {}),
      };
      prepareSessionParticipantInput(params.ctx, { type: "profile", id: "bob" });
      params.ctx.SenderId = "bob";
      if (kind === "session-internal") {
        params.sessionCtx.InputProvenance = { kind: "internal_system", sourceTool: "fixture" };
      }
      await runPreparedReply(params);
      expect(requireRunReplyAgentCall().followupRun.run.bootstrapUserProfileId).toBe(
        kind === "session-internal" ? "alice" : "carol",
      );
    },
  );

  it("preserves first-token think hint with separate system event context", async () => {
    vi.mocked(drainFormattedSystemEvents).mockResolvedValueOnce("System: [t] Node connected.");

    const code = "Run  this:\r\n    if True:\r\n        print('a  b')";
    await runPrepared({
      ctx: createInboundBody(`low ${code}`),
      sessionCtx: createSessionBody(`low ${code}`),
      resolvedThinkLevel: undefined,
    });

    const call = requireRunReplyAgentCall();
    expect(call.followupRun.run.thinkLevel).toBe("low");
    expect(call.followupRun.run.thinkLevelOverride).toBe("low");
    expect(call.commandBody).toBe(code);
    expect(call.commandBody).not.toMatch(/^low\b/);
    expect(call.followupRun.prompt).toBe(`low ${code}`);
    const context = call.followupRun.currentInboundContext;
    expect(context?.text).toContain("System: [t] Node connected.");
    expect(context?.fragments).toContainEqual({
      kind: "conversation-data",
      text: "System: [t] Node connected.",
    });
  });

  it("records default thinking origin when the directive clears the level", async () => {
    const params = ownerParams();
    params.directives = {
      ...params.directives,
      hasThinkDirective: true,
      thinkLevel: undefined,
      clearThinkLevel: true,
    };
    params.resolvedThinkLevel = undefined;
    await runPreparedReply(params);
    expect(requireRunReplyAgentCall().followupRun.run.thinkLevelOverride).toBe("default");
  });

  registerSystemEventAdmissionCases({ runPrepared, requireRunReplyAgentCall });
});
