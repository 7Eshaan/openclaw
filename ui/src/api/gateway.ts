import {
  ConnectErrorDetailCodes,
  DEFAULT_PREAUTH_HANDSHAKE_TIMEOUT_MS,
  DEFAULT_GATEWAY_REQUEST_TIMEOUT_MS as DEFAULT_TIMEOUT_MS,
  GatewayProtocolRequestTimeoutError as RpcTimeout,
  GATEWAY_CLIENT_NAMES,
  GatewayProtocolClient,
  GatewayProtocolRequestError,
  isGatewayProtocolResponseError,
  LONG_OPERATION_RECEIPTS,
  type GatewayProtocolRequestOptions,
  type EventFrame,
  shouldRetryGatewayWithDeviceToken,
  resolveGatewayStartupRetryAfterMs,
  readMissingScopeErrorDetails,
  readPairingConnectErrorDetails,
} from "@openclaw/gateway-client/browser";
import type {
  GatewayScopeUpgrade,
  ScopeUpgradeBinding,
} from "@openclaw/gateway-client/scope-upgrade";
import { isRecord } from "@openclaw/normalization-core/record-coerce";
import {
  FIRST_REPLY_TIMEOUT_MS,
  isLongOperationRequest,
} from "../../../packages/gateway-protocol/src/long-operation-receipts.ts";
import {
  CONTROL_UI_HANDSHAKE_TIMEOUT_MS,
  CONTROL_UI_OPERATOR_SCOPES,
  CONTROL_UI_ROLE_REFRESH_CAP,
  SESSION_REPLY_PARTS,
} from "../../../src/gateway/control-ui-bootstrap-contract.js";
import { resolveBootRecordAuth } from "../app/boot-record.ts";
import { reportBrowserAccessDenied } from "../app/browser-http.ts";
import { trackForegroundActivity } from "../app/foreground-activity.ts";
import { NativeGatewayAuthUnavailableError } from "../app/native-gateway-auth-contract.ts";
import { isNativeMobileHost } from "../app/native-web-chrome.ts";
import { isRemoteControlUiIngress } from "../app/remote-ingress.ts";
import { formatConnectionErrorSummary } from "../lib/connection-error.ts";
import { clearDeviceAuthToken, storeDeviceAuthToken } from "../lib/nodes/index.ts";
import { listen } from "../lib/reactive/listener.ts";
import { listSessionPlacementRecoveryStorageKeys } from "../lib/sessions/session-placement-recovery-storage-scope.ts";
import { generateUUID } from "../lib/uuid.ts";
import {
  createBrowserGatewaySocket,
  SessionReplyParts,
  startGatewayProbe,
} from "./gateway-browser-socket.ts";
import { GatewayChatEvents } from "./gateway-chat-events.ts";
import {
  GatewayRequestError,
  isTrustedRetryEndpoint,
  notifyBrowserWebSocketError,
  resolveBrowserGatewayClose,
  resolveGatewayErrorDetailCode,
  toGatewayErrorInfo,
} from "./gateway-connect-errors.ts";
import {
  browserGatewayClientName,
  buildBrowserGatewayConnectPlan,
  deriveLegacyV4RecoveryScope,
  CONTROL_UI_OPERATOR_ROLE,
  type ConnectPlan,
  type GatewayBrowserClientOptions,
  type GatewayEventListener,
  type GatewayHelloOk,
} from "./gateway-connect-plan.ts";
import { resolveMaxInboundSilenceMs } from "./gateway-heartbeat-policy.ts";
import type { GatewayHelloFeatureCatalog } from "./gateway-hello-feature-catalog.ts";
import { traceGatewayRequest } from "./gateway-request-trace.ts";
import { requestTalkCatalog } from "./gateway-talk-catalog.ts";
export type { EventFrame as GatewayEventFrame } from "@openclaw/gateway-client/browser";
export { GatewayRequestError, resolveGatewayErrorDetailCode };
export type {
  GatewayBrowserClientOptions,
  GatewayControlUiPluginTab,
  GatewayControlUiPluginWidgetKind,
  GatewayEventListener,
  GatewayHelloOk,
} from "./gateway-connect-plan.ts";

const CONNECT_FAILED_CLOSE_CODE = 4008;
const STARTUP_RETRY_CLOSE_CODE = 4013;
const BROWSER_WEBSOCKET_CLOSE_CODE = 1006;
const INBOUND_SILENCE_CHECK_INTERVAL_MS = 1_000;
const UNANSWERED_REQUEST_SILENCE_MS = 5_000;
const INBOUND_SILENCE_PROBE_TIMEOUT_MS = 10_000;
const SLOW_RTT_MS = 2_000;
const CHAT_WAIT_MS = 33_000;
const WAKE_REPLY_GRACE_MS = 500;
const WAKE_DIAL_TIMEOUT_MS = 1_500;
const SLEEP_LOSES_REQUESTS_MS = 15_000;
const STALE_OPENING_MS = 8_000;

const REPEATABLE_REQUESTS = new Set([
  "agent.identity.get",
  "agents.list",
  "artifacts.list",
  "board.get",
  "chat.history",
  "chat.metadata",
  "chat.startup",
  "controlUi.sessionPullRequests.subscribe",
  "cron.list",
  "exec.approval.list",
  "health",
  "mentions.list",
  "models.list",
  "openclaw.approval.list",
  "plugin.approval.list",
  "plugins.controlUi.list",
  "presence.activity",
  "progressCard.get",
  "question.list",
  "session.discussion.info",
  "session.reactions.list",
  "session.typing",
  "sessions.catalog.list",
  "sessions.describe",
  "sessions.github.options",
  "sessions.groups.list",
  "sessions.list",
  "sessions.messages.subscribe",
  "sessions.messages.unsubscribe",
  "sessions.processes.list",
  "sessions.subscribe",
  "sessions.viewers.set",
  "system.info",
  "talk.catalog",
  "talk.config",
  "update.status",
  "users.prefs.get",
  "users.self",
]);

const pause = (ms: number) =>
  new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });

async function opensFreshSocket(url: string, signal: AbortSignal): Promise<boolean> {
  const opened = Promise.withResolvers<boolean>();
  const fail = () => opened.resolve(false);
  const timeout = setTimeout(fail, WAKE_DIAL_TIMEOUT_MS);
  const stopListening = listen(signal, "abort", fail);
  let socket: ReturnType<typeof createBrowserGatewaySocket> | undefined;
  try {
    socket = createBrowserGatewaySocket(url, {
      open: () => {},
      message: () => opened.resolve(true),
      error: fail,
      close: fail,
    });
    return await opened.promise;
  } catch {
    return false;
  } finally {
    clearTimeout(timeout);
    stopListening();
    socket?.close(1000, "wake check");
  }
}

function watchTime() {
  return { wall: Date.now(), monotonic: Math.floor(performance.now()) };
}

type WatchTime = ReturnType<typeof watchTime>;

function elapsedMs(start: WatchTime, now = watchTime()) {
  return Math.max(now.wall - start.wall, now.monotonic - start.monotonic);
}

type Deadline = (phase?: "start" | "first" | "part", gapMs?: number) => void;
type Pending = WatchTime & { chat?: WatchTime; kind?: "send" | "read" | null; window?: Deadline };
type SilenceProbe = {
  idle: boolean;
  span: number;
  recovery?: number;
  started: WatchTime;
  confirmAfterMs: number | null;
  expiresAfterMs: number;
  sent: Map<string, WatchTime>;
  abort: AbortController;
};

export class GatewayBrowserClient {
  readonly #client: GatewayProtocolClient<ConnectPlan>;
  readonly #controlUiHandshake: boolean;
  #pendingOwner: ReturnType<typeof Promise.withResolvers<void>> | undefined;
  #connectDispatch = Promise.withResolvers<boolean>();
  readonly #initialConnectDispatch = this.#connectDispatch.promise.then(() => undefined);
  readonly #chatEvents = new GatewayChatEvents((reason) => this.forceReconnect(reason));
  #scopeUpgradeRuntime: Promise<GatewayScopeUpgrade> | null = null;
  #helloFeatureCatalog?: GatewayHelloFeatureCatalog | false;
  #pendingFeatures?: GatewayHelloOk["features"];
  #connectionHello: GatewayHelloOk | null = null;
  #replyParts?: SessionReplyParts;
  #lastInboundActivityAt: WatchTime & { pipeline?: Pending; lag?: boolean } = watchTime();
  #shownAt: WatchTime | undefined = this.#lastInboundActivityAt;
  #lastPart = this.#lastInboundActivityAt;
  #silenceCheckedAt = watchTime();
  #silentSendAt: (WatchTime & { chatSent?: WatchTime; first?: true | WatchTime }) | null = null;
  #slow = false;
  readonly #unrepeatable = new Set<Promise<unknown>>();
  readonly #awaitingReply = new Map<string, Pending>();
  #firstReplyTimer?: ReturnType<typeof setTimeout>;
  #lastProbeRoundTripMs = 0;
  #maxInboundSilenceMs: number | null = null;
  #inboundSilenceTimer?: ReturnType<typeof setInterval>;
  #inboundSilenceProbe: SilenceProbe | null = null;
  #deviceTokenRetry: "pending" | "spent" | undefined;
  #roleRefreshScopes?: string[];
  readonly #remoteIngress = isRemoteControlUiIngress();
  #localConnectError: GatewayRequestError | null = null;
  // Close/stop advances this generation before another socket can make stale hello work look active.
  #recovery = { value: "", resolved: false, generation: 0 };
  #scopeUpgradeBinding: ScopeUpgradeBinding | null = null;
  #reachabilityProbe: ReturnType<typeof startGatewayProbe> | null = null;
  #retrying = false;
  #pendingPairing: { requestId: string; deviceId: string } | null = null;
  #pairingFailure: GatewayRequestError | null = null;
  #catalogRetryAbort?: AbortController;
  #openingStartedAt = watchTime();
  #startupRetryPending = false;

  #opts: GatewayBrowserClientOptions;

  constructor(opts: GatewayBrowserClientOptions) {
    this.#opts = opts;
    if (this.#remoteIngress) {
      Object.assign(this.#opts, {
        token: undefined,
        password: undefined,
        bootstrapToken: undefined,
        bootstrapProfile: undefined,
        nativeConnectAuth: undefined,
        scopes: [],
      });
    }
    this.#controlUiHandshake =
      !opts.nativeConnectAuth && opts.clientName === GATEWAY_CLIENT_NAMES.CONTROL_UI;
    const timeoutMs = this.#controlUiHandshake
      ? CONTROL_UI_HANDSHAKE_TIMEOUT_MS
      : DEFAULT_PREAUTH_HANDSHAKE_TIMEOUT_MS;
    this.#client = new GatewayProtocolClient<ConnectPlan>({
      createSocket: (handlers) => {
        this.#openingStartedAt = watchTime();
        this.#startupRetryPending = false;
        this.#opts.onConnecting?.();
        this.#pairingFailure = null;
        this.#reachabilityProbe?.abort();
        this.#reachabilityProbe = null;
        const webchat = (this.#opts.mode ?? "webchat") === "webchat";
        if (!this.#controlUiHandshake || !webchat || isNativeMobileHost()) {
          return createBrowserGatewaySocket(this.#opts.url, handlers, timeoutMs);
        }
        const parts = new SessionReplyParts();
        this.#replyParts = parts;
        const message = (raw: string) => {
          if (parts !== this.#replyParts) {
            return;
          }
          const frame = parts.receive(raw);
          if (frame === false) {
            this.#lastInboundActivityAt = this.#silentSendAt = watchTime();
            const gap = elapsedMs(this.#lastPart, this.#lastInboundActivityAt);
            this.#lastPart = this.#lastInboundActivityAt;
            const read = this.#awaitingReply.get(parts.receivingId()!);
            read?.window?.(read.chat ? "first" : "part", gap);
            delete read?.chat;
            this.#clearInboundSilenceProbe();
          } else if (frame !== undefined) {
            handlers.message(frame);
          }
        };
        return createBrowserGatewaySocket(this.#opts.url, { ...handlers, message }, timeoutMs);
      },
      createRequestId: generateUUID,
      createRequestError: (error) => new GatewayRequestError(error),
      buildConnectPlan: async (context) => {
        const pending = this.#pendingOwner;
        if (pending) {
          await pending.promise;
          // A timeout may have replaced this socket while its owner was loading.
          context.assertCurrent();
        }
        this.#localConnectError = null;
        this.#recovery = { ...this.#recovery, generation: context.generation, resolved: false };
        const roleRefreshScopes = this.#roleRefreshScopes;
        this.#roleRefreshScopes = undefined;
        const plan = await buildBrowserGatewayConnectPlan({
          roleRefreshScopes,
          opts: this.#opts,
          ...context,
          remoteIngress: this.#remoteIngress,
          pendingDeviceTokenRetry: this.#deviceTokenRetry === "pending",
        });
        if (this.#replyParts && plan.params.client.mode === "webchat") {
          (plan.params.caps ??= []).push(SESSION_REPLY_PARTS);
        }
        if (this.#helloFeatureCatalog) {
          plan.params.caps = this.#helloFeatureCatalog.offer(plan.params.caps);
        } else if (this.#helloFeatureCatalog !== false) {
          (plan.params.caps ??= []).push("hello-feature-catalog-v1");
          void import("./gateway-hello-feature-catalog.ts").then(
            ({ GatewayHelloFeatureCatalog }) => {
              this.#helloFeatureCatalog ??= new GatewayHelloFeatureCatalog(this.#pendingFeatures);
              this.#pendingFeatures = undefined;
            },
            () => {
              this.#helloFeatureCatalog = false;
              this.#pendingFeatures = undefined;
            },
          );
        }
        if (this.#deviceTokenRetry === "pending" && plan.selectedAuth.authDeviceToken) {
          this.#deviceTokenRetry = "spent";
        }
        return plan;
      },
      buildConnectParams: ({ params }) => {
        const { authMethod: method, credential } = this.#opts.offlineRecoveryAuth ?? {};
        const { token, deviceToken } = params.auth ?? {};
        this.#credentialMatches =
          Boolean(credential) &&
          !(token && deviceToken) &&
          credential === resolveBootRecordAuth({ method, deviceToken }, token)?.credential;
        return params;
      },
      onConnectPlanError: (error) => {
        if (this.#opts.nativeConnectAuth) {
          this.#localConnectError =
            error instanceof GatewayRequestError
              ? error
              : new GatewayRequestError({
                  code: "UNAVAILABLE",
                  message: formatConnectionErrorSummary(error),
                  retryable: error instanceof NativeGatewayAuthUnavailableError,
                  retryAfterMs:
                    error instanceof NativeGatewayAuthUnavailableError
                      ? error.retryAfterMs
                      : undefined,
                });
          return {
            closeCode: CONNECT_FAILED_CLOSE_CODE,
            closeReason: "native authorization unavailable",
            stop: !this.#localConnectError.retryable,
          };
        }
        return { closeCode: CONNECT_FAILED_CLOSE_CODE, closeReason: "connect failed" };
      },
      onConnectHello: (hello, { plan }) => this.#handleConnectHello(hello, plan),
      onHello: (hello) => this.#opts.onHello?.(hello),
      onConnectFailure: (error, context) => this.#handleConnectFailure(error, context.plan),
      resolveClose: (context) =>
        resolveBrowserGatewayClose(
          context,
          this.#localConnectError,
          this.#pairingFailure,
          this.#deviceTokenRetry === "pending",
        ),
      onClose: (context, decision) => {
        this.#retireConnection(context.generation + 1);
        const error = decision.pendingError;
        if (decision.notify && !this.#roleRefreshScopes) {
          const info = {
            code: context.code,
            reason: context.reason,
            error: error instanceof GatewayRequestError ? toGatewayErrorInfo(error) : undefined,
            willRetry: decision.retry,
          };
          if (
            decision.retry &&
            !context.socketOpened &&
            context.code === BROWSER_WEBSOCKET_CLOSE_CODE &&
            !context.reason &&
            !info.error
          ) {
            const probe = startGatewayProbe(this.gatewayUrl, 1_000);
            this.#reachabilityProbe = probe;
            void probe.result
              .then((result) => {
                if (this.#reachabilityProbe === probe) {
                  this.#reachabilityProbe = null;
                  if (result === "access-denied") {
                    reportBrowserAccessDenied();
                  }
                  this.#opts.onClose?.(result === "live" ? { ...info, busy: true } : info);
                }
              })
              .catch((callbackError: unknown) =>
                console.error("[gateway] close handler error:", callbackError),
              );
          } else {
            this.#opts.onClose?.(info);
          }
        }
      },
      onReconnectScheduled: (delayMs) => {
        this.#retrying = true;
        this.#opts.onReconnectScheduled?.(delayMs);
      },
      onSocketFactoryError: (error) => {
        this.#retirePendingOwner();
        this.#retireConnectDispatch();
        if (this.#deviceTokenRetry === "pending") {
          this.#deviceTokenRetry = "spent";
        }
        notifyBrowserWebSocketError(error, this.#opts);
      },
      onEvent: (event) => {
        if (this.#pendingOwner) {
          return;
        }
        if (this.#pendingPairing) {
          this.#handlePairingResolution(event);
          return;
        }
        this.#chatEvents.dispatch(event, this.#opts.onEvent);
      },
      onGap: (info) => this.#opts.onGap?.(info),
      onActivity: (responseId) => {
        this.#lastInboundActivityAt = watchTime();
        this.#silentSendAt = null;
        this.#clearInboundSilenceProbe(responseId);
        if (responseId !== undefined) {
          const oldest = this.#awaitingReply.keys().next().value;
          if (this.#awaitingReply.delete(responseId) && responseId === oldest) {
            this.#armFirstReplyTimer();
          }
        }
      },
      onRequestTiming: (timing) => {
        this.#inboundSilenceProbe?.sent.delete(timing.id);
        this.#slow ||= timing.method === "connect" && timing.durationMs >= SLOW_RTT_MS;
        const waiting = this.#awaitingReply.get(timing.id);
        void (waiting && Object.assign(waiting, { chat: undefined, window: undefined }));
        const canceled = this.#replyParts && timing.errorCode === "CLIENT_ABORTED";
        const drop = canceled && timing.method !== "sessions.messages.subscribe";
        void (drop && this.#awaitingReply.delete(timing.id) && this.#armFirstReplyTimer());
        this.#replyParts?.retire(timing.id);
        this.#opts.onRequestTiming?.(timing);
      },
      traceRequest: traceGatewayRequest,
      onTiming: ({ phase }) => {
        if (phase === "request-sent") {
          this.#connectDispatch.resolve(true);
        }
      },
      onCallbackError: (label, error) => console.error(`[gateway] ${label} handler error:`, error),
      handshake: { mode: "require-challenge", timeoutMs },
      connectTimeoutMs: timeoutMs,
      reconnect: { initialMs: 800, multiplier: 1.7, maxMs: 15_000 },
      nowMs: () => performance.now(),
    });
  }

  static preconnect(url: string) {
    const client = new GatewayBrowserClient({ url, clientName: GATEWAY_CLIENT_NAMES.CONTROL_UI });
    if (client.#remoteIngress) {
      return undefined;
    }
    const href = globalThis.location?.href;
    const pending = Promise.withResolvers<void>();
    client.#pendingOwner = pending;
    client.start();
    return {
      client,
      adopt(options: GatewayBrowserClientOptions): GatewayBrowserClient | null {
        if (
          client.#pendingOwner !== pending ||
          !client.matchesTransport(options) ||
          globalThis.location?.href !== href
        ) {
          client.stop();
          return null;
        }
        client.#opts = options;
        client.#pendingOwner = undefined;
        pending.resolve();
        return client;
      },
    };
  }

  matchesTransport(options: GatewayBrowserClientOptions): boolean {
    return (
      options.url === this.#opts.url &&
      options.nativeConnectAuth === this.#opts.nativeConnectAuth &&
      browserGatewayClientName(options) === browserGatewayClientName(this.#opts)
    );
  }

  get instanceId(): string | undefined {
    return this.#opts.instanceId;
  }

  get gatewayUrl(): string {
    return this.#opts.url;
  }

  start() {
    this.#client.start();
  }

  stop() {
    this.#retirePendingOwner();
    this.#retireConnection(this.#recovery.generation + 1);
    this.#reachabilityProbe?.abort();
    this.#reachabilityProbe = null;
    this.#client.stop();
    this.cancelScopeUpgrade();
    this.#roleRefreshScopes = undefined;
    this.#deviceTokenRetry = undefined;
  }

  #retirePendingOwner() {
    const pending = this.#pendingOwner;
    this.#pendingOwner = undefined;
    pending?.resolve();
  }

  get connected() {
    return this.#client.connected;
  }

  #retireConnectDispatch() {
    this.#connectDispatch.resolve(false);
    this.#connectDispatch = Promise.withResolvers<boolean>();
  }

  get connectSent(): Promise<boolean> {
    return this.#connectDispatch.promise;
  }

  get initialConnectSent(): Promise<void> {
    return this.#initialConnectDispatch;
  }

  get auth() {
    return this.#connectionHello?.auth ?? null;
  }

  get hello() {
    return this.#connectionHello;
  }

  get awaitingControlUiUpgrade() {
    return this.#controlUiHandshake && !this.#retrying && this.#client.opening;
  }

  get needsWakeReconnect() {
    if (
      this.#pendingPairing ||
      this.#pairingFailure ||
      this.#startupRetryPending ||
      this.#client.opening
    ) {
      return false;
    }
    return (
      !this.#client.connected ||
      (this.#maxInboundSilenceMs !== null &&
        elapsedMs(this.#lastInboundActivityAt) >= this.#maxInboundSilenceMs)
    );
  }

  get needsReachabilityReconnect(): boolean {
    if (
      this.#reachabilityProbe ||
      this.#pendingPairing ||
      this.#pairingFailure ||
      this.#startupRetryPending
    ) {
      return false;
    }
    return this.#client.opening
      ? !this.#retrying && elapsedMs(this.#openingStartedAt) >= STALE_OPENING_MS
      : !this.#client.connected;
  }

  get connectionGeneration(): number {
    return this.#recovery.generation;
  }

  get recoveryScope() {
    return this.#recovery.value;
  }

  #offlineStorageRetired = false;

  get offlineRecoveryRetired(): boolean {
    return this.#offlineStorageRetired;
  }

  inheritReconnectState(previous: GatewayBrowserClient) {
    this.#helloFeatureCatalog = previous.#helloFeatureCatalog;
    if (this.offlineRecoveryScope) {
      this.#opts.offlineRecoveryAuth = previous.#opts.offlineRecoveryAuth;
    }
  }

  #credentialMatches = false;

  get canPipelineHistory() {
    return !this.offlineRecoveryScope || this.#credentialMatches;
  }

  get offlineRecoveryScope(): string | undefined {
    return this.#opts.offlineRecoveryScope;
  }

  retireOfflineRecoveryScope(): void {
    this.#opts.offlineRecoveryScope = undefined;
    this.#offlineStorageRetired = true;
  }

  get recoveryScopeReady() {
    return this.#recovery.resolved;
  }

  get scopeUpgradeReady() {
    return this.connected && this.#scopeUpgradeBinding !== null;
  }

  #handleConnectHello(hello: GatewayHelloOk, plan: ConnectPlan) {
    const catalog = this.#helloFeatureCatalog;
    const features = hello.features;
    if (catalog && !catalog.disabled) {
      catalog.accept(hello, plan.params.caps);
    } else if (features?.catalogUnchanged) {
      if (plan.params.caps?.includes("hello-feature-catalog-v1")) {
        this.#helloFeatureCatalog = false;
        throw new Error("unknown hello feature catalog revision");
      }
      this.#localConnectError = new GatewayRequestError({
        code: "INVALID_REQUEST",
        message: "Unsolicited compact hello",
      });
      throw this.#localConnectError;
    } else if (catalog === undefined) {
      this.#pendingFeatures = features?.catalogRevision ? structuredClone(features) : undefined;
    }
    this.#connectionHello = hello;
    if (this.#replyParts) {
      this.#replyParts.confirmed =
        hello.features?.capabilities?.includes(SESSION_REPLY_PARTS) === true;
    }
    this.#recovery.value = hello.auth?.recoveryScope ?? "";
    this.#opts.offlineRecoveryScope = hello.auth?.recoveryScope;
    this.#opts.offlineRecoveryAuth = resolveBootRecordAuth(hello.auth, plan.explicitGatewayToken);
    this.#offlineStorageRetired = false;
    this.#initializeInboundActivity(hello.policy?.tickIntervalMs);
    this.#lastInboundActivityAt.pipeline = this.#awaitingReply.values().next().value;
    this.#lastInboundActivityAt.pipeline?.window?.("start");
    this.#deviceTokenRetry = undefined;
    this.#opts.bootstrapToken = undefined;
    this.#opts.bootstrapProfile = undefined;
    const { auth } = hello;
    const binding = (this.#scopeUpgradeBinding =
      !this.#remoteIngress && plan.deviceIdentity
        ? {
            clientId: plan.params.client.id,
            deviceId: plan.deviceIdentity.deviceId,
            role: plan.params.role ?? CONTROL_UI_OPERATOR_ROLE,
          }
        : null);
    if (binding && auth?.deviceToken) {
      const role = auth.role ?? binding.role;
      const scopes =
        (role === binding.role && auth.deviceToken === plan.selectedAuth.storedToken
          ? plan.selectedAuth.storedScopes
          : undefined) ??
        auth.scopes ??
        [];
      storeDeviceAuthToken({
        deviceId: binding.deviceId,
        gatewayUrl: this.#opts.url,
        role,
        token: auth.deviceToken,
        scopes,
      });
      if (auth.method === "bootstrap-token") {
        // The handoff pairs the device; publish readiness only on its durable connection.
        this.#opts.token = undefined;
        this.#opts.password = undefined;
        this.stop();
        this.start();
        return;
      }
    }
    void this.#resolveRecoveryScope(hello, plan);
  }

  async #resolveRecoveryScope(hello: GatewayHelloOk, plan: ConnectPlan) {
    const serverScope = hello.auth?.recoveryScope;
    const legacyScope = await deriveLegacyV4RecoveryScope(
      this.#remoteIngress
        ? undefined
        : (hello.auth?.deviceToken ?? plan.params.auth?.deviceToken ?? plan.params.auth?.token),
    );
    const migrateRecoveryScope =
      serverScope &&
      hello.auth?.recoveryMigrationAllowed === true &&
      legacyScope &&
      listSessionPlacementRecoveryStorageKeys(this.#opts.url, legacyScope).length > 0
        ? (await import("../lib/sessions/session-placement-recovery-migration.runtime.ts")).default
        : undefined;
    if (plan.generation !== this.#recovery.generation || !this.#client.connected) {
      return;
    }
    migrateRecoveryScope?.(this.#opts.url, legacyScope, serverScope!);
    this.#recovery.value = serverScope ?? legacyScope;
    this.#recovery.resolved = true;
    this.#opts.offlineRecoveryScope = this.#recovery.value || undefined;
    this.#opts.onRecoveryScopeChange?.();
  }

  #initializeInboundActivity(tickIntervalMs: number | undefined): void {
    this.#maxInboundSilenceMs = resolveMaxInboundSilenceMs(tickIntervalMs);
    this.#lastInboundActivityAt = watchTime();
    this.#silenceCheckedAt = watchTime();
    this.#inboundSilenceTimer = setInterval(() => {
      this.checkInboundSilence(
        elapsedMs(this.#silenceCheckedAt) > 3 * INBOUND_SILENCE_CHECK_INTERVAL_MS,
      );
      this.#silenceCheckedAt = watchTime();
    }, INBOUND_SILENCE_CHECK_INTERVAL_MS);
  }

  #armFirstReplyTimer(): void {
    clearTimeout(this.#firstReplyTimer);
    const sent = this.#awaitingReply.values().next().value;
    if (sent !== undefined) {
      this.#firstReplyTimer = setTimeout(
        () => {
          this.#firstReplyTimer = undefined;
          this.checkInboundSilence();
        },
        FIRST_REPLY_TIMEOUT_MS - elapsedMs(sent),
      );
    }
  }

  #checkSleepGap(now: WatchTime, freshChat = false, at = this.#silentSendAt?.chatSent) {
    const gap = elapsedMs(this.#silenceCheckedAt, now);
    const chat = gap > 3 * INBOUND_SILENCE_CHECK_INTERVAL_MS && at;
    const slept = gap >= SLEEP_LOSES_REQUESTS_MS || (chat && elapsedMs(chat, now) >= CHAT_WAIT_MS);
    if (chat || (freshChat && (slept || this.#inboundSilenceProbe?.recovery))) {
      this.#silenceCheckedAt = now;
      void (slept && this.#chatGrant() && delete this.#silentSendAt?.chatSent);
      this.#clearInboundSilenceProbe();
    }
    return slept;
  }
  checkInboundSilence(wake?: boolean): void {
    if (!this.connected || this.#maxInboundSilenceMs === null) {
      return;
    }
    if (typeof document !== "undefined" && document.visibilityState !== "visible") {
      this.#shownAt = undefined;
      this.#clearInboundSilenceProbe();
      return;
    }
    const now = watchTime();
    if (this.#pendingPairing) {
      if (elapsedMs(this.#lastInboundActivityAt, now) >= this.#maxInboundSilenceMs) {
        this.forceReconnect("pairing heartbeat timeout");
      }
      return;
    }
    const epoch = this.#silentSendAt?.chatSent ?? this.#lastInboundActivityAt.pipeline?.chat;
    const dial = this.#inboundSilenceProbe ? WAKE_DIAL_TIMEOUT_MS : UNANSWERED_REQUEST_SILENCE_MS;
    const slept = wake && this.#checkSleepGap(now, false, epoch);
    if (wake) {
      this.#silenceCheckedAt = now;
      if (this.#replyParts && this.#firstReplyTimer) {
        this.#armFirstReplyTimer();
      }
    }
    const flowing = elapsedMs(this.#lastPart, now) < 5_000 && this.#replyParts?.receivingId();
    const due = !this.#firstReplyTimer && [...this.#awaitingReply].find(([id]) => id !== flowing);
    if (due && elapsedMs(due[1], now) >= FIRST_REPLY_TIMEOUT_MS) {
      this.forceReconnect("gateway first reply timeout");
      return;
    }
    let probe = this.#inboundSilenceProbe;
    const gapMs = elapsedMs(this.#lastInboundActivityAt, now);
    const idleMs = this.#replyParts ? Math.min(gapMs, elapsedMs((this.#shownAt ??= now), now)) : 0;
    const age = probe ? elapsedMs(probe.started, now) : 0;
    const delay = Math.max(1_000, Math.min(18_000, 32_000 - this.#lastProbeRoundTripMs));
    const limit = probe?.idle && this.#lastProbeRoundTripMs < 14_000 ? 33_000 : 34_000;
    if (probe && (age >= probe.expiresAfterMs || (idleMs >= limit && !this.#awaitingReply.size))) {
      if (probe.recovery && this.#unrepeatable.size && age < probe.recovery) {
        return;
      }
      const calls = [...this.#awaitingReply.values()];
      const send = calls.some((r) => r.chat && r.kind === "send");
      const read = calls.find((r) => r.kind === "read" && (r.chat || r.window));
      const joined = read && calls[0]?.kind && read.monotonic <= probe.started.monotonic;
      if (probe.span && (send ? joined || age < probe.span : read)) {
        return;
      }
      if (!wake) {
        this.forceReconnect("inbound silence probe timeout");
        return;
      }
      this.#clearInboundSilenceProbe();
      probe = null;
    }
    if (probe) {
      if (probe.confirmAfterMs === null || age < probe.confirmAfterMs) {
        return;
      }
      probe.confirmAfterMs = null;
    } else {
      const rpc = this.#chatGrant(epoch, !wake);
      const quiet = this.#silentSendAt ? !this.#silentSendAt.first : rpc;
      const idle = !wake && idleMs >= delay && (quiet || !this.#client.hasPendingRequests);
      if (
        !wake &&
        gapMs < this.#maxInboundSilenceMs &&
        (!idle || (rpc && this.#lastProbeRoundTripMs >= SLOW_RTT_MS)) &&
        (this.#silentSendAt === null ||
          elapsedMs(this.#silentSendAt, now) < UNANSWERED_REQUEST_SILENCE_MS)
      ) {
        return;
      }
      const timeoutMs = Math.max(
        INBOUND_SILENCE_PROBE_TIMEOUT_MS,
        Math.min(this.#maxInboundSilenceMs, 3 * this.#lastProbeRoundTripMs),
      );
      const confirmAfterMs = Math.ceil(timeoutMs / 2);
      probe = {
        idle: idle && !rpc && !epoch,
        span: this.#lastProbeRoundTripMs >= SLOW_RTT_MS ? confirmAfterMs + timeoutMs : 0,
        started: now,
        confirmAfterMs,
        expiresAfterMs: confirmAfterMs + timeoutMs,
        sent: new Map(),
        abort: new AbortController(),
      };
      this.#inboundSilenceProbe = probe;
      const oldestRequest = this.#awaitingReply.values().next().value;
      if (
        wake &&
        (!oldestRequest ||
          slept ||
          elapsedMs(oldestRequest, now) < INBOUND_SILENCE_CHECK_INTERVAL_MS)
      ) {
        void this.#replaceSilentSocket(probe);
      }
      const sent = this.#shownAt === now && rpc?.kind === "send" && rpc;
      const start = sent || epoch || (rpc?.window && !rpc.chat ? this.#lastInboundActivityAt : rpc);
      if (start) {
        const used = Math.max(elapsedMs(start, now), rpc?.chat ? elapsedMs(rpc, now) - 1_000 : 0);
        const rest = (sent ? 34_000 : CHAT_WAIT_MS) - used;
        const warm = rpc && rpc === this.#lastInboundActivityAt.pipeline;
        const left = warm ? Math.max(rest, DEFAULT_TIMEOUT_MS - gapMs) : rest;
        const capMs = Math.min(probe.expiresAfterMs, CHAT_WAIT_MS - UNANSWERED_REQUEST_SILENCE_MS);
        if (wake) {
          probe.recovery = probe.expiresAfterMs;
        }
        if (slept || (wake && epoch && left > 0)) {
          const grace = this.#unrepeatable.size || left > 0 ? 2 * WAKE_REPLY_GRACE_MS : dial;
          probe.expiresAfterMs = rpc && !slept ? left : Math.min(capMs, Math.max(grace, left));
        } else if (epoch) {
          probe.expiresAfterMs = rpc ? Math.max(1, left) : capMs;
        } else {
          const cap = !probe.span && rpc?.kind === "send" ? 34_000 - gapMs : probe.expiresAfterMs;
          probe.expiresAfterMs = Math.max(Math.min(cap, 34_500 - gapMs), left + 1_000);
        }
      }
      const confirmation = idle && !rpc && this.#slow ? 1_000 : confirmAfterMs;
      probe.confirmAfterMs = Math.min(confirmation, probe.expiresAfterMs / 2);
    }
    const hello = this.#connectionHello;
    void this.#client
      .request("health.ping", undefined, {
        timeoutMs: probe.expiresAfterMs - elapsedMs(probe.started, now),
        signal: probe.abort.signal,
        onSent: (id) => probe.sent.set(id, now),
      })
      .catch((error: unknown) => {
        if (
          hello === this.#connectionHello &&
          isGatewayProtocolResponseError(error) &&
          ((error.gatewayCode === "INVALID_REQUEST" &&
            error.message === "unknown method: health.ping") ||
            (error.gatewayCode === "FORBIDDEN" &&
              readMissingScopeErrorDetails(error.details)?.missingScope === "operator.admin"))
        ) {
          this.stop();
          const mismatch = new GatewayRequestError({
            code: error.gatewayCode,
            message: error.message,
            details: { code: ConnectErrorDetailCodes.PROTOCOL_MISMATCH },
          });
          this.#opts.onClose?.({
            code: CONNECT_FAILED_CLOSE_CODE,
            reason: "protocol mismatch",
            error: toGatewayErrorInfo(mismatch),
            willRetry: false,
          });
          return;
        }
        if (this.#inboundSilenceProbe === probe) {
          this.checkInboundSilence();
        }
      });
  }

  #chatGrant(at?: WatchTime | "live", join = false) {
    return [...this.#awaitingReply].find(([id, { chat, kind, window }]) => {
      const held = at === "live" ? kind === "send" || this.#slow : join && kind === "read";
      const matched = chat && (!at || chat === at || (held && elapsedMs(chat) < CHAT_WAIT_MS));
      return matched || (!at && window && this.#replyParts?.receivingId() === id);
    })?.[1];
  }
  #mayReplaceEarly(probe: SilenceProbe): boolean {
    return (
      this.#inboundSilenceProbe === probe &&
      !this.#unrepeatable.size &&
      !this.#chatGrant(probe.span ? undefined : "live")
    );
  }

  async #replaceSilentSocket(probe: SilenceProbe): Promise<void> {
    await pause(Math.max(WAKE_REPLY_GRACE_MS, 2 * this.#lastProbeRoundTripMs));
    while (this.#mayReplaceEarly(probe)) {
      const started = watchTime();
      const reachable = await opensFreshSocket(this.gatewayUrl, probe.abort.signal);
      const waiting = watchTime();
      const graceMs = reachable
        ? Math.max(
            WAKE_REPLY_GRACE_MS,
            2 * elapsedMs(started, waiting),
            3 * this.#lastProbeRoundTripMs,
          )
        : WAKE_REPLY_GRACE_MS;
      await pause(graceMs);
      if (
        reachable &&
        this.#mayReplaceEarly(probe) &&
        elapsedMs(waiting) < graceMs + INBOUND_SILENCE_CHECK_INTERVAL_MS
      ) {
        this.forceReconnect("inbound silence probe timeout");
      }
    }
  }

  #clearInboundSilenceProbe(responseId?: string): void {
    const probe = this.#inboundSilenceProbe;
    if (!probe) {
      return;
    }
    this.#inboundSilenceProbe = null;
    const sent = responseId === undefined ? undefined : probe.sent.get(responseId);
    if (sent === undefined) {
      probe.abort.abort();
      return;
    }
    const now = this.#lastInboundActivityAt;
    if (elapsedMs(probe.started, now) <= probe.expiresAfterMs) {
      now.lag = sent !== probe.started;
      this.#lastProbeRoundTripMs = elapsedMs(sent, now);
      this.#slow = this.#lastProbeRoundTripMs >= SLOW_RTT_MS;
      this.#awaitingReply.forEach((r) => r.window?.(r.chat ? "start" : "first"));
    }
    queueMicrotask(() => probe.abort.abort());
  }

  #retireConnection(generation: number): void {
    this.#retrying = false;
    this.#retireConnectDispatch();
    this.#catalogRetryAbort?.abort();
    this.#catalogRetryAbort = undefined;
    this.#pendingPairing = null;
    this.#replyParts?.dispose();
    this.#replyParts = undefined;
    this.#connectionHello = null;
    this.#chatEvents.clear();
    this.#recovery = { ...this.#recovery, generation, resolved: false };
    this.#scopeUpgradeBinding = null;
    clearInterval(this.#inboundSilenceTimer);
    this.#inboundSilenceTimer = undefined;
    this.#clearInboundSilenceProbe();
    this.#silentSendAt = null;
    clearTimeout(this.#firstReplyTimer);
    this.#awaitingReply.clear();
    this.#slow = false;
    this.#lastProbeRoundTripMs = 0;
    this.#maxInboundSilenceMs = null;
  }

  #handleConnectFailure(err: GatewayProtocolRequestError, plan: ConnectPlan) {
    if (err === this.#localConnectError) {
      return { closeCode: CONNECT_FAILED_CLOSE_CODE, closeReason: err.message, stop: true };
    }
    const error = err instanceof GatewayRequestError ? err : undefined;
    const pairing = readPairingConnectErrorDetails(error?.details);
    if (
      error &&
      pairing?.waitForResolution &&
      pairing.requestId &&
      pairing.deviceId &&
      pairing.deviceId === plan.deviceIdentity?.deviceId
    ) {
      this.#pendingPairing = { requestId: pairing.requestId, deviceId: pairing.deviceId };
      if (pairing.tickIntervalMs !== undefined) {
        this.#initializeInboundActivity(pairing.tickIntervalMs);
      }
      this.#opts.onClose?.({
        code: CONNECT_FAILED_CLOSE_CODE,
        reason: "pairing approval pending",
        error: toGatewayErrorInfo(error),
        willRetry: true,
      });
      return {
        closeCode: CONNECT_FAILED_CLOSE_CODE,
        closeReason: "pairing approval pending",
        keepOpen: true,
      };
    }
    const connectErrorCode = resolveGatewayErrorDetailCode(error);
    if (
      shouldRetryGatewayWithDeviceToken({
        retryBudgetUsed: this.#deviceTokenRetry !== undefined,
        currentDeviceToken: plan.selectedAuth.authDeviceToken,
        explicitToken: plan.explicitGatewayToken,
        storedToken: plan.selectedAuth.storedToken,
        trustedEndpoint: Boolean(plan.deviceIdentity) && isTrustedRetryEndpoint(this.#opts.url),
        errorDetails: error?.details,
      })
    ) {
      this.#deviceTokenRetry = "pending";
    }
    if (
      connectErrorCode === ConnectErrorDetailCodes.AUTH_DEVICE_TOKEN_STALE &&
      error?.retryable &&
      plan.params.caps?.includes(CONTROL_UI_ROLE_REFRESH_CAP) &&
      isRecord(error.details) &&
      Array.isArray(error.details.approvedScopes) &&
      error.details.approvedScopes.every((scope) => typeof scope === "string")
    ) {
      this.#roleRefreshScopes = error.details.approvedScopes;
      return {
        closeCode: CONNECT_FAILED_CLOSE_CODE,
        closeReason: "operator role changed",
        reconnectDelayMs: 0,
      };
    }
    if (
      plan.selectedAuth.usingStoredDeviceToken &&
      plan.deviceIdentity &&
      (connectErrorCode === ConnectErrorDetailCodes.AUTH_DEVICE_TOKEN_MISMATCH ||
        connectErrorCode === ConnectErrorDetailCodes.AUTH_DEVICE_TOKEN_STALE ||
        connectErrorCode === ConnectErrorDetailCodes.AUTH_DEVICE_TOKEN_LEGACY)
    ) {
      clearDeviceAuthToken({
        deviceId: plan.deviceIdentity.deviceId,
        gatewayUrl: this.#opts.url,
        role: plan.params.role ?? CONTROL_UI_OPERATOR_ROLE,
      });
    }
    const startupRetryAfterMs = resolveGatewayStartupRetryAfterMs(err);
    if (startupRetryAfterMs !== null) {
      this.#startupRetryPending = true;
      return {
        closeCode: STARTUP_RETRY_CLOSE_CODE,
        closeReason: "gateway starting",
        reconnectDelayMs: Math.ceil(startupRetryAfterMs * (1 + Math.random() * 0.2)),
      };
    }
    return { closeCode: CONNECT_FAILED_CLOSE_CODE, closeReason: "connect failed" };
  }

  #handlePairingResolution(event: EventFrame): void {
    if (event.event !== "device.pair.resolved" || !this.#pendingPairing) {
      return;
    }
    const payload = event.payload;
    if (
      !isRecord(payload) ||
      payload.requestId !== this.#pendingPairing.requestId ||
      payload.deviceId !== this.#pendingPairing.deviceId
    ) {
      return;
    }
    const decision = payload.decision;
    if (decision !== "approved" && decision !== "rejected" && decision !== "expired") {
      return;
    }
    if (decision === "rejected" || decision === "expired") {
      this.#pairingFailure = new GatewayRequestError({
        code: "NOT_PAIRED",
        message:
          decision === "rejected"
            ? "This browser’s access request was declined."
            : "This browser’s access request expired.",
        details: {
          code:
            decision === "rejected"
              ? ConnectErrorDetailCodes.PAIRING_REJECTED
              : ConnectErrorDetailCodes.PAIRING_EXPIRED,
          ...this.#pendingPairing,
          pauseReconnect: true,
        },
      });
    }
    this.#client.closeSocket(CONNECT_FAILED_CLOSE_CODE, `pairing ${decision}`);
  }

  get #supportsReceipts() {
    return this.#connectionHello?.features?.capabilities?.includes(LONG_OPERATION_RECEIPTS);
  }

  request<T = unknown>(
    method: string,
    params?: unknown,
    options?: GatewayProtocolRequestOptions & {
      detachedCommand?: true;
      background?: true;
      resentOnReconnect?: true;
    },
  ): Promise<T> {
    const longOperation = isLongOperationRequest(method, params);
    const presenceReport =
      method === "presence.activity" ||
      method === "sessions.observer.visibility" ||
      method === "sessions.viewers.set";
    const timeoutMs = options?.timeoutMs;
    const body = isRecord(params) ? params : undefined;
    const query = method === "sessions.messages.subscribe" && body?.initialHistory;
    const mode = !options?.background && !options?.signal && options?.initialHistoryResponseWindow;
    let arm: Deadline | undefined, timer: ReturnType<typeof setTimeout> | undefined;
    const requestOptions: GatewayProtocolRequestOptions = {
      ...options,
      timeoutMs: presenceReport
        ? typeof timeoutMs === "number" && timeoutMs >= 0 && timeoutMs < FIRST_REPLY_TIMEOUT_MS
          ? timeoutMs
          : FIRST_REPLY_TIMEOUT_MS
        : options?.detachedCommand && this.#supportsReceipts
          ? FIRST_REPLY_TIMEOUT_MS
          : timeoutMs,
      expectFinal: longOperation || options?.expectFinal,
      onSent: (requestId) => {
        if (presenceReport) {
          this.#silentSendAt ??= watchTime();
          options?.onSent?.(requestId);
          return;
        }
        const now = watchTime();
        this.#silentSendAt ??= now;
        if (method === "sessions.messages.subscribe") {
          this.#replyParts?.track(requestId);
        }
        if (
          !options?.background &&
          ((!longOperation && !options?.detachedCommand) || this.#supportsReceipts)
        ) {
          const page = this.#slow && (method === "chat.history" || query);
          const chat = query || page || (method === "chat.send" && !options?.detachedCommand);
          const extended = this.#slow && (timeoutMs ?? 0) >= FIRST_REPLY_TIMEOUT_MS;
          const first = (this.#silentSendAt.first ??= chat || extended ? true : { ...now });
          void (this.#inboundSilenceProbe?.idle && this.#clearInboundSilenceProbe());
          const probe = this.#inboundSilenceProbe;
          if (this.#replyParts && chat) {
            const kind = arm || page || !this.hello ? "read" : body?.sessionKey ? "send" : null;
            const granted = (this.#slow || kind) && (first === true ? now : first);
            const last = this.#lastInboundActivityAt;
            const grant = this.#chatGrant(probe?.recovery ? "live" : undefined);
            const held = last.pipeline?.chat ?? (grant && (probe?.recovery ? grant.chat : last));
            const fresh = !held && !this.#silentSendAt.chatSent;
            if (this.#slow || kind !== "read") {
              this.#checkSleepGap(now, fresh);
            }
            if (fresh && probe && !probe.abort.signal.aborted) {
              const cap = elapsedMs(probe.started, granted || now) + CHAT_WAIT_MS;
              probe.expiresAfterMs = granted ? cap : Math.min(probe.expiresAfterMs, cap);
            }
            const at = (this.#silentSendAt.chatSent ??= held || { ...(granted || now) });
            Object.assign(now, { chat: granted ? at : undefined, kind, window: arm });
            arm?.("start");
          } else if (probe?.recovery && !this.#chatGrant("live")) {
            probe.expiresAfterMs = Math.max(probe.expiresAfterMs, probe.recovery);
          }
          this.#awaitingReply.set(requestId, now);
          if (this.#awaitingReply.size === 1) {
            this.#armFirstReplyTimer();
          }
        }
        options?.onSent?.(requestId);
      },
    };
    if (this.#replyParts && mode === true && timeoutMs === DEFAULT_TIMEOUT_MS && isRecord(query)) {
      const stop = new AbortController();
      Object.assign(requestOptions, { timeoutMs: 4 * FIRST_REPLY_TIMEOUT_MS, signal: stop.signal });
      let start: WatchTime | undefined, progress: WatchTime | undefined, slow: boolean | undefined;
      const startedFast = this.#lastProbeRoundTripMs > 0 && !this.#slow;
      const fail = () => stop.abort(new RpcTimeout({ method, timeoutMs, requestSent: true }));
      const hold = () => this.#slow || this.#inboundSilenceProbe || this.#lastInboundActivityAt.lag;
      arm = (phase, gapMs = 0) => {
        if (phase === "first" && progress && !this.#slow && elapsedMs(this.#lastPart) < 5_000) {
          return;
        }
        clearTimeout(timer);
        stop.signal.throwIfAborted();
        if (phase && this.#connectionHello) {
          const left = DEFAULT_TIMEOUT_MS - elapsedMs((start ??= watchTime()));
          const waiting = phase === "start";
          const keep = waiting
            ? this.#lastInboundActivityAt.lag
            : elapsedMs(this.#lastPart) < 5_000;
          slow = this.#lastProbeRoundTripMs >= SLOW_RTT_MS || (slow && keep);
          if (!slow) {
            const live =
              phase === "part" &&
              (elapsedMs((progress ??= this.#lastPart)) >= SLOW_RTT_MS ||
                (left > 0 && gapMs < SLOW_RTT_MS)) &&
              (elapsedMs(start, progress) < DEFAULT_TIMEOUT_MS ||
                (!startedFast && gapMs < SLOW_RTT_MS));
            const ask = left > 0 && (waiting || this.#slow);
            const ms = live ? Math.max(left, 5_000) : left > 0 ? left : 5_000 + left;
            timer = setTimeout(() => (ask && hold() ? arm?.("start") : fail()), ms);
          }
        }
      };
    }
    const request =
      method === "talk.catalog"
        ? requestTalkCatalog<T>(
            (retryOptions) =>
              this.#chatEvents.request<T>(this.#client, method, params, retryOptions),
            (this.#catalogRetryAbort ??= new AbortController()).signal,
            requestOptions,
          )
        : this.#chatEvents.request<T>(this.#client, method, params, requestOptions);
    if (
      options?.detachedCommand ||
      !(options?.resentOnReconnect || REPEATABLE_REQUESTS.has(method))
    ) {
      const settle = () => this.#unrepeatable.delete(request);
      this.#unrepeatable.add(request);
      void request.then(settle, settle);
    }
    return trackForegroundActivity(arm ? request.finally(arm) : request);
  }

  async requestScopeUpgrade(options: { onPending?: (requestId: string) => void } = {}) {
    const binding = this.#scopeUpgradeBinding;
    if (!this.connected || !binding) {
      throw new Error("scope upgrade requires a connected browser device");
    }
    const runtime = await this.#loadScopeUpgradeRuntime();
    return runtime.requestScopeUpgrade({
      binding,
      scopes: CONTROL_UI_OPERATOR_SCOPES,
      onPending: options.onPending,
    });
  }

  cancelScopeUpgrade(): void {
    void this.#scopeUpgradeRuntime
      ?.then((runtime) => runtime.cancelScopeUpgrade())
      .catch(() => undefined);
  }

  #loadScopeUpgradeRuntime(): Promise<GatewayScopeUpgrade> {
    return (this.#scopeUpgradeRuntime ??= import("./gateway-scope-upgrade.runtime.ts")
      .then(({ createGatewayScopeUpgradeRuntime }) =>
        createGatewayScopeUpgradeRuntime({
          gatewayUrl: this.#opts.url,
          request: (method, params, options) => this.request(method, params, options),
          reconnect: () => this.forceReconnect("scope upgrade approved"),
        }),
      )
      .catch((error: unknown) => {
        this.#scopeUpgradeRuntime = null;
        throw error;
      }));
  }

  addEventListener(listener: GatewayEventListener): () => void {
    return this.#client.addEventListener((event) => this.#chatEvents.dispatch(event, listener));
  }

  forceReconnect(reason: string): void {
    this.#client.closeSocket(4000, reason);
  }
}
