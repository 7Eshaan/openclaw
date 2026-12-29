import type { AgentRuntimeRestrictionErrorDetails } from "../../../../packages/gateway-protocol/src/index.js";
import { hasRememberedNativeRuntimeConsent } from "../../../../src/config/native-runtime-consent.js";
import type { OpenClawConfig } from "../../../../src/config/types.openclaw.js";
import { hasOperatorAdminAccess } from "../../app/operator-access.ts";
import { showConfirmDialog } from "../../components/confirm-dialog.ts";
import { t } from "../../i18n/index.ts";
import { registerModelControlsEnglish } from "../../i18n/locales/en-model-controls.ts";
import { registerNativeRuntimeRecoveryEnglish } from "../../i18n/locales/en-native-runtime-recovery.ts";
import { resolvePreferredServerChatModelValue } from "../../lib/chat/model-ref.ts";
import { formatUiErrorDetails } from "../../lib/format-error.ts";
import type { SessionPatch, SessionPatchResult } from "../../lib/sessions/index.ts";
import {
  parseAgentSessionKey,
  resolveUiSelectedSessionAgentId,
} from "../../lib/sessions/session-key.ts";
import { setChatError } from "./chat-history-state.ts";
import {
  readChatSettingsTargetRow,
  refreshChatSessionListForTarget,
  type ChatModelSelection,
  type ChatModelSettingsHost,
} from "./chat-session.ts";
import { patchChatSessionSettings } from "./chat-settings-patches.ts";

registerNativeRuntimeRecoveryEnglish();
registerModelControlsEnglish();

export async function confirmNativeRuntimePermissionRecovery(
  host: Parameters<typeof patchChatSessionSettings>[0],
  sessionKey: string,
  restriction: AgentRuntimeRestrictionErrorDetails,
  options: {
    agentId?: string;
    expectedSessionId?: string;
    model?: string | null;
    cyberAccessProgram?: SessionPatch["cyberAccessProgram"];
    signal?: AbortSignal;
    retriesMessage?: boolean;
    canDispatch: () => boolean;
  },
): Promise<SessionPatchResult | null> {
  const recovery = restriction.recovery;
  const canRecover = () =>
    !options.signal?.aborted &&
    options.canDispatch() &&
    hasOperatorAdminAccess(host.hello?.auth ?? null);
  if (
    restriction.reason === "sandbox-required" ||
    !recovery ||
    recovery.action !== "use-native-permissions" ||
    recovery.sessionId !== options.expectedSessionId ||
    !canRecover()
  ) {
    return null;
  }
  const scope = host.sessions.captureConnectionScope();
  const agentId =
    parseAgentSessionKey(sessionKey)?.agentId ??
    options.agentId ??
    resolveUiSelectedSessionAgentId(host, sessionKey);
  if (!scope || !agentId) {
    return null;
  }
  const snapshot = await scope.client.request<{ hash: string; config: OpenClawConfig }>(
    "config.get",
    {},
  );
  if (!canRecover() || !host.sessions.isConnectionScopeCurrent(scope)) {
    return null;
  }
  const remembered = hasRememberedNativeRuntimeConsent(
    snapshot.config,
    agentId,
    restriction.runtimeId,
  );
  const confirmed =
    remembered ||
    (await showConfirmDialog({
      title: t("chat.nativeRuntimeRecovery.title", { runtime: restriction.runtimeLabel }),
      message: `${t(`chat.nativeRuntimeRecovery.reasons.${restriction.reason}`, { runtime: restriction.runtimeLabel })}\n\n${t("chat.nativeRuntimeRecovery.confirmMessage", { runtime: restriction.runtimeLabel })}${options.retriesMessage ? `\n\n${t("chat.nativeRuntimeRecovery.retryMessage")}` : ""}`,
      confirmLabel: t("chat.nativeRuntimeRecovery.confirm"),
      danger: true,
      signal: options.signal,
    }));
  if (!confirmed || !canRecover()) {
    return null;
  }
  return patchChatSessionSettings(
    host,
    sessionKey,
    {
      ...(options.model !== undefined
        ? { model: options.model, agentRuntime: restriction.runtimeId }
        : {}),
      ...(options.cyberAccessProgram !== undefined
        ? { cyberAccessProgram: options.cyberAccessProgram }
        : {}),
      ...(!remembered ? { nativeRuntimeConsent: restriction.runtimeId } : {}),
      sandboxMode: "off",
      permissionMode: "full",
      expectedLifecycleRevision: recovery.lifecycleRevision,
      expectedPermissionMode: recovery.expectedPermissionMode,
      expectedSandboxMode: recovery.expectedSandboxMode,
      ...(remembered
        ? {}
        : { expectedNativeRuntimeConsent: recovery.expectedNativeRuntimeConsent }),
    },
    {
      agentId: options.agentId,
      expectedSessionId: recovery.sessionId,
      ownsModelOverride: options.canDispatch,
      canDispatch: canRecover,
    },
  );
}

export function recoverModelChange(
  host: ChatModelSettingsHost,
  restriction: AgentRuntimeRestrictionErrorDetails,
  targetSessionKey: string,
  patch: Pick<SessionPatch, "model" | "agentRuntime" | "cyberAccessProgram">,
  selection: ChatModelSelection,
) {
  const { agentRuntime, model, cyberAccessProgram } = patch;
  return confirmChatNativeRuntimeRecovery(
    host,
    restriction,
    targetSessionKey,
    { model, cyberAccessProgram },
    selection,
    () => !agentRuntime || agentRuntime === restriction.runtimeId,
  );
}

async function confirmChatNativeRuntimeRecovery(
  host: ChatModelSettingsHost,
  restriction: AgentRuntimeRestrictionErrorDetails,
  targetSessionKey: string,
  modelPatch: Pick<SessionPatch, "model" | "cyberAccessProgram"> | undefined,
  selection: ChatModelSelection,
  selectionUnchanged: () => boolean = () => true,
  retriesMessage = false,
): Promise<boolean> {
  const { owner, ownsSelection, agentScope } = selection;
  const canRecover = () => ownsSelection() && selectionUnchanged();
  try {
    const materializedSessionId = restriction.recovery?.sessionId;
    if (selection.expectedSessionId === undefined && materializedSessionId) {
      if (!ownsSelection() && !ownsSelection(materializedSessionId)) {
        return false;
      }
      await refreshChatSessionListForTarget(host, { sessionKey: targetSessionKey, ...agentScope });
      if (!selection.adoptCreatedSession(materializedSessionId)) {
        return false;
      }
    }
    if (!ownsSelection()) {
      return false;
    }
    const recovered = await confirmNativeRuntimePermissionRecovery(
      host,
      targetSessionKey,
      restriction,
      {
        ...agentScope,
        ...modelPatch,
        expectedSessionId: selection.expectedSessionId,
        signal: owner.signal,
        retriesMessage,
        canDispatch: canRecover,
      },
    );
    if (!recovered && canRecover()) {
      const explanation = t(`chat.nativeRuntimeRecovery.reasons.${restriction.reason}`, {
        runtime: restriction.runtimeLabel,
      });
      setChatError(host, `${explanation} ${t("chat.nativeRuntimeRecovery.chooseAnother")}`);
    }
    if (!ownsSelection() || !recovered) {
      return false;
    }
    setChatError(
      host,
      recovered.listRefreshError
        ? t("chat.nativeRuntimeRecovery.refreshFailed", { error: recovered.listRefreshError })
        : null,
    );
    return true;
  } catch (error) {
    if (ownsSelection()) {
      setChatError(
        host,
        t("chat.nativeRuntimeRecovery.failed", { error: formatUiErrorDetails(error) }),
      );
    }
    return false;
  }
}

export async function retryRestrictedChatSend(
  host: ChatModelSettingsHost,
  targetSessionKey: string,
  selection: ChatModelSelection,
  restriction: AgentRuntimeRestrictionErrorDetails,
  snapshot: {
    model?: string;
    provider?: string;
    runtimeId?: string;
    modelValue: string;
  },
) {
  const unbound = selection.expectedSessionId === undefined;
  const { model, provider, runtimeId, modelValue } = snapshot;
  const recovered = await confirmChatNativeRuntimeRecovery(
    host,
    restriction,
    targetSessionKey,
    undefined,
    selection,
    () => {
      const row = readChatSettingsTargetRow(host, targetSessionKey);
      if (unbound) {
        return Boolean(
          modelValue &&
          resolvePreferredServerChatModelValue(
            row?.model,
            row?.modelProvider,
            host.chatModelCatalog,
          ) === modelValue &&
          row?.agentRuntime?.id === restriction.runtimeId &&
          (!runtimeId || runtimeId === restriction.runtimeId),
        );
      }
      return Boolean(
        modelValue &&
        row?.model === model &&
        row?.modelProvider === provider &&
        row?.agentRuntime?.id === runtimeId &&
        runtimeId === restriction.runtimeId,
      );
    },
    true,
  );
  if (!recovered) {
    return undefined;
  }
  const readRow = () => readChatSettingsTargetRow(host, targetSessionKey);
  const confirmed = readRow();
  const confirmedModel = confirmed?.model;
  const confirmedProvider = confirmed?.modelProvider;
  const confirmedRuntime = confirmed?.agentRuntime?.id;
  return () => {
    const current = readRow();
    return (
      selection.ownsSelection() &&
      current?.model === confirmedModel &&
      current?.modelProvider === confirmedProvider &&
      current?.agentRuntime?.id === confirmedRuntime
    );
  };
}
