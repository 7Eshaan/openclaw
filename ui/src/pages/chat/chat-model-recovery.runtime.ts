import type { AgentRuntimeRestrictionErrorDetails } from "../../../../packages/gateway-protocol/src/agent-runtime-restriction-error-details.js";
import { retryControlUiImport } from "../../app/stale-chunk-reload.ts";
import { t } from "../../i18n/index.ts";
import { registerModelControlsEnglish } from "../../i18n/locales/en-model-controls.ts";
import { resolvePreferredServerChatModelValue } from "../../lib/chat/model-ref.ts";
import { resolveChatModelOverrideValue } from "../../lib/chat/model-select-state.ts";
import { formatUiErrorDetails } from "../../lib/format-error.ts";
import { setChatError } from "./chat-history-state.ts";
import { claimChatModelSelection, type ChatModelSettingsHost } from "./chat-session.ts";

registerModelControlsEnglish();

export function captureChatNativeRuntimeRecovery(
  host: ChatModelSettingsHost,
  targetSessionKey: string,
): (restriction: AgentRuntimeRestrictionErrorDetails) => Promise<(() => boolean) | undefined> {
  const selection = claimChatModelSelection(host, targetSessionKey);
  const overrideValue = resolveChatModelOverrideValue({
    activeSession: selection.activeRow,
    chatModelCatalog: host.chatModelCatalog,
    modelOverrides: host.sessions.state.modelOverrides,
    sessionKey: targetSessionKey,
    sessionsResult: host.sessionsResult ?? null,
  });
  const modelValue =
    overrideValue ||
    resolvePreferredServerChatModelValue(
      host.sessionsResult?.defaults?.model,
      host.sessionsResult?.defaults?.modelProvider,
      host.chatModelCatalog,
    );
  const row = selection.activeRow;
  const snapshot = {
    model: row?.model,
    provider: row?.modelProvider,
    runtimeId: row?.agentRuntime?.id,
    modelValue,
  };
  return async (restriction) => {
    try {
      const { retryRestrictedChatSend } = await retryControlUiImport(
        () => import("./chat-native-runtime-recovery.ts"),
      );
      return retryRestrictedChatSend(host, targetSessionKey, selection, restriction, snapshot);
    } catch (error) {
      if (selection.ownsSelection()) {
        setChatError(
          host,
          t("chat.nativeRuntimeRecovery.failed", { error: formatUiErrorDetails(error) }),
        );
      }
      return undefined;
    }
  };
}
