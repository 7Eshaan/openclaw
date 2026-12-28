import path from "node:path";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { useSqliteWorkerFault } from "../../../test/helpers/sqlite-worker-fault.js";
import { buildChannelSourceTurnId } from "../../auto-reply/reply/source-turn-id.js";
import type { MediaFact } from "../../media/media-facts.js";
import { getMediaDir } from "../../media/store-path.js";
import { settleUserTurnPendingInput } from "../../sessions/user-turn-transcript-processing.js";
import { createUserTurnTranscriptRecorder } from "../../sessions/user-turn-transcript.js";
import {
  closeOpenClawAgentDatabasesAsync,
  closeOpenClawAgentDatabasesForTest,
  openOpenClawAgentDatabase,
} from "../../state/openclaw-agent-db.js";
import { clearRuntimeConfigSnapshot, setRuntimeConfigSnapshot } from "../runtime-snapshot.js";
import { upsertSessionEntryCore } from "./session-accessor.entry.js";
import { resolveSqliteScope, toDatabaseOptions } from "./session-accessor.sqlite-scope.js";
import { useTempSessionsFixture } from "./test-helpers.js";

export function usePendingInputRedeliveryFixture() {
  const transcriptFault = useSqliteWorkerFault([
    {
      name: "reject_transcript_append",
      match: /^insert into transcript_events\b/u,
      sql: `CREATE TEMP TRIGGER reject_transcript_append BEFORE INSERT ON main.transcript_events
      BEGIN SELECT RAISE(ABORT, 'UNIQUE constraint failed: transcript_events.seq'); END`,
    },
  ]);
  const fixture = useTempSessionsFixture("pending-input-redelivery-");
  const sessionId = "redelivery-session";
  let provider: string;
  const scope = () => ({
    agentId: "main",
    sessionKey: `agent:main:${provider}:direct:111`,
    sessionId,
    storePath: fixture.storePath(),
  });
  const storedRow = () =>
    openOpenClawAgentDatabase(toDatabaseOptions(resolveSqliteScope(scope())))
      .db.prepare(
        "SELECT input_id, run_id, state, consumed_event_id, request_hash, message_json FROM session_pending_inputs",
      )
      .get();
  beforeEach(async () => {
    provider = "telegram";
    const stateDir = path.resolve(fixture.sessionsDir(), "../../..");
    vi.stubEnv("OPENCLAW_HOME", stateDir);
    vi.stubEnv("OPENCLAW_STATE_DIR", undefined);
    vi.stubEnv("OPENCLAW_CONFIG_PATH", path.join(stateDir, "config", "openclaw.json"));
    expect(getMediaDir()).toBe(path.join(stateDir, "config", "media"));
    setRuntimeConfigSnapshot({ session: { store: fixture.storePath() } });
    await upsertSessionEntryCore(scope(), { sessionId, updatedAt: 1 });
  });
  afterEach(async () => {
    await closeOpenClawAgentDatabasesAsync();
    closeOpenClawAgentDatabasesForTest();
    clearRuntimeConfigSnapshot();
    vi.unstubAllEnvs();
  });

  // Mirrors get-reply-run-execute for a durable channel turn; each delivery mints a run.
  const attempt = (
    runId: string,
    media?: MediaFact[],
    text = "what is in this photo?",
    reclaimCancelledSourceTurn = true,
    messageId = "42",
    senderId?: string,
    options?: Pick<
      Parameters<typeof createUserTurnTranscriptRecorder>[0],
      "recoverMedia" | "beforeMessageWrite"
    > & {
      mediaImageLayout?: import("../../sessions/user-turn-input.types.js").UserTurnInput["mediaImageLayout"];
    },
  ) => {
    const recorder = createUserTurnTranscriptRecorder({
      ...options,
      reclaimCancelledSourceTurn,
      target: () => ({
        ...scope(),
        cwd: path.resolve(fixture.sessionsDir(), "../../../workspace"),
        sessionEntry: { sessionId, updatedAt: 1 },
      }),
      input: {
        text,
        ...(senderId ? { sender: { id: senderId } } : {}),
        idempotencyKey: buildChannelSourceTurnId({
          provider,
          conversationId: "111",
          messageId,
        }),
        media,
        mediaImageLayout: options?.mediaImageLayout,
      },
    });
    return { recorder, stage: () => recorder.stageApproved!({ runId, assertCurrent: () => {} }) };
  };
  const failAppend = async (recorder: ReturnType<typeof createUserTurnTranscriptRecorder>) => {
    transcriptFault.enable();
    const failure = await recorder.persistApproved().catch((error: unknown) => error);
    transcriptFault.disable();
    expect(String(failure)).toContain("UNIQUE constraint failed");
    return failure;
  };
  const failFirstAppend = async (
    media?: MediaFact[],
    endCause?: "user-stop",
    reclaim = true,
    text?: string,
    options?: Parameters<typeof attempt>[6],
  ) => {
    const original = attempt("ingress-attempt-1", media, text, reclaim, "42", undefined, options);
    expect(await original.stage()).toBe(true);
    const failure = await failAppend(original.recorder);
    if (endCause) {
      original.recorder.finishPendingInput!("cancelled", endCause);
      await original.recorder.waitForPendingInputSettlement?.();
    } else {
      await settleUserTurnPendingInput(original.recorder, undefined, failure);
    }
    return storedRow();
  };
  const answer = async (media?: MediaFact[]) => {
    const redelivery = attempt("ingress-attempt-2", media);
    expect(await redelivery.stage()).toBe(true);
    return redelivery;
  };

  return {
    fixture,
    sessionId,
    scope,
    storedRow,
    provider: () => provider,
    setProvider: (value: string) => {
      provider = value;
    },
    attempt,
    failFirstAppend,
    failAppend,
    answer,
  };
}
