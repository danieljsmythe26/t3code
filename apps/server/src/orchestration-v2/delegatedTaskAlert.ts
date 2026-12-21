import {
  CommandId,
  MessageId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Subagent,
  type ThreadId,
} from "@t3tools/contracts";
import { reportLabel } from "@t3tools/provider-core/server/notification";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Hash from "effect/Hash";

import type { OrchestratorV2 } from "./Orchestrator.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

const quietMs = 5 * 60 * 1000;
export const alertPrefix = "message:delegated-task-alert:";

const readActivity = Effect.fnUntraced(function* (
  store: ProjectionStoreV2Shape,
  childId: ThreadId,
) {
  const { thread, runs, runtimeRequests, providerSessions } = yield* store.getThreadRecords(
    childId,
    ["runs", "runtimeRequests", "providerSessions"],
    { runStatuses: ["preparing", "starting", "running"], runtimeRequestStatuses: ["pending"] },
  );
  const parentId = thread.lineage.parentThreadId;
  if (
    parentId === null ||
    thread.forkedFrom?.type !== "node" ||
    thread.archivedAt !== null ||
    thread.deletedAt !== null ||
    runtimeRequests.some((request) => request.responseCapability.type === "live")
  )
    return null;
  const run = runs.at(-1);
  if (run === undefined) return null;
  const taskId = run.delegatedTaskId ?? thread.forkedFrom.nodeId;
  const last = yield* store.getRunActivity(childId, run.id);
  const session = providerSessions
    .filter((entry) => entry.providerInstanceId === run.providerInstanceId)
    .toSorted(
      (a, b) => DateTime.toEpochMillis(b.updatedAt) - DateTime.toEpochMillis(a.updatedAt),
    )[0];
  const lastAt = last?.at ?? DateTime.toEpochMillis(run.requestedAt);
  const sessionFailed =
    session?.status === "error" && DateTime.toEpochMillis(session.updatedAt) >= lastAt;
  const at = sessionFailed ? DateTime.toEpochMillis(session.updatedAt) : lastAt;
  const error = sessionFailed ? (session.lastError ?? "Provider session failed") : last?.error;
  const when = DateTime.formatIso(DateTime.makeUnsafe(at));
  // Providers can refresh an error timestamp while it waits in the parent's queue.
  // Only a changed error or intervening progress starts a new error episode.
  const episode =
    error === undefined
      ? `quiet:${at}`
      : `error:${last?.progressAt ?? "launch"}:${Hash.string(error)}`;
  const alertKey = `${taskId}:${run.id}:${episode}`;
  const remaining = error === undefined ? at + quietMs - (yield* Clock.currentTimeMillis) : 0;
  const activity =
    last === null
      ? "No provider output or tool activity since submission"
      : `Last activity was ${last.type.replaceAll("_", " ")} (${last.status})`;
  return {
    taskId,
    parentId,
    remaining,
    messageId: MessageId.make(`${alertPrefix}${alertKey}`),
    commandId: CommandId.make(`server:delegated-task-alert:${alertKey}`),
    detail:
      error === undefined
        ? `has had no visible progress for at least 5 minutes. ${activity} at ${when}. The task may still be working or waiting.`
        : `reported a provider error at ${when}: ${reportLabel(error) ?? "No details supplied"}`,
    summary:
      error === undefined
        ? "has had no visible progress for 5 minutes"
        : "reported a provider error",
  };
});

export const staleTaskAlert = Effect.fnUntraced(function* (
  store: ProjectionStoreV2Shape,
  childId: ThreadId,
  messageId: MessageId,
) {
  const current = yield* readActivity(store, childId);
  return current === null || current.remaining > 0 || current.messageId !== messageId;
});

function eligible(task: OrchestrationV2Subagent) {
  return (
    task.origin === "app_owned" &&
    task.result === null &&
    task.cancelledRunId === undefined &&
    task.completionDelivery?.state !== "disposed" &&
    (task.status === "running" || task.status === "pending")
  );
}

export const makeTaskAlerts = Effect.fnUntraced(function* (
  engine: OrchestratorV2["Service"],
  store: ProjectionStoreV2Shape,
) {
  const timers = yield* FiberMap.make<ThreadId>();
  const awaitingProgress = new Set<ThreadId>();
  const check = Effect.fn("DelegatedTaskAlerts.check")(
    function* (childId: ThreadId) {
      // Read the latest persisted progress at the deadline instead of resetting a timer per token.
      while (true) {
        const current = yield* readActivity(store, childId);
        if (current === null) return;
        if (current.remaining > 0) {
          yield* Effect.sleep(current.remaining);
          continue;
        }
        const { thread, subagents } = yield* store.getThreadRecords(
          current.parentId,
          ["subagents"],
          {
            subagentIds: [current.taskId],
          },
        );
        const task = subagents[0];
        if (
          thread.archivedAt !== null ||
          thread.deletedAt !== null ||
          task === undefined ||
          task.childThreadId !== childId ||
          !eligible(task)
        )
          return;
        awaitingProgress.add(childId);
        const label = reportLabel(task.title ?? undefined);
        yield* engine.dispatch({
          type: "message.dispatch",
          commandId: current.commandId,
          threadId: current.parentId,
          messageId: current.messageId,
          text: `Delegated task ${task.id} (${task.providerInstanceId}) ${current.detail}`,
          notification: {
            source: { kind: "delegated_task", taskIds: [task.id], childThreadId: childId },
            outcome: "updated",
            summary: `Delegated task${label === undefined ? "" : ` "${label}"`} ${current.summary}`,
          },
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
        });
        return;
      }
    },
    (effect, childId) =>
      effect.pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Checking delegated task progress failed", { childId, cause }),
        ),
      ),
  );
  const arm = (id: ThreadId) => FiberMap.run(timers, id, check(id)).pipe(Effect.asVoid);
  const handle = (event: OrchestrationV2DomainEvent) => {
    if (event.type === "subagent.updated") {
      const task = event.payload;
      if (task.origin !== "app_owned" || task.childThreadId === null) return Effect.void;
      awaitingProgress.delete(task.childThreadId);
      return eligible(task) ? arm(task.childThreadId) : FiberMap.remove(timers, task.childThreadId);
    }
    if (
      ((event.type === "turn-item.updated" || event.type === "provider-session.updated") &&
        awaitingProgress.delete(event.threadId)) ||
      (event.type === "provider-session.updated" && event.payload.status === "error") ||
      (event.type === "turn-item.updated" &&
        (event.payload.type === "error" ||
          (event.payload.type === "system_notice" && event.payload.level === "error"))) ||
      (event.type === "runtime-request.updated" && event.payload.status !== "pending")
    ) {
      return arm(event.threadId);
    }
    return Effect.void;
  };
  const recover = store.getRecoveryThreadIds("runtime").pipe(
    Effect.flatMap((ids) => Effect.forEach(ids, arm, { discard: true })),
    Effect.catchCause((cause) =>
      Effect.logWarning("Recovering delegated task alerts failed", { cause }),
    ),
  );
  return { handle, recover };
});
