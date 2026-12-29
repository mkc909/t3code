import { OrchestrationV2TurnItemJson } from "@t3tools/contracts/orchestrationV2";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";

import {
  COMPACTED_OUTPUT_DAYS,
  DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
  validateActiveStepRetentionPolicy,
  type ActiveStepRetentionPolicy,
} from "./ActiveStepRetentionPolicy.ts";
import { ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION } from "./ProjectionStore.ts";
import { DEFERRED_WORK_ITEM_TYPES, STEP_NODE_ITEM_TYPES } from "./threadHistoryPaging.ts";
import { expireToolItemOutput } from "./toolItemStorage.ts";

// A subagent's answer is stored in its parent, so its own steps age out first.
const SUBAGENT_IDLE_DAYS = 2;
const THREAD_IDLE_DAYS = 30;

const THREAD_PAGE_SIZE = 500;
const STEP_SCAN_PAGE_SIZE = 200;
// Bounds how long one statement holds the writer; see PURGE_BATCH_SIZE in ProjectionMaintenance.
const STEP_BATCH_SIZE = 50;
const NODE_PAGE_SIZE = 200;
// Each of these rows can hold megabytes, and a page is parsed in one go.
const OUTPUT_PAGE_SIZE = 10;
// Smaller rows save less than the write costs.
const MIN_EXPIRED_ITEM_BYTES = 4 * 1024;

const decodeItem = Schema.decodeUnknownOption(Schema.fromJsonString(OrchestrationV2TurnItemJson));
const encodeItem = Schema.encodeSync(Schema.fromJsonString(OrchestrationV2TurnItemJson));

/** Names the row that holds the newest compaction whose earlier output is already gone. */
export const expiredOutputMark = (threadId: string) => `expired-output:${threadId}`;

/** CTE of threads whose history a live run fork, or a fork of it, still shows, or a pending merge-back reads. */
export const shownThreads = (sql: SqlClient.SqlClient) => sql`shown(thread_id) AS (
    SELECT CASE WHEN json_valid(payload_json)
      THEN json_extract(payload_json, '$.forkedFrom.threadId') END
    FROM orchestration_v2_projection_threads
    WHERE deleted_at IS NULL
      AND (CASE WHEN json_valid(payload_json)
        THEN json_extract(payload_json, '$.forkedFrom.type') END) = 'run'
    UNION
    SELECT transfer.source_thread_id
    FROM orchestration_v2_projection_context_transfers AS transfer
    JOIN orchestration_v2_projection_threads AS target
      ON target.thread_id = transfer.target_thread_id
    WHERE transfer.type = 'merge_back' AND transfer.status = 'pending'
      AND target.deleted_at IS NULL
    UNION
    SELECT CASE WHEN json_valid(fork.payload_json)
      THEN CASE WHEN json_extract(fork.payload_json, '$.forkedFrom.type') = 'run'
        THEN json_extract(fork.payload_json, '$.forkedFrom.threadId') END
      -- A damaged fork row no longer names its source, but the transfer that made the fork does.
      ELSE (
        SELECT transfer.source_thread_id
        FROM orchestration_v2_projection_context_transfers AS transfer
        WHERE transfer.type = 'fork' AND transfer.target_thread_id = fork.thread_id
      ) END
    FROM shown
    JOIN orchestration_v2_projection_threads AS fork ON fork.thread_id = shown.thread_id
  )`;

/**
 * Deletes tool calls, their output and reasoning that nobody reads anymore. Messages, answers,
 * failed steps, checkpoints and anything the timeline shows inline stay.
 */
export const makeStepRetention = (sql: SqlClient.SqlClient) => {
  const stepTypes = sql.in(DEFERRED_WORK_ITEM_TYPES);
  // Both rules check this again in their write, since a pass runs for hours beside new forks.
  const protectedThread = sql`(
    -- Restoring files checks a side chat's steps to learn whether it touched them.
    -- A damaged row may be a side chat.
    CASE WHEN json_valid(thread.payload_json)
      THEN json_extract(thread.payload_json, '$.lineage.sideChat') IS 1 ELSE 1 END
    OR thread.thread_id IN (
      WITH RECURSIVE ${shownThreads(sql)}
      SELECT thread_id FROM shown WHERE thread_id IS NOT NULL
    )
  )`;
  // A provider's own subagent works in turns without a run.
  const working = sql`(
    EXISTS (
      SELECT 1 FROM orchestration_v2_projection_runs AS run
      WHERE run.thread_id = thread.thread_id
        AND run.status IN ('preparing', 'queued', 'starting', 'running', 'waiting')
    )
    OR EXISTS (
      SELECT 1 FROM orchestration_v2_projection_nodes AS root
        INDEXED BY orchestration_v2_projection_nodes_live_idx
      WHERE root.thread_id = thread.thread_id AND root.kind = 'root_turn' AND root.run_id IS NULL
        AND root.status IN ('pending', 'starting', 'running', 'waiting')
    )
  )`;

  // Deleting a thread frees the recording that a preview_recording_stop result names.
  const unread = sql`status IN ('completed', 'interrupted', 'cancelled')
    AND inline_work_output = 0
    AND NOT (type = 'dynamic_tool'
      AND CASE WHEN json_valid(payload_json)
        THEN COALESCE(json_extract(payload_json, '$.toolName'), '') LIKE '%preview_recording_stop'
        ELSE 1 END)`;

  const cleanupDeletedItems = Effect.fnUntraced(function* (
    threadId: string,
    rows: ReadonlyArray<{ readonly id: string; readonly node_id: string | null }>,
    candidateNodeIds: Set<string>,
  ) {
    yield* sql`
      DELETE FROM orchestration_v2_turn_item_positions
      WHERE thread_id = ${threadId}
        AND turn_item_id IN ${sql.in(rows.map((row) => row.id))}
    `;
    for (const row of rows) {
      if (row.node_id !== null) candidateNodeIds.add(row.node_id);
    }
  });

  // Migration 136 dropped nodes_parent_idx, so check child parent_node_id references via a paced
  // reader pass up to maxNodeRowId, then guard deletes with both tail-rowid and event-seq watermarks.
  const deleteOrphanedStepNodes = Effect.fnUntraced(function* (
    threadId: string,
    candidateNodeIds: Set<string>,
    betweenPages: Effect.Effect<void>,
  ) {
    if (candidateNodeIds.size === 0) return;
    const [eventHead] = yield* sql<{ readonly max_seq: number }>`
      SELECT COALESCE(MAX(sequence), 0) AS max_seq
      FROM orchestration_events
        INDEXED BY idx_orchestration_events_agent_stream_sequence
      WHERE application_event_version = 2
        AND aggregate_kind = 'thread'
        AND stream_id = ${threadId}
    `.pipe(NodeSqliteClient.readOnly);
    const maxThreadEventSeq = eventHead?.max_seq ?? 0;
    const [head] = yield* sql<{ readonly max_rowid: number }>`
      SELECT COALESCE(MAX(rowid), 0) AS max_rowid FROM orchestration_v2_projection_nodes
    `.pipe(NodeSqliteClient.readOnly);
    const maxNodeRowId = head?.max_rowid ?? 0;
    if (maxNodeRowId === 0) {
      candidateNodeIds.clear();
      return;
    }

    for (let nullCursor = 0; candidateNodeIds.size > 0;) {
      const page = yield* sql<{
        readonly row_id: number;
        readonly parent_node_id: string | null;
      }>`
        SELECT rowid AS row_id, parent_node_id
        FROM orchestration_v2_projection_nodes
          INDEXED BY orchestration_v2_projection_nodes_thread_run_idx
        WHERE thread_id = ${threadId}
          AND run_id IS NULL
          AND rowid > ${nullCursor}
          AND rowid <= ${maxNodeRowId}
        ORDER BY rowid ASC
        LIMIT ${NODE_PAGE_SIZE}
      `.pipe(NodeSqliteClient.readOnly);
      for (const row of page) {
        if (row.parent_node_id !== null) candidateNodeIds.delete(row.parent_node_id);
      }
      yield* Effect.yieldNow;
      yield* betweenPages;
      const last = page.at(-1);
      if (last === undefined || page.length < NODE_PAGE_SIZE) break;
      nullCursor = last.row_id;
    }

    let lastRunId: string | undefined;
    let lastRowId = 0;
    while (candidateNodeIds.size > 0) {
      const page =
        lastRunId === undefined
          ? yield* sql<{
              readonly row_id: number;
              readonly run_id: string;
              readonly parent_node_id: string | null;
            }>`
              SELECT rowid AS row_id, run_id, parent_node_id
              FROM orchestration_v2_projection_nodes
                INDEXED BY orchestration_v2_projection_nodes_thread_run_idx
              WHERE thread_id = ${threadId}
                AND run_id IS NOT NULL
                AND rowid <= ${maxNodeRowId}
              ORDER BY run_id ASC, rowid ASC
              LIMIT ${NODE_PAGE_SIZE}
            `.pipe(NodeSqliteClient.readOnly)
          : yield* sql<{
              readonly row_id: number;
              readonly run_id: string;
              readonly parent_node_id: string | null;
            }>`
              SELECT rowid AS row_id, run_id, parent_node_id
              FROM orchestration_v2_projection_nodes
                INDEXED BY orchestration_v2_projection_nodes_thread_run_idx
              WHERE thread_id = ${threadId}
                AND run_id IS NOT NULL
                AND (run_id, rowid) > (${lastRunId}, ${lastRowId})
                AND rowid <= ${maxNodeRowId}
              ORDER BY run_id ASC, rowid ASC
              LIMIT ${NODE_PAGE_SIZE}
            `.pipe(NodeSqliteClient.readOnly);
      for (const row of page) {
        if (row.parent_node_id !== null) candidateNodeIds.delete(row.parent_node_id);
      }
      yield* Effect.yieldNow;
      yield* betweenPages;
      const last = page.at(-1);
      if (last === undefined || page.length < NODE_PAGE_SIZE) break;
      lastRunId = last.run_id;
      lastRowId = last.row_id;
    }

    if (candidateNodeIds.size === 0) return;
    const allCandidates = [...candidateNodeIds];
    const orderedCandidates: Array<{ readonly row_id: number; readonly node_id: string }> = [];
    for (let offset = 0; offset < allCandidates.length; offset += NODE_PAGE_SIZE) {
      const slice = allCandidates.slice(offset, offset + NODE_PAGE_SIZE);
      const rows = yield* sql<{ readonly row_id: number; readonly node_id: string }>`
        SELECT rowid AS row_id, node_id
        FROM orchestration_v2_projection_nodes
        WHERE thread_id = ${threadId}
          AND node_id IN ${sql.in(slice)}
          AND kind IN ('tool_call', 'reasoning')
          AND rowid <= ${maxNodeRowId}
      `.pipe(NodeSqliteClient.readOnly);
      orderedCandidates.push(...rows);
      yield* Effect.yieldNow;
    }
    orderedCandidates.sort((a, b) => a.row_id - b.row_id);

    for (let offset = 0; offset < orderedCandidates.length; offset += STEP_BATCH_SIZE) {
      const batch = orderedCandidates.slice(offset, offset + STEP_BATCH_SIZE).map((r) => r.node_id);
      yield* sql`
        DELETE FROM orchestration_v2_projection_nodes
        WHERE thread_id = ${threadId}
          AND node_id IN ${sql.in(batch)}
          AND kind IN ('tool_call', 'reasoning')
          AND NOT EXISTS (
            SELECT 1 FROM orchestration_v2_projection_turn_items AS other
              INDEXED BY orchestration_v2_projection_turn_items_node_ordinal_idx
            WHERE other.node_id = orchestration_v2_projection_nodes.node_id
          )
          AND NOT EXISTS (
            SELECT 1 FROM orchestration_v2_projection_subagents AS subagent
              INDEXED BY orchestration_v2_projection_subagents_parent_node_idx
            WHERE subagent.parent_node_id = orchestration_v2_projection_nodes.node_id
          )
          AND NOT EXISTS (
            SELECT 1 FROM orchestration_v2_projection_nodes AS newer
            WHERE newer.rowid > ${maxNodeRowId}
              AND newer.parent_node_id = orchestration_v2_projection_nodes.node_id
          )
          AND NOT EXISTS (
            SELECT 1 FROM orchestration_events AS ev
              INDEXED BY idx_orchestration_events_agent_stream_sequence
            WHERE ev.application_event_version = 2
              AND ev.aggregate_kind = 'thread'
              AND ev.stream_id = orchestration_v2_projection_nodes.thread_id
              AND ev.sequence > ${maxThreadEventSeq}
              AND ev.event_type = 'node.updated'
              AND json_extract(ev.payload_json, '$.parentNodeId') = orchestration_v2_projection_nodes.node_id
          )
      `;
      yield* Effect.yieldNow;
      if (offset + STEP_BATCH_SIZE < orderedCandidates.length) yield* betweenPages;
    }
  });

  const buildCustodyProtectedThread = (policy: ActiveStepRetentionPolicy) => {
    // Cheap scalar checks run before the recursive shownThreads CTE, and every clause yields 0 or 1.
    const clauses = [];
    if (policy.protectArchivedThreads) {
      clauses.push(sql`thread.archived_at IS NOT NULL`);
    }
    if (policy.protectedThreadIds.length > 0) {
      clauses.push(sql`thread.thread_id IN ${sql.in(policy.protectedThreadIds)}`);
    }
    if (policy.protectedProjectIds.length > 0) {
      clauses.push(sql`thread.project_id IN ${sql.in(policy.protectedProjectIds)}`);
    }
    if (policy.protectPinnedThreads) {
      clauses.push(
        sql`(CASE WHEN json_valid(thread.payload_json)
          THEN json_extract(thread.payload_json, '$.pinnedAt') IS NOT NULL ELSE 1 END)`,
      );
    }
    clauses.push(protectedThread);
    const combined = clauses.reduce((acc, clause) => sql`${acc} OR ${clause}`);
    return sql`(${combined})`;
  };

  const validatePolicyOrWarn = Effect.fn("StepRetention.validatePolicyOrWarn")(function* (
    rawPolicy: ActiveStepRetentionPolicy,
    operation: string,
  ) {
    const validated = validateActiveStepRetentionPolicy(rawPolicy);
    if (!validated.ok) {
      yield* Effect.logWarning(`Invalid active step retention policy; skipping ${operation}`, {
        reason: validated.reason,
      });
      return null;
    }
    return validated.policy;
  });

  const deleteIdleSteps = Effect.fnUntraced(function* (
    now: DateTime.Utc,
    betweenPages: Effect.Effect<void>,
    rawPolicy: ActiveStepRetentionPolicy = DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
  ) {
    const policy = yield* validatePolicyOrWarn(rawPolicy, "idle thread step pruning");
    if (policy === null) return 0;
    const custodyProtected = buildCustodyProtectedThread(policy);
    const idleSince = (days: number) => DateTime.formatIso(DateTime.subtract(now, { days }));
    let deleted = 0;
    for (let cursor = 0; ;) {
      const threads = yield* sql<{
        readonly row_id: number;
        readonly thread_id: string;
        readonly updated_at: string;
        readonly idle: number;
      }>`
        SELECT thread.rowid AS row_id, thread.thread_id, thread.updated_at,
          thread.deleted_at IS NULL
            AND thread.updated_at <= CASE
              WHEN CASE WHEN json_valid(thread.payload_json)
                THEN json_extract(thread.payload_json, '$.lineage.relationshipToParent') = 'subagent'
                  OR json_type(thread.payload_json, '$.delegatedFrom') = 'object' END
              THEN ${idleSince(SUBAGENT_IDLE_DAYS)} ELSE ${idleSince(THREAD_IDLE_DAYS)}
            END
            AND NOT ${custodyProtected} AND NOT ${working} AS idle
        FROM orchestration_v2_projection_threads AS thread
        WHERE thread.rowid > ${cursor}
        ORDER BY thread.rowid LIMIT ${THREAD_PAGE_SIZE}
      `.pipe(NodeSqliteClient.readOnly);
      yield* betweenPages;
      for (const thread of threads) {
        if (thread.idle !== 1) continue;
        const candidateNodeIds = new Set<string>();
        for (;;) {
          const removed = yield* sql.withTransaction(
            Effect.gen(function* () {
              const rows = yield* sql<{ readonly id: string; readonly node_id: string | null }>`
                DELETE FROM orchestration_v2_projection_turn_items
                WHERE rowid IN (
                  SELECT rowid FROM orchestration_v2_projection_turn_items
                    INDEXED BY orchestration_v2_projection_turn_items_thread_type_idx
                  WHERE thread_id = ${thread.thread_id} AND type IN ${stepTypes} AND ${unread}
                  LIMIT ${STEP_BATCH_SIZE}
                )
                  -- The thread may have woken, been archived, pinned, deleted, or forked since read.
                  AND EXISTS (
                    SELECT 1 FROM orchestration_v2_projection_threads AS thread
                    WHERE thread.thread_id = ${thread.thread_id}
                      AND thread.deleted_at IS NULL
                      AND thread.updated_at = ${thread.updated_at}
                      AND NOT ${custodyProtected} AND NOT ${working}
                  )
                RETURNING turn_item_id AS id, node_id
              `;
              if (rows.length === 0) return 0;
              yield* cleanupDeletedItems(thread.thread_id, rows, candidateNodeIds);
              return rows.length;
            }),
          );
          deleted += removed;
          yield* Effect.yieldNow;
          yield* betweenPages;
          if (removed < STEP_BATCH_SIZE) break;
        }
        yield* deleteOrphanedStepNodes(thread.thread_id, candidateNodeIds, betweenPages);
      }
      const last = threads.at(-1);
      if (last === undefined || threads.length < THREAD_PAGE_SIZE) return deleted;
      cursor = last.row_id;
    }
  });

  const oldCompaction = (cutoff: string) => sql`
    compaction.type = 'compaction' AND compaction.status = 'completed'
    AND compaction.updated_at <= ${cutoff}
    AND NOT EXISTS (
      SELECT 1 FROM orchestration_v2_projection_runs AS run
      WHERE run.run_id = compaction.run_id AND run.status = 'rolled_back'
    )`;
  // A scheduled task or another provider compacts only its own conversation.
  const compactedPast = (cutoff: string) => sql`EXISTS (
    SELECT 1 FROM orchestration_v2_projection_turn_items AS compaction
      INDEXED BY orchestration_v2_projection_turn_items_thread_type_idx
    WHERE compaction.thread_id = item.thread_id AND ${oldCompaction(cutoff)}
      AND compaction.provider_thread_id IS item.provider_thread_id
      AND compaction.ordinal > item.ordinal
      -- A command can start before a compaction and print its result after it.
      AND compaction.updated_at >= item.updated_at
  )`;

  const deleteMatchingSteps = Effect.fnUntraced(function* (
    threadId: string,
    eligible: typeof unread,
    maxOrdinal: number | null,
    betweenPages: Effect.Effect<void>,
    candidateNodeIds: Set<string>,
    threadProtected = protectedThread,
  ) {
    const upperBound = maxOrdinal === null ? sql`` : sql`AND item.ordinal < ${maxOrdinal}`;
    let deleted = 0;
    for (let cursor = -1; ;) {
      const rows = yield* sql<{
        readonly row_id: number;
        readonly ordinal: number;
        readonly eligible: number;
      }>`
        SELECT item.rowid AS row_id, item.ordinal, ${eligible} AS eligible
        FROM orchestration_v2_projection_turn_items AS item
          INDEXED BY orchestration_v2_projection_turn_items_window_ordinal_idx
        WHERE item.thread_id = ${threadId}
          AND item.ordinal > ${cursor}
          ${upperBound}
          AND item.inline_work_output >= 0
        ORDER BY item.ordinal
        LIMIT ${STEP_SCAN_PAGE_SIZE}
      `.pipe(NodeSqliteClient.readOnly);
      yield* Effect.yieldNow;
      yield* betweenPages;
      const candidates = rows.filter((row) => row.eligible === 1).map((row) => row.row_id);
      for (let offset = 0; offset < candidates.length; offset += STEP_BATCH_SIZE) {
        const batchRowIds = candidates.slice(offset, offset + STEP_BATCH_SIZE);
        const removed = yield* sql.withTransaction(
          Effect.gen(function* () {
            const deletedRows = yield* sql<{
              readonly id: string;
              readonly node_id: string | null;
            }>`
              DELETE FROM orchestration_v2_projection_turn_items AS item
              WHERE item.rowid IN ${sql.in(batchRowIds)}
                AND item.thread_id = ${threadId}
                AND ${eligible}
                AND EXISTS (
                  SELECT 1 FROM orchestration_v2_projection_threads AS thread
                  WHERE thread.thread_id = ${threadId}
                    AND thread.deleted_at IS NULL
                    AND NOT ${threadProtected}
                )
              RETURNING turn_item_id AS id, node_id
            `;
            if (deletedRows.length === 0) return 0;
            yield* cleanupDeletedItems(threadId, deletedRows, candidateNodeIds);
            return deletedRows.length;
          }),
        );
        deleted += removed;
        yield* Effect.yieldNow;
      }
      const last = rows.at(-1);
      if (last === undefined || rows.length < STEP_SCAN_PAGE_SIZE) return deleted;
      cursor = last.ordinal;
    }
  });

  const deleteActiveThreadSteps = Effect.fnUntraced(function* (
    now: DateTime.Utc,
    betweenPages: Effect.Effect<void>,
    rawPolicy: ActiveStepRetentionPolicy = DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
  ) {
    const policy = yield* validatePolicyOrWarn(rawPolicy, "active thread step pruning");
    if (policy === null) return 0;
    const activeProtectedThread = buildCustodyProtectedThread(policy);
    const activeStepCutoff = DateTime.formatIso(
      DateTime.subtract(now, { days: policy.stepRetentionDays }),
    );
    const compactedStepCutoff = DateTime.formatIso(
      DateTime.subtract(now, { days: policy.compactedStepDays }),
    );
    const compactedPastCutoff = compactedPast(compactedStepCutoff);
    const compactedEligible = sql`
      item.type IN ${stepTypes}
      AND ${unread}
      AND ${compactedPastCutoff}
      AND (
        (
          item.run_id IS NOT NULL
          AND EXISTS (
            SELECT 1 FROM orchestration_v2_projection_runs AS run
            WHERE run.run_id = item.run_id
              AND run.thread_id = item.thread_id
              AND run.status IN ('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')
          )
        )
        OR (
          item.run_id IS NULL
          AND NOT EXISTS (
            SELECT 1 FROM orchestration_v2_projection_nodes AS root
              INDEXED BY orchestration_v2_projection_nodes_live_idx
            WHERE root.thread_id = item.thread_id
              AND root.kind = 'root_turn'
              AND root.run_id IS NULL
              AND root.status IN ('pending', 'starting', 'running', 'waiting')
          )
        )
      )`;
    let deleted = 0;

    for (let cursor = 0; ;) {
      const threads = yield* sql<{
        readonly row_id: number;
        readonly thread_id: string;
        readonly retain_from_ordinal: number | null;
        readonly max_compaction_ordinal: number | null;
      }>`
        SELECT thread.rowid AS row_id, thread.thread_id,
          (
            SELECT run.ordinal FROM orchestration_v2_projection_runs AS run
              INDEXED BY orchestration_v2_projection_runs_thread_ordinal_idx
            WHERE run.thread_id = thread.thread_id
            ORDER BY run.ordinal DESC
            LIMIT 1 OFFSET ${policy.retainedRuns - 1}
          ) AS retain_from_ordinal,
          (
            SELECT MAX(compaction.ordinal) FROM orchestration_v2_projection_turn_items AS compaction
              INDEXED BY orchestration_v2_projection_turn_items_thread_type_idx
            WHERE compaction.thread_id = thread.thread_id
              AND ${oldCompaction(compactedStepCutoff)}
          ) AS max_compaction_ordinal
        FROM orchestration_v2_projection_threads AS thread
        WHERE thread.rowid > ${cursor}
          AND thread.deleted_at IS NULL
          AND NOT ${activeProtectedThread}
        ORDER BY thread.rowid LIMIT ${THREAD_PAGE_SIZE}
      `.pipe(NodeSqliteClient.readOnly);
      yield* betweenPages;

      for (const thread of threads) {
        const candidateNodeIds = new Set<string>();
        if (thread.retain_from_ordinal !== null) {
          const retainFromOrdinal = thread.retain_from_ordinal;
          const standingEligible = sql`
            item.type IN ${stepTypes}
            AND ${unread}
            AND item.updated_at <= ${activeStepCutoff}
            AND item.run_id IS NOT NULL
            AND EXISTS (
              SELECT 1 FROM orchestration_v2_projection_runs AS run
              WHERE run.run_id = item.run_id
                AND run.thread_id = item.thread_id
                AND run.ordinal < ${retainFromOrdinal}
                AND run.status IN ('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')
            )`;
          deleted += yield* deleteMatchingSteps(
            thread.thread_id,
            standingEligible,
            null,
            betweenPages,
            candidateNodeIds,
            activeProtectedThread,
          );
        }

        if (thread.max_compaction_ordinal !== null) {
          deleted += yield* deleteMatchingSteps(
            thread.thread_id,
            compactedEligible,
            thread.max_compaction_ordinal,
            betweenPages,
            candidateNodeIds,
            activeProtectedThread,
          );
        }

        yield* deleteOrphanedStepNodes(thread.thread_id, candidateNodeIds, betweenPages);
      }

      const last = threads.at(-1);
      if (last === undefined || threads.length < THREAD_PAGE_SIZE) return deleted;
      cursor = last.row_id;
    }
  });

  const expireCompactedOutput = Effect.fnUntraced(function* (
    now: DateTime.Utc,
    betweenPages: Effect.Effect<void>,
    rawPolicy: ActiveStepRetentionPolicy = DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
  ) {
    const policy = yield* validatePolicyOrWarn(rawPolicy, "compacted output expiration");
    if (policy === null) return 0;
    const custodyProtected = buildCustodyProtectedThread(policy);
    const cutoff = DateTime.formatIso(DateTime.subtract(now, { days: COMPACTED_OUTPUT_DAYS }));
    const oldOutputCompaction = oldCompaction(cutoff);
    const compactedPastCutoff = compactedPast(cutoff);
    const threads = yield* sql<{
      readonly thread_id: string;
      readonly after: number;
      readonly before: number;
    }>`
      SELECT * FROM (
        SELECT thread.thread_id,
          COALESCE((
            SELECT last_sequence FROM orchestration_v2_projection_metadata
            WHERE projection_name = ${expiredOutputMark("")} || thread.thread_id
          ), -1) AS after,
          (
            SELECT MAX(compaction.ordinal) FROM orchestration_v2_projection_turn_items AS compaction
              INDEXED BY orchestration_v2_projection_turn_items_thread_type_idx
            WHERE compaction.thread_id = thread.thread_id AND ${oldOutputCompaction}
          ) AS before
        FROM orchestration_v2_projection_threads AS thread
        WHERE thread.deleted_at IS NULL AND NOT ${custodyProtected}
      ) WHERE before > after
    `.pipe(NodeSqliteClient.readOnly);
    let expired = 0;
    for (const { thread_id: threadId, after, before } of threads) {
      yield* betweenPages;
      const mark = (ordinal: number) => sql`
        INSERT INTO orchestration_v2_projection_metadata (
          projection_name, schema_version, last_sequence, updated_at
        ) VALUES (
          ${expiredOutputMark(threadId)}, ${ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION},
          ${ordinal}, ${DateTime.formatIso(now)}
        )
        ON CONFLICT (projection_name) DO UPDATE SET
          last_sequence = excluded.last_sequence, updated_at = excluded.updated_at
      `;
      for (let cursor = after; ;) {
        const rows = yield* sql<{
          readonly row_id: number;
          readonly ordinal: number;
          readonly payload_json: string;
        }>`
          SELECT rowid AS row_id, ordinal, payload_json
          FROM orchestration_v2_projection_turn_items AS item
            INDEXED BY orchestration_v2_projection_turn_items_window_ordinal_idx
          WHERE thread_id = ${threadId} AND ordinal > ${cursor} AND ordinal < ${before}
            AND inline_work_output >= 0
            AND type IN ('command_execution', 'dynamic_tool')
            AND octet_length(payload_json) > ${MIN_EXPIRED_ITEM_BYTES} AND ${unread}
            AND ${compactedPastCutoff}
          ORDER BY ordinal LIMIT ${OUTPUT_PAGE_SIZE}
        `.pipe(NodeSqliteClient.readOnly);
        const pendingUpdates = rows.flatMap((row) => {
          const item = decodeItem(row.payload_json);
          if (item._tag === "None") return [];
          if (item.value.type !== "command_execution" && item.value.type !== "dynamic_tool")
            return [];
          return [
            {
              rowId: row.row_id,
              payloadJson: row.payload_json,
              expiredPayload: encodeItem(expireToolItemOutput(item.value)),
            },
          ];
        });
        const done = rows.length < OUTPUT_PAGE_SIZE;
        cursor = rows.at(-1)?.ordinal ?? cursor;
        const pageExpired = yield* sql.withTransaction(
          Effect.gen(function* () {
            const allowed = yield* sql<{ readonly ok: number }>`
              SELECT 1 AS ok FROM orchestration_v2_projection_threads AS thread
              WHERE thread.thread_id = ${threadId}
                AND thread.deleted_at IS NULL
                AND NOT ${custodyProtected}
            `;
            if (allowed.length === 0) return -1;
            let updatedCount = 0;
            for (const update of pendingUpdates) {
              const updatedRows = yield* sql<{ readonly updated: number }>`
                UPDATE orchestration_v2_projection_turn_items AS item
                SET payload_json = ${update.expiredPayload}
                WHERE item.rowid = ${update.rowId} AND item.thread_id = ${threadId}
                  AND item.payload_json = ${update.payloadJson} AND ${compactedPastCutoff}
                  AND EXISTS (
                    SELECT 1 FROM orchestration_v2_projection_threads AS thread
                    WHERE thread.thread_id = item.thread_id
                      AND thread.deleted_at IS NULL
                      AND NOT ${custodyProtected}
                  )
                RETURNING 1 AS updated
              `;
              updatedCount += updatedRows.length;
            }
            yield* mark(done ? before : cursor);
            return updatedCount;
          }),
        );
        if (pageExpired < 0) break;
        expired += pageExpired;
        yield* Effect.yieldNow;
        yield* betweenPages;
        if (done) break;
      }
    }
    return expired;
  });

  /**
   * A finished step's node repeats its item, so `withStepNodes` in ProjectionStore rebuilds it for
   * clients. A run's node goes only under its last attempt, where the rebuild puts it, and only
   * once the run is over: a steer can still start another attempt of a running one.
   */
  const deleteStepNodes = Effect.fnUntraced(function* (betweenPages: Effect.Effect<void>) {
    const rebuilt = sql`
      node.kind IN ('tool_call', 'assistant_message', 'reasoning')
      AND node.status IN ('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')
      AND EXISTS (
        SELECT 1 FROM orchestration_v2_projection_turn_items AS item
          INDEXED BY orchestration_v2_projection_turn_items_node_ordinal_idx
        WHERE item.node_id = node.node_id AND item.run_id IS node.run_id
          AND item.status = node.status
          AND item.type IN ${sql.in(STEP_NODE_ITEM_TYPES)}
      )
      AND (node.run_id IS NULL OR (
        EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs AS run
          WHERE run.run_id = node.run_id
            AND run.status IN ('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')
        )
        AND node.root_node_id = (
          SELECT root_node_id FROM orchestration_v2_projection_run_attempts AS attempt
          WHERE attempt.run_id = node.run_id
          ORDER BY attempt.attempt_ordinal DESC LIMIT 1
        )
      ))`;
    let deleted = 0;
    for (let cursor = Number.MAX_SAFE_INTEGER; ;) {
      const nodes = yield* sql<{
        readonly row_id: number;
        readonly node_id: string;
        readonly rebuilt: number;
      }>`
        SELECT node.rowid AS row_id, node.node_id, ${rebuilt} AS rebuilt
        FROM orchestration_v2_projection_nodes AS node
        WHERE node.rowid < ${cursor}
        ORDER BY node.rowid DESC LIMIT ${NODE_PAGE_SIZE}
      `.pipe(NodeSqliteClient.readOnly);
      const nodeIds = nodes.filter((node) => node.rebuilt === 1).map((node) => node.node_id);
      yield* Effect.yieldNow;
      if (nodeIds.length > 0) {
        // Other writes ran since the read, and a new node can hold a deleted one's rowid.
        const rows = yield* sql`
          DELETE FROM orchestration_v2_projection_nodes AS node
          WHERE node.node_id IN ${sql.in(nodeIds)} AND ${rebuilt}
          RETURNING 1
        `;
        deleted += rows.length;
        yield* Effect.yieldNow;
      }
      yield* betweenPages;
      const last = nodes.at(-1);
      if (last === undefined || nodes.length < NODE_PAGE_SIZE) return deleted;
      cursor = last.row_id;
    }
  });

  return { deleteIdleSteps, deleteActiveThreadSteps, expireCompactedOutput, deleteStepNodes };
};
