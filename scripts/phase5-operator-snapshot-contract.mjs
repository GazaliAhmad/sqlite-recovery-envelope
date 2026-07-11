import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";

import {
  SQLiteReservoir,
  createEnvelopeRuntime,
  inspectEnvelopeSnapshot,
} from "../.build/index.js";

function createDecision({
  routingMode,
  reasonCode,
  action = "accept",
  deliveryMode = "direct",
  httpStatus = 202,
}) {
  return {
    action,
    routingMode,
    reasonCode,
    deliveryMode,
    reason: `operator contract reason: ${reasonCode}`,
    shouldBuffer: action === "buffer_only",
    shouldDeliverNow: action === "accept",
    httpStatus,
  };
}

function createSnapshot({
  routingMode = "normal",
  reasonCode = "healthy_dependencies",
  action = "accept",
  deliveryMode = "direct",
  httpStatus = 202,
  replayState = "idle",
  retryAt = null,
  retryCount = 0,
  lastError = null,
  affectedServices = [],
  counts = { online: 2, degraded: 0, offline: 0, total: 2 },
  reservoir = {},
  protectiveStopPendingRowLimit = null,
} = {}) {
  const decision = createDecision({
    routingMode,
    reasonCode,
    action,
    deliveryMode,
    httpStatus,
  });

  return {
    routingMode,
    ingressDecision: decision,
    routingAssessment: {
      routingMode,
      reasonCode,
      affectedServices,
      health: {
        counts,
        onlineServices: [],
        degradedServices: [],
        offlineServices: [],
      },
    },
    services: [],
    replay: {
      state: replayState,
      lastError,
      retryAt,
      retryCount,
      activeRowIds: replayState === "active" ? [1] : [],
    },
    reservoir: {
      totalRows: 0,
      totalPendingRows: 0,
      totalDeliveredRows: 0,
      totalReplayingRows: 0,
      totalDeadLetterRows: 0,
      oldestPendingTimestamp: null,
      ...reservoir,
    },
    reservoirLimits: {
      protectiveStopPendingRowLimit,
    },
  };
}

const empty = inspectEnvelopeSnapshot(createSnapshot(), 1_000n);
assert.equal(empty.schemaVersion, 1);
assert.equal(empty.observedAtMs, 1_000);
assert.equal(empty.status, "healthy");
assert.equal(empty.recommendedAction, "none");
assert.equal(empty.backlog.oldestPendingAgeMs, null);
assert.equal(empty.operatorAttention, false);
assert.equal(empty.operationalState, "normal");
assert.equal(empty.backlogPending, 0);
assert.deepEqual(empty.storagePressure, {
  pendingRows: 0,
  pendingRowLimit: null,
  remainingPendingRows: null,
  utilizationRatio: null,
  atOrAboveLimit: false,
  protectiveStopActive: false,
});

const zeroTimestamp = inspectEnvelopeSnapshot(
  createSnapshot({
    reservoir: {
      totalRows: 10,
      totalPendingRows: 4,
      totalDeliveredRows: 1,
      totalReplayingRows: 2,
      totalDeadLetterRows: 3,
      oldestPendingTimestamp: 0n,
    },
  }),
  250n,
);
assert.deepEqual(zeroTimestamp.backlog, {
  pending: 4,
  replaying: 2,
  deadLetter: 3,
  oldestPendingAgeMs: 250,
});

const approachingStorageLimit = inspectEnvelopeSnapshot(
  createSnapshot({
    reservoir: {
      totalRows: 8,
      totalPendingRows: 8,
      oldestPendingTimestamp: 0n,
    },
    protectiveStopPendingRowLimit: 10,
  }),
  250n,
);
assert.deepEqual(approachingStorageLimit.storagePressure, {
  pendingRows: 8,
  pendingRowLimit: 10,
  remainingPendingRows: 2,
  utilizationRatio: 0.8,
  atOrAboveLimit: false,
  protectiveStopActive: false,
});

const futureTimestamp = inspectEnvelopeSnapshot(
  createSnapshot({
    reservoir: {
      totalRows: 1,
      totalPendingRows: 1,
      oldestPendingTimestamp: 500n,
    },
  }),
  250n,
);
assert.equal(futureTimestamp.backlog.oldestPendingAgeMs, 0);

const mappingCases = [
  {
    snapshot: createSnapshot(),
    status: "healthy",
    action: "none",
  },
  {
    snapshot: createSnapshot({
      routingMode: "degraded_bypass",
      reasonCode: "degraded_dependencies",
      deliveryMode: "degraded",
      affectedServices: ["analytics-sink"],
      counts: { online: 1, degraded: 1, offline: 0, total: 2 },
    }),
    status: "degraded",
    action: "investigate_services",
  },
  {
    snapshot: createSnapshot({
      routingMode: "buffer_only",
      reasonCode: "offline_dependencies",
      action: "buffer_only",
      deliveryMode: "buffered",
      affectedServices: ["primary-api"],
      counts: { online: 1, degraded: 0, offline: 1, total: 2 },
    }),
    status: "degraded",
    action: "monitor_buffer_capacity",
  },
  {
    snapshot: createSnapshot({
      routingMode: "gated_replay",
      reasonCode: "replay_gate_closed",
      action: "buffer_only",
      deliveryMode: "replay",
      replayState: "active",
    }),
    status: "recovering",
    action: "monitor_recovery",
  },
  {
    snapshot: createSnapshot({
      routingMode: "gated_replay",
      reasonCode: "replay_retry_backoff",
      action: "buffer_only",
      deliveryMode: "replay",
      replayState: "retry_wait",
      retryAt: 1_500n,
      retryCount: 2,
      lastError: "temporary downstream failure",
    }),
    status: "recovering",
    action: "monitor_recovery",
  },
  {
    snapshot: createSnapshot({
      routingMode: "gated_replay",
      reasonCode: "replay_terminal_failure",
      action: "buffer_only",
      deliveryMode: "replay",
      replayState: "failed",
      retryCount: 3,
      lastError: "downstream unavailable",
    }),
    status: "critical",
    action: "restart_replay",
  },
  {
    snapshot: createSnapshot({
      routingMode: "protective_stop",
      reasonCode: "protective_storage_pressure",
      action: "pause",
      deliveryMode: "paused",
      httpStatus: 503,
      reservoir: {
        totalRows: 10,
        totalPendingRows: 10,
        oldestPendingTimestamp: 0n,
      },
      protectiveStopPendingRowLimit: 10,
    }),
    status: "critical",
    action: "relieve_storage_pressure",
  },
];

for (const mappingCase of mappingCases) {
  const inspected = inspectEnvelopeSnapshot(mappingCase.snapshot, 1_000n);
  assert.equal(inspected.status, mappingCase.status);
  assert.equal(inspected.recommendedAction, mappingCase.action);
}

const buffered = inspectEnvelopeSnapshot(mappingCases[2].snapshot, 1_000n);
assert.equal(buffered.ingress.acceptsIngress, true);
assert.equal(buffered.ingress.statusCode, 202);
assert.equal(buffered.recommendedAction, "monitor_buffer_capacity");

const retryWait = inspectEnvelopeSnapshot(mappingCases[4].snapshot, 1_000n);
assert.equal(retryWait.replay.retryAtMs, 1_500);
assert.equal(retryWait.replay.retryCount, 2);
assert.equal(retryWait.replay.lastError, "temporary downstream failure");

const protectiveStop = inspectEnvelopeSnapshot(mappingCases[6].snapshot, 1_000n);
assert.equal(protectiveStop.ingress.acceptsIngress, false);
assert.equal(protectiveStop.ingress.statusCode, 503);
assert.equal(protectiveStop.recommendedAction, "relieve_storage_pressure");
assert.deepEqual(protectiveStop.storagePressure, {
  pendingRows: 10,
  pendingRowLimit: 10,
  remainingPendingRows: 0,
  utilizationRatio: 1,
  atOrAboveLimit: true,
  protectiveStopActive: true,
});

assert.doesNotThrow(() => JSON.stringify(protectiveStop));

let now = 10_000n;
const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase5-operator-snapshot-"),
);
const databasePath = join(tempRoot, "operator.sqlite");
let runtime;
let queryDatabase;
const originalGetStats = SQLiteReservoir.prototype.getStats;
let statsReadCount = 0;

try {
  SQLiteReservoir.prototype.getStats = function getCountedStats() {
    statsReadCount += 1;
    return originalGetStats.call(this);
  };

  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath,
        protectiveStopPendingRowLimit: 10,
      },
    },
    () => now,
  );

  runtime.observeHeartbeat("primary-api", now);
  statsReadCount = 0;
  const runtimeEmpty = runtime.getInspectedSnapshot();
  assert.equal(statsReadCount, 1);
  assert.equal(runtimeEmpty.observedAtMs, 10_000);
  assert.equal(runtimeEmpty.backlog.oldestPendingAgeMs, null);
  assert.equal(runtimeEmpty.storagePressure.pendingRowLimit, 10);
  assert.equal(runtimeEmpty.storagePressure.remainingPendingRows, 10);

  runtime.inspectIngress({
    id: "evt-phase5-age",
    timestamp: now,
    payload: { example: "operator-age" },
  });
  now += 125n;
  statsReadCount = 0;
  const runtimePending = runtime.getInspectedSnapshot();
  assert.equal(statsReadCount, 1);
  assert.equal(runtimePending.backlog.pending, 1);
  assert.equal(runtimePending.backlog.oldestPendingAgeMs, 125);
  assert.equal(runtimePending.storagePressure.utilizationRatio, 0.1);

  runtime.close();
  runtime = undefined;
  SQLiteReservoir.prototype.getStats = originalGetStats;

  queryDatabase = new DatabaseSync(databasePath, { readOnly: true });
  const indexRow = queryDatabase
    .prepare(`
      SELECT name
      FROM sqlite_master
      WHERE type = 'index'
        AND name = 'idx_ingress_events_replay_state_ingest'
    `)
    .get();
  assert.equal(indexRow?.name, "idx_ingress_events_replay_state_ingest");

  const queryPlan = queryDatabase
    .prepare(`
      EXPLAIN QUERY PLAN
      WITH state_summary AS (
        SELECT
          replay_state,
          COUNT(*) AS row_count,
          MIN(monitor_ingest_at_ms) AS oldest_ingest
        FROM ingress_events INDEXED BY idx_ingress_events_replay_state_ingest
        GROUP BY replay_state
      )
      SELECT * FROM state_summary
    `)
    .all()
    .map((row) => String(row.detail))
    .join("\n");
  assert.match(
    queryPlan,
    /COVERING INDEX idx_ingress_events_replay_state_ingest/i,
  );

  queryDatabase.close();
  queryDatabase = undefined;
  console.log("phase5-operator-snapshot-contract: ok");
} finally {
  SQLiteReservoir.prototype.getStats = originalGetStats;
  runtime?.close();
  queryDatabase?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
