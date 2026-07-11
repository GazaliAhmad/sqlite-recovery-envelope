import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";

import { createEnvelopeRuntime } from "../.build/index.js";

const POPULATED_ROWS = 25_000;
const WARMUP_SNAPSHOTS = 10;
const MEASURED_SNAPSHOTS = 100;

const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase5-snapshot-benchmark-"),
);
const databasePath = join(tempRoot, "operator-benchmark.sqlite");
let runtime;
let database;

function percentile(sortedValues, percentileValue) {
  const index = Math.min(
    sortedValues.length - 1,
    Math.ceil(sortedValues.length * percentileValue) - 1,
  );
  return sortedValues[index];
}

try {
  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["benchmark-service"],
      reservoir: {
        databasePath,
        protectiveStopPendingRowLimit: POPULATED_ROWS,
      },
    },
    () => 100_000n,
  );
  runtime.close();
  runtime = undefined;

  database = new DatabaseSync(databasePath);
  const insert = database.prepare(`
    INSERT INTO ingress_events (
      event_id,
      monitor_ingest_at_ms,
      event_timestamp_ms,
      payload_json,
      routing_mode,
      replay_state,
      created_at_ms,
      updated_at_ms
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
  `);
  const replayStates = ["pending", "replaying", "delivered", "dead_letter"];

  database.exec("BEGIN IMMEDIATE");
  try {
    for (let index = 0; index < POPULATED_ROWS; index += 1) {
      const timestamp = 50_000 + index;
      insert.run(
        `benchmark-${index}`,
        timestamp,
        timestamp,
        JSON.stringify({ id: `benchmark-${index}`, timestamp: String(timestamp) }),
        "buffer_only",
        replayStates[index % replayStates.length],
        timestamp,
        timestamp,
      );
    }
    database.exec("COMMIT");
  } catch (error) {
    database.exec("ROLLBACK");
    throw error;
  }
  database.close();
  database = undefined;

  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["benchmark-service"],
      reservoir: {
        databasePath,
        protectiveStopPendingRowLimit: POPULATED_ROWS,
      },
    },
    () => 100_000n,
  );

  for (let index = 0; index < WARMUP_SNAPSHOTS; index += 1) {
    runtime.getInspectedSnapshot();
  }

  const durations = [];
  let finalSnapshot;
  for (let index = 0; index < MEASURED_SNAPSHOTS; index += 1) {
    const startedAt = performance.now();
    finalSnapshot = runtime.getInspectedSnapshot();
    durations.push(performance.now() - startedAt);
  }
  durations.sort((left, right) => left - right);

  assert.equal(finalSnapshot.backlog.pending, POPULATED_ROWS / 4);
  assert.equal(finalSnapshot.backlog.replaying, POPULATED_ROWS / 4);
  assert.equal(finalSnapshot.backlog.deadLetter, POPULATED_ROWS / 4);
  assert.equal(finalSnapshot.storagePressure.utilizationRatio, 0.25);
  assert.equal(finalSnapshot.backlog.oldestPendingAgeMs, 50_000);

  const result = {
    populatedRows: POPULATED_ROWS,
    measuredSnapshots: MEASURED_SNAPSHOTS,
    medianMs: Number(percentile(durations, 0.5).toFixed(3)),
    p95Ms: Number(percentile(durations, 0.95).toFixed(3)),
    maxMs: Number(durations.at(-1).toFixed(3)),
  };
  assert.equal(Number.isFinite(result.medianMs), true);
  assert.equal(Number.isFinite(result.p95Ms), true);
  console.log(`phase5-operator-snapshot-benchmark: ${JSON.stringify(result)}`);
} finally {
  runtime?.close();
  database?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
