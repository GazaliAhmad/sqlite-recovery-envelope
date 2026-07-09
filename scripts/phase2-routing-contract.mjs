import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createEnvelopeRuntime } from "../.build/index.js";

let now = 0n;
const advance = (ms) => {
  now += BigInt(ms);
};

const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase2-routing-"),
);
let runtime;

try {
  runtime = createEnvelopeRuntime({
    monitoredServices: ["primary-api", "analytics-sink"],
    reservoir: {
      databasePath: join(tempRoot, "routing.sqlite"),
      rollingBufferWindowMs: 10_000,
      fullOutageMaxWindowMs: 20_000,
      pruneIntervalMs: 1_000,
      pruneBatchSize: 10,
      protectiveStopPendingRowLimit: 2,
    },
    health: {
      "primary-api": {
        degradedAfterMs: 10,
        offlineAfterMs: 20,
      },
      "analytics-sink": {
        degradedAfterMs: 10,
        offlineAfterMs: 20,
      },
    },
  }, () => now);

  const initialAssessment = runtime.getRoutingAssessment();
  assert.equal(initialAssessment.routingMode, "buffer_only");
  assert.equal(initialAssessment.reasonCode, "offline_dependencies");
  assert.deepEqual(initialAssessment.affectedServices, [
    "primary-api",
    "analytics-sink",
  ]);

  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);

  const healthyAssessment = runtime.getRoutingAssessment();
  assert.equal(healthyAssessment.routingMode, "normal");
  assert.equal(healthyAssessment.reasonCode, "healthy_dependencies");
  assert.equal(healthyAssessment.health.counts.online, 2);

  advance(12);
  runtime.observeHeartbeat("primary-api", now);

  const degradedAssessment = runtime.getRoutingAssessment();
  assert.equal(degradedAssessment.routingMode, "degraded_bypass");
  assert.equal(degradedAssessment.reasonCode, "degraded_dependencies");
  assert.deepEqual(degradedAssessment.affectedServices, ["analytics-sink"]);
  assert.equal(degradedAssessment.health.counts.degraded, 1);

  advance(10);

  const bufferOnlyAssessment = runtime.getRoutingAssessment();
  assert.equal(bufferOnlyAssessment.routingMode, "buffer_only");
  assert.equal(bufferOnlyAssessment.reasonCode, "offline_dependencies");
  assert.deepEqual(bufferOnlyAssessment.affectedServices, ["analytics-sink"]);
  assert.equal(runtime.getIngressDecision().httpStatus, 202);

  const { rowId } = runtime.inspectIngress({
    id: "evt-phase2",
    timestamp: now,
    payload: { example: true },
  });
  assert.equal(rowId, 1);

  runtime.queueReplay();
  const gatedAssessment = runtime.getRoutingAssessment();
  assert.equal(gatedAssessment.routingMode, "gated_replay");
  assert.equal(gatedAssessment.reasonCode, "replay_waiting_confirmation");
  assert.equal(runtime.getIngressDecision().httpStatus, 202);
  assert.match(runtime.getIngressDecision().reason, /waiting for healthy confirmation/i);

  runtime.resetReplay();
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);

  const second = runtime.inspectIngress({
    id: "evt-phase2-b",
    timestamp: now,
    payload: { example: "two" },
  });
  assert.equal(second.rowId, 2);

  const protectiveStopAssessment = runtime.getRoutingAssessment();
  assert.equal(protectiveStopAssessment.routingMode, "protective_stop");
  assert.equal(protectiveStopAssessment.reasonCode, "protective_storage_pressure");
  assert.equal(runtime.getIngressDecision().httpStatus, 503);

  const snapshot = runtime.getSnapshot();
  assert.equal(snapshot.routingAssessment.health.counts.total, 2);
  assert.equal(snapshot.ingressDecision.reasonCode, "protective_storage_pressure");

  const inspected = runtime.getInspectedSnapshot();
  assert.equal(inspected.operatorAttention, true);

  runtime.close();
  runtime = undefined;
  console.log("phase2-routing-contract: ok");
} finally {
  runtime?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
