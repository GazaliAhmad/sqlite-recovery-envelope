import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createEnvelopeRuntime } from "../.build/index.js";

const MINUTE_MS = 60_000n;

const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase2-ten-minute-"),
);

let now = 0n;
let runtime;

try {
  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api", "analytics-sink"],
      reservoir: {
        databasePath: join(tempRoot, "ten-minute.sqlite"),
        rollingBufferWindowMs: "4h",
        fullOutageMaxWindowMs: "6h",
        pruneIntervalMs: "60s",
        pruneBatchSize: 10,
      },
      replay: {
        healthConfirmationHeartbeats: 2,
        pauseLiveFlowDuringReplay: true,
        retryBackoffMs: "5s",
      },
      health: {
        "primary-api": {
          degradedAfterMs: Number(2n * MINUTE_MS),
          offlineAfterMs: Number(3n * MINUTE_MS),
        },
        "analytics-sink": {
          degradedAfterMs: Number(2n * MINUTE_MS),
          offlineAfterMs: Number(3n * MINUTE_MS),
        },
      },
    },
    () => now,
  );

  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);

  const directIngress = runtime.inspectIngress({
    id: "evt-10m-direct",
    timestamp: now,
    payload: { phase: "healthy" },
  });
  assert.equal(directIngress.decision.action, "accept");
  assert.equal(runtime.getRoutingAssessment().routingMode, "normal");

  now = 1n * MINUTE_MS;
  runtime.overrideServiceState("analytics-sink", "offline", "dependency outage", now);
  const bufferedOne = runtime.inspectIngress({
    id: "evt-10m-buffer-1",
    timestamp: now,
    payload: { phase: "outage-1" },
  });
  assert.equal(bufferedOne.decision.action, "buffer_only");
  assert.equal(runtime.getRoutingAssessment().routingMode, "buffer_only");

  now = 2n * MINUTE_MS;
  const bufferedTwo = runtime.inspectIngress({
    id: "evt-10m-buffer-2",
    timestamp: now,
    payload: { phase: "outage-2" },
  });
  assert.equal(bufferedTwo.decision.action, "buffer_only");
  assert.equal(runtime.getSnapshot().reservoir.totalPendingRows, 3);

  now = 4n * MINUTE_MS;
  runtime.queueReplay();
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");
  assert.equal(runtime.getRoutingAssessment().reasonCode, "replay_waiting_confirmation");
  assert.deepEqual(runtime.claimReplayBatch(10), []);

  now = 5n * MINUTE_MS;
  runtime.clearServiceStateOverride("analytics-sink", now);
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");
  assert.deepEqual(runtime.claimReplayBatch(10), []);

  now = 6n * MINUTE_MS;
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  assert.equal(runtime.getSnapshot().replay.state, "queued");
  const firstReplayBatch = runtime.claimReplayBatch(10);
  assert.equal(firstReplayBatch.length, 3);
  assert.equal(runtime.getSnapshot().replay.state, "active");

  now = 7n * MINUTE_MS;
  runtime.failReplay("simulated downstream retry");
  assert.equal(runtime.getSnapshot().replay.state, "retry_wait");
  assert.equal(runtime.getRoutingAssessment().reasonCode, "replay_retry_backoff");

  now = 7n * MINUTE_MS + 4_999n;
  assert.deepEqual(runtime.claimReplayBatch(10), []);

  now = 8n * MINUTE_MS;
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  assert.deepEqual(runtime.claimReplayBatch(10), []);
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  const recoveredBatch = runtime.claimReplayBatch(10);
  assert.equal(recoveredBatch.length, 3);
  assert.equal(runtime.getSnapshot().replay.state, "active");

  now = 9n * MINUTE_MS;
  runtime.acknowledgeReplayBatch(recoveredBatch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "idle");
  assert.equal(runtime.getSnapshot().reservoir.totalPendingRows, 0);
  assert.equal(runtime.getSnapshot().reservoir.totalDeliveredRows, 3);

  now = 10n * MINUTE_MS;
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  assert.equal(runtime.pruneReservoir(), 0);
  assert.equal(runtime.getRoutingAssessment().routingMode, "normal");
  assert.equal(runtime.getSnapshot().reservoir.totalDeadLetterRows, 0);

  runtime.close();
  runtime = undefined;
  console.log("phase2-ten-minute-smoke-contract: ok");
} finally {
  runtime?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
