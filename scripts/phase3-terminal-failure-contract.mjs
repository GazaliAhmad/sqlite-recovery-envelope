import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createEnvelopeRuntime } from "../.build/index.js";

let now = 0n;
const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase3-terminal-failure-"),
);
let runtime;

try {
  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "terminal.sqlite"),
      },
      replay: {
        healthConfirmationHeartbeats: 1,
        recoveryStabilizationMs: 0,
        pauseLiveFlowDuringReplay: true,
        retryBackoffMs: 10,
        retryBackoffMultiplier: 2,
        maxRetryBackoffMs: 25,
        maxReplayAttempts: 2,
      },
      health: {
        "primary-api": {
          degradedAfterMs: 100,
          offlineAfterMs: 200,
        },
      },
    },
    () => now,
  );

  runtime.inspectIngress({
    id: "evt-phase3-terminal",
    timestamp: now,
    payload: { example: "terminal" },
  });
  runtime.observeHeartbeat("primary-api", now);
  runtime.queueReplay();

  let batch = runtime.claimReplayBatch(10);
  assert.equal(batch.length, 1);
  runtime.failReplay("failure-1");
  assert.equal(runtime.getSnapshot().replay.state, "retry_wait");
  assert.equal(runtime.getSnapshot().replay.retryCount, 1);
  assert.equal(runtime.getRoutingAssessment().reasonCode, "replay_retry_backoff");

  now = 10n;
  runtime.observeHeartbeat("primary-api", now);
  batch = runtime.claimReplayBatch(10);
  assert.equal(batch.length, 1);
  runtime.failReplay("failure-2");
  assert.equal(runtime.getSnapshot().replay.state, "failed");
  assert.equal(runtime.getSnapshot().replay.retryCount, 2);
  assert.equal(runtime.getSnapshot().replay.retryAt, null);
  assert.equal(runtime.getRoutingAssessment().routingMode, "gated_replay");
  assert.equal(runtime.getRoutingAssessment().reasonCode, "replay_terminal_failure");
  assert.deepEqual(runtime.claimReplayBatch(10), []);

  const gatedIngress = runtime.inspectIngress({
    id: "evt-phase3-terminal-buffered",
    timestamp: now,
    payload: { example: "buffered" },
  });
  assert.equal(gatedIngress.decision.action, "buffer_only");
  assert.equal(gatedIngress.decision.reasonCode, "replay_terminal_failure");
  assert.equal(runtime.getSnapshot().reservoir.totalPendingRows, 2);

  runtime.queueReplay();
  assert.equal(runtime.getSnapshot().replay.state, "queued");
  assert.equal(runtime.getSnapshot().replay.retryCount, 0);
  const restartedBatch = runtime.claimReplayBatch(10);
  assert.equal(restartedBatch.length, 2);
  runtime.acknowledgeReplayBatch(restartedBatch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "idle");

  runtime.close();
  runtime = undefined;
  console.log("phase3-terminal-failure-contract: ok");
} finally {
  runtime?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
