import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createEnvelopeRuntime } from "../.build/index.js";

let now = 0n;
const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase3-retry-loop-"),
);
let runtime;

try {
  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "retry-loop.sqlite"),
      },
      replay: {
        healthConfirmationHeartbeats: 1,
        recoveryStabilizationMs: 0,
        pauseLiveFlowDuringReplay: true,
        retryBackoffMs: 10,
        retryBackoffMultiplier: 2,
        maxRetryBackoffMs: 25,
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
    id: "evt-phase3-retry",
    timestamp: now,
    payload: { example: "retry" },
  });
  runtime.observeHeartbeat("primary-api", now);
  runtime.queueReplay();

  let batch = runtime.claimReplayBatch(10);
  assert.equal(batch.length, 1);
  runtime.failReplay("failure-1");
  assert.equal(runtime.getSnapshot().replay.state, "retry_wait");
  assert.equal(runtime.getSnapshot().replay.retryCount, 1);
  assert.equal(runtime.getSnapshot().replay.retryAt, 10n);
  now = 9n;
  assert.deepEqual(runtime.claimReplayBatch(10), []);
  now = 10n;
  runtime.observeHeartbeat("primary-api", now);
  batch = runtime.claimReplayBatch(10);
  assert.equal(batch.length, 1);

  runtime.failReplay("failure-2");
  assert.equal(runtime.getSnapshot().replay.retryCount, 2);
  assert.equal(runtime.getSnapshot().replay.retryAt, 30n);
  now = 29n;
  assert.deepEqual(runtime.claimReplayBatch(10), []);
  now = 30n;
  runtime.observeHeartbeat("primary-api", now);
  batch = runtime.claimReplayBatch(10);
  assert.equal(batch.length, 1);

  runtime.failReplay("failure-3");
  assert.equal(runtime.getSnapshot().replay.retryCount, 3);
  assert.equal(runtime.getSnapshot().replay.retryAt, 55n);
  now = 54n;
  assert.deepEqual(runtime.claimReplayBatch(10), []);
  now = 55n;
  runtime.observeHeartbeat("primary-api", now);
  batch = runtime.claimReplayBatch(10);
  assert.equal(batch.length, 1);
  assert.equal(runtime.getSnapshot().replay.retryCount, 3);

  runtime.acknowledgeReplayBatch(batch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "idle");
  assert.equal(runtime.getSnapshot().replay.retryCount, 0);

  runtime.close();
  runtime = undefined;
  console.log("phase3-retry-loop-contract: ok");
} finally {
  runtime?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
