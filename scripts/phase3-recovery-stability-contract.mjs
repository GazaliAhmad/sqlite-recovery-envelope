import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createEnvelopeRuntime } from "../.build/index.js";

let now = 0n;
const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase3-recovery-stability-"),
);
let runtime;

try {
  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "stability.sqlite"),
      },
      replay: {
        healthConfirmationHeartbeats: 2,
        recoveryStabilizationMs: 30,
        pauseLiveFlowDuringReplay: true,
        retryBackoffMs: 5_000,
      },
      health: {
        "primary-api": {
          degradedAfterMs: 50,
          offlineAfterMs: 100,
        },
      },
    },
    () => now,
  );

  runtime.inspectIngress({
    id: "evt-phase3-stability",
    timestamp: now,
    payload: { example: "backlog" },
  });

  runtime.observeHeartbeat("primary-api", now);
  now = 15n;
  runtime.observeHeartbeat("primary-api", now);
  runtime.queueReplay();
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");
  assert.deepEqual(runtime.claimReplayBatch(10), []);

  now = 29n;
  assert.deepEqual(runtime.claimReplayBatch(10), []);
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");

  now = 30n;
  const stableBatch = runtime.claimReplayBatch(10);
  assert.equal(stableBatch.length, 1);
  assert.equal(runtime.getSnapshot().replay.state, "active");
  runtime.releaseReplayBatch(stableBatch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "queued");

  now = 45n;
  runtime.overrideServiceState("primary-api", "degraded", "flapping dependency", now);
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");
  runtime.clearServiceStateOverride("primary-api", now);
  runtime.observeHeartbeat("primary-api", now);
  now = 60n;
  runtime.observeHeartbeat("primary-api", now);
  assert.deepEqual(runtime.claimReplayBatch(10), []);
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");

  now = 75n;
  const recoveredBatch = runtime.claimReplayBatch(10);
  assert.equal(recoveredBatch.length, 1);
  runtime.acknowledgeReplayBatch(recoveredBatch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "idle");

  runtime.close();
  runtime = undefined;
  console.log("phase3-recovery-stability-contract: ok");
} finally {
  runtime?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
