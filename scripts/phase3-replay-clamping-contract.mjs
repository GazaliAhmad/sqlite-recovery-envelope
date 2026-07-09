import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createEnvelopeRuntime } from "../.build/index.js";

let now = 0n;
const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase3-replay-clamping-"),
);
let runtime;

try {
  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "clamping.sqlite"),
        rollingBufferWindowMs: 10_000,
        fullOutageMaxWindowMs: 20_000,
        pruneIntervalMs: 1_000,
        pruneBatchSize: 10,
      },
      replay: {
        healthConfirmationHeartbeats: 1,
        pauseLiveFlowDuringReplay: true,
        retryBackoffMs: 5_000,
      },
      health: {
        "primary-api": {
          degradedAfterMs: 10,
          offlineAfterMs: 20,
        },
      },
    },
    () => now,
  );

  runtime.inspectIngress({
    id: "evt-phase3-backlog",
    timestamp: now,
    payload: { example: "backlog" },
  });
  runtime.observeHeartbeat("primary-api", now);

  assert.deepEqual(runtime.claimReplayBatch(10), []);
  assert.equal(runtime.getSnapshot().replay.state, "idle");
  assert.equal(runtime.getRoutingAssessment().routingMode, "normal");

  runtime.queueReplay();
  const replayBatch = runtime.claimReplayBatch(10);
  assert.equal(replayBatch.length, 1);
  assert.equal(runtime.getSnapshot().replay.state, "active");
  assert.equal(runtime.getSnapshot().reservoir.totalPendingRows, 0);
  assert.equal(runtime.getSnapshot().reservoir.totalReplayingRows, 1);
  assert.equal(runtime.getRoutingAssessment().routingMode, "gated_replay");
  assert.equal(runtime.getRoutingAssessment().reasonCode, "replay_gate_closed");

  const clampedIngress = runtime.inspectIngress({
    id: "evt-phase3-live-during-replay",
    timestamp: now,
    payload: { example: "clamped" },
  });
  assert.equal(clampedIngress.decision.action, "buffer_only");
  assert.equal(clampedIngress.decision.routingMode, "gated_replay");
  assert.equal(runtime.getSnapshot().reservoir.totalPendingRows, 1);

  runtime.acknowledgeReplayBatch(replayBatch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "queued");
  assert.equal(runtime.getRoutingAssessment().routingMode, "gated_replay");

  const secondBatch = runtime.claimReplayBatch(10);
  assert.equal(secondBatch.length, 1);
  runtime.acknowledgeReplayBatch(secondBatch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "idle");

  runtime.observeHeartbeat("primary-api", now);
  const postReplayIngress = runtime.inspectIngress({
    id: "evt-phase3-post-replay",
    timestamp: now,
    payload: { example: "recovered" },
  });
  assert.equal(postReplayIngress.decision.action, "accept");
  assert.equal(postReplayIngress.decision.routingMode, "normal");

  runtime.close();
  runtime = undefined;
  console.log("phase3-replay-clamping-contract: ok");
} finally {
  runtime?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
