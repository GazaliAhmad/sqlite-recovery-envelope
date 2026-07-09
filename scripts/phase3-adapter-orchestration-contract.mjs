import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { DeliveryRecoveryAdapter } from "../.build/index.js";

const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase3-adapter-orchestration-"),
);
let adapter;

try {
  let failReplayForEventTwo = true;
  const delivered = [];

  adapter = new DeliveryRecoveryAdapter(
    {
      async deliver(event, context) {
        delivered.push({ id: event.id, source: context.source });
        if (context.source === "replay" && event.id === "evt-adapter-2" && failReplayForEventTwo) {
          failReplayForEventTwo = false;
          throw new Error("adapter replay failure");
        }
      },
    },
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "adapter-orchestration.sqlite"),
      },
      replay: {
        healthConfirmationHeartbeats: 1,
        recoveryStabilizationMs: 0,
        pauseLiveFlowDuringReplay: true,
        retryBackoffMs: 10,
        retryBackoffMultiplier: 2,
        maxRetryBackoffMs: 25,
        maxReplayAttempts: 1,
      },
      health: {
        "primary-api": {
          degradedAfterMs: 100,
          offlineAfterMs: 200,
        },
      },
    },
  );

  await adapter.ingest({
    id: "evt-adapter-1",
    timestamp: 0n,
    payload: { example: "one" },
  });
  await adapter.ingest({
    id: "evt-adapter-2",
    timestamp: 0n,
    payload: { example: "two" },
  });

  adapter.observeHeartbeat("primary-api");

  await assert.rejects(() => adapter.pumpReplay(10), /adapter replay failure/);
  assert.deepEqual(delivered, [
    { id: "evt-adapter-1", source: "replay" },
    { id: "evt-adapter-2", source: "replay" },
  ]);
  assert.equal(adapter.getSnapshot().replay.state, "failed");
  assert.equal(adapter.getSnapshot().replay.retryCount, 1);
  assert.equal(adapter.getSnapshot().routingAssessment.reasonCode, "replay_terminal_failure");
  assert.equal(adapter.getSnapshot().reservoir.totalDeliveredRows, 1);
  assert.equal(adapter.getSnapshot().reservoir.totalPendingRows, 1);
  assert.equal(adapter.getSnapshot().reservoir.totalReplayingRows, 0);
  assert.equal(await adapter.pumpReplay(10), 0);

  adapter.restartReplay();
  assert.equal(adapter.getSnapshot().replay.state, "queued");
  assert.equal(adapter.getSnapshot().replay.retryCount, 0);

  assert.equal(await adapter.pumpReplay(10), 1);
  assert.equal(adapter.getSnapshot().replay.state, "idle");
  assert.equal(adapter.getSnapshot().reservoir.totalDeliveredRows, 2);
  assert.equal(adapter.getSnapshot().reservoir.totalPendingRows, 0);
  assert.deepEqual(delivered, [
    { id: "evt-adapter-1", source: "replay" },
    { id: "evt-adapter-2", source: "replay" },
    { id: "evt-adapter-2", source: "replay" },
  ]);

  adapter.close();
  adapter = undefined;
  console.log("phase3-adapter-orchestration-contract: ok");
} finally {
  adapter?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
