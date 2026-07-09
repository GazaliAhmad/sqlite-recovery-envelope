import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { DeliveryRecoveryAdapter, createEnvelopeRuntime } from "../.build/index.js";

let now = 0n;
const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase2-replay-"),
);
let runtime;
let adapter;

try {
  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api", "analytics-sink"],
      reservoir: {
        databasePath: join(tempRoot, "replay.sqlite"),
      },
      replay: {
        healthConfirmationHeartbeats: 2,
        pauseLiveFlowDuringReplay: true,
        retryBackoffMs: 10,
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
    },
    () => now,
  );

  assert.equal(runtime.queueReplay().state, "idle");
  assert.equal(runtime.getRoutingAssessment().routingMode, "buffer_only");

  runtime.inspectIngress({
    id: "evt-replay-1",
    timestamp: now,
    payload: { example: true },
  });

  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);

  now = 25n;

  runtime.queueReplay();
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");
  assert.equal(runtime.getRoutingAssessment().routingMode, "gated_replay");
  assert.equal(runtime.getRoutingAssessment().reasonCode, "replay_waiting_confirmation");

  assert.deepEqual(runtime.claimReplayBatch(10), []);
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");

  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");
  assert.deepEqual(runtime.claimReplayBatch(10), []);
  assert.equal(
    runtime.getSnapshot().services.every((service) => service.consecutiveHealthyHeartbeats === 1),
    true,
  );

  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  assert.equal(runtime.getSnapshot().replay.state, "queued");

  const batch = runtime.claimReplayBatch(10);
  assert.equal(batch.length, 1);
  assert.equal(runtime.getSnapshot().replay.state, "active");
  runtime.failReplay("transient downstream failure");
  assert.equal(runtime.getSnapshot().replay.state, "retry_wait");
  assert.equal(runtime.getSnapshot().reservoir.totalPendingRows, 1);
  assert.equal(runtime.getRoutingAssessment().routingMode, "gated_replay");
  assert.equal(runtime.getRoutingAssessment().reasonCode, "replay_retry_backoff");
  assert.deepEqual(runtime.claimReplayBatch(10), []);

  now = 35n;
  assert.equal(runtime.getSnapshot().replay.state, "retry_wait");
  assert.deepEqual(runtime.claimReplayBatch(10), []);
  assert.equal(runtime.getSnapshot().replay.state, "waiting_confirmation");
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  assert.deepEqual(runtime.claimReplayBatch(10), []);
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  const retryBatch = runtime.claimReplayBatch(10);
  assert.equal(retryBatch.length, 1);
  assert.equal(runtime.getSnapshot().replay.state, "active");
  runtime.acknowledgeReplayBatch(retryBatch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "idle");

  runtime.inspectIngress({
    id: "evt-replay-2",
    timestamp: now,
    payload: { example: "fresh" },
  });
  runtime.inspectIngress({
    id: "evt-replay-3",
    timestamp: now,
    payload: { example: "follow-up" },
  });
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);
  runtime.queueReplay();
  const cleanBatch = runtime.claimReplayBatch(1);
  assert.equal(cleanBatch.length, 1);
  assert.equal(runtime.getSnapshot().replay.state, "active");
  runtime.acknowledgeReplayBatch(cleanBatch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "queued");
  assert.equal(runtime.getSnapshot().replay.activeRowIds.length, 0);
  assert.equal(runtime.getSnapshot().reservoir.totalPendingRows, 1);
  const secondCleanBatch = runtime.claimReplayBatch(10);
  assert.equal(secondCleanBatch.length, 1);
  assert.equal(runtime.getSnapshot().replay.state, "active");
  runtime.acknowledgeReplayBatch(secondCleanBatch.map((entry) => entry.rowId));
  assert.equal(runtime.getSnapshot().replay.state, "idle");

  const delivered = [];
  adapter = new DeliveryRecoveryAdapter(
    {
      async deliver(event, context) {
        delivered.push({ event, context });
      },
    },
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "adapter.sqlite"),
      },
      replay: {
        healthConfirmationHeartbeats: 2,
        pauseLiveFlowDuringReplay: true,
      },
      health: {
        "primary-api": {
          degradedAfterMs: 10,
          offlineAfterMs: 20,
        },
      },
    },
  );

  await adapter.ingest({
    id: "evt-adapter-1",
    timestamp: now,
    payload: { example: "adapter" },
  });
  assert.equal(adapter.getSnapshot().reservoir.totalPendingRows, 1);
  assert.equal(await adapter.pumpReplay(), 0);
  assert.equal(adapter.getSnapshot().replay.state, "waiting_confirmation");

  adapter.observeHeartbeat("primary-api");
  assert.equal(await adapter.pumpReplay(), 0);
  adapter.observeHeartbeat("primary-api");
  assert.equal(await adapter.pumpReplay(), 1);
  assert.equal(delivered.length, 1);
  assert.equal(delivered[0].context.source, "replay");

  const resetRuntime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "reset.sqlite"),
      },
      replay: {
        healthConfirmationHeartbeats: 1,
        pauseLiveFlowDuringReplay: true,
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

  resetRuntime.inspectIngress({
    id: "evt-reset-1",
    timestamp: now,
    payload: { example: "reset" },
  });
  resetRuntime.observeHeartbeat("primary-api", now);
  resetRuntime.queueReplay();
  const resetBatch = resetRuntime.claimReplayBatch(10);
  assert.equal(resetBatch.length, 1);
  assert.equal(resetRuntime.getSnapshot().replay.state, "active");
  assert.equal(resetRuntime.getSnapshot().reservoir.totalReplayingRows, 1);
  resetRuntime.resetReplay();
  assert.equal(resetRuntime.getSnapshot().replay.state, "idle");
  assert.equal(resetRuntime.getSnapshot().replay.activeRowIds.length, 0);
  assert.equal(resetRuntime.getSnapshot().reservoir.totalPendingRows, 1);
  assert.equal(resetRuntime.getSnapshot().reservoir.totalReplayingRows, 0);
  resetRuntime.close();

  const releaseRuntime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "release.sqlite"),
      },
      replay: {
        healthConfirmationHeartbeats: 2,
        pauseLiveFlowDuringReplay: true,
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

  releaseRuntime.inspectIngress({
    id: "evt-release-1",
    timestamp: now,
    payload: { example: "release-1" },
  });
  releaseRuntime.inspectIngress({
    id: "evt-release-2",
    timestamp: now,
    payload: { example: "release-2" },
  });
  releaseRuntime.observeHeartbeat("primary-api", now);
  releaseRuntime.observeHeartbeat("primary-api", now);
  releaseRuntime.queueReplay();
  const releaseBatch = releaseRuntime.claimReplayBatch(10);
  assert.equal(releaseBatch.length, 2);
  assert.equal(releaseRuntime.getSnapshot().replay.state, "active");
  assert.deepEqual(
    releaseRuntime.getSnapshot().replay.activeRowIds,
    releaseBatch.map((entry) => entry.rowId),
  );

  assert.equal(releaseRuntime.releaseReplayBatch([releaseBatch[0].rowId]), 1);
  assert.equal(releaseRuntime.getSnapshot().replay.state, "active");
  assert.deepEqual(releaseRuntime.getSnapshot().replay.activeRowIds, [releaseBatch[1].rowId]);
  assert.equal(releaseRuntime.getSnapshot().reservoir.totalPendingRows, 1);
  assert.equal(releaseRuntime.getSnapshot().reservoir.totalReplayingRows, 1);

  releaseRuntime.overrideServiceState("primary-api", "offline", "force re-confirmation", now);
  assert.equal(releaseRuntime.releaseReplayBatch([releaseBatch[1].rowId]), 1);
  assert.equal(releaseRuntime.getSnapshot().replay.state, "waiting_confirmation");
  assert.deepEqual(releaseRuntime.getSnapshot().replay.activeRowIds, []);
  assert.equal(releaseRuntime.getSnapshot().reservoir.totalPendingRows, 2);
  assert.equal(releaseRuntime.getSnapshot().reservoir.totalReplayingRows, 0);
  assert.equal(releaseRuntime.getRoutingAssessment().reasonCode, "replay_waiting_confirmation");
  assert.deepEqual(releaseRuntime.claimReplayBatch(10), []);
  releaseRuntime.clearServiceStateOverride("primary-api", now);
  releaseRuntime.observeHeartbeat("primary-api", now);
  assert.deepEqual(releaseRuntime.claimReplayBatch(10), []);
  releaseRuntime.observeHeartbeat("primary-api", now);
  const requeuedBatch = releaseRuntime.claimReplayBatch(10);
  assert.equal(requeuedBatch.length, 2);
  releaseRuntime.acknowledgeReplayBatch(requeuedBatch.map((entry) => entry.rowId));
  assert.equal(releaseRuntime.getSnapshot().replay.state, "idle");
  releaseRuntime.close();

  const reclaimRuntime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "reclaim.sqlite"),
        rollingBufferWindowMs: 100,
        fullOutageMaxWindowMs: 200,
      },
      replay: {
        healthConfirmationHeartbeats: 2,
        pauseLiveFlowDuringReplay: true,
        retryBackoffMs: 10,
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

  reclaimRuntime.inspectIngress({
    id: "evt-reclaim-1",
    timestamp: now,
    payload: { example: "reclaim-1" },
  });
  reclaimRuntime.inspectIngress({
    id: "evt-reclaim-2",
    timestamp: now,
    payload: { example: "reclaim-2" },
  });
  reclaimRuntime.observeHeartbeat("primary-api", now);
  reclaimRuntime.observeHeartbeat("primary-api", now);
  reclaimRuntime.queueReplay();
  const staleBatch = reclaimRuntime.claimReplayBatch(10);
  assert.equal(staleBatch.length, 2);
  assert.equal(reclaimRuntime.getSnapshot().replay.state, "active");

  reclaimRuntime.overrideServiceState("primary-api", "offline", "simulate crash window", now);
  now += 15n;
  assert.equal(reclaimRuntime.pruneReservoir(), 0);
  assert.equal(reclaimRuntime.getSnapshot().replay.state, "waiting_confirmation");
  assert.deepEqual(reclaimRuntime.getSnapshot().replay.activeRowIds, []);
  assert.equal(reclaimRuntime.getSnapshot().reservoir.totalPendingRows, 2);
  assert.equal(reclaimRuntime.getSnapshot().reservoir.totalReplayingRows, 0);
  assert.equal(reclaimRuntime.getRoutingAssessment().reasonCode, "replay_waiting_confirmation");
  assert.deepEqual(reclaimRuntime.claimReplayBatch(10), []);

  reclaimRuntime.clearServiceStateOverride("primary-api", now);
  reclaimRuntime.observeHeartbeat("primary-api", now);
  assert.deepEqual(reclaimRuntime.claimReplayBatch(10), []);
  reclaimRuntime.observeHeartbeat("primary-api", now);
  const reclaimedBatch = reclaimRuntime.claimReplayBatch(10);
  assert.equal(reclaimedBatch.length, 2);
  reclaimRuntime.acknowledgeReplayBatch(reclaimedBatch.map((entry) => entry.rowId));
  assert.equal(reclaimRuntime.getSnapshot().replay.state, "idle");

  reclaimRuntime.inspectIngress({
    id: "evt-reclaim-expire",
    timestamp: now,
    payload: { example: "reclaim-expire" },
  });
  reclaimRuntime.observeHeartbeat("primary-api", now);
  reclaimRuntime.observeHeartbeat("primary-api", now);
  reclaimRuntime.queueReplay();
  const expiringBatch = reclaimRuntime.claimReplayBatch(10);
  assert.equal(expiringBatch.length, 1);
  now += 250n;
  assert.equal(reclaimRuntime.pruneReservoir(), 1);
  assert.equal(reclaimRuntime.getSnapshot().replay.state, "idle");
  assert.deepEqual(reclaimRuntime.getSnapshot().replay.activeRowIds, []);
  assert.equal(reclaimRuntime.getSnapshot().reservoir.totalPendingRows, 0);
  assert.equal(reclaimRuntime.getSnapshot().reservoir.totalReplayingRows, 0);
  assert.equal(reclaimRuntime.getSnapshot().reservoir.totalDeadLetterRows, 1);
  reclaimRuntime.close();

  runtime.close();
  runtime = undefined;
  adapter.close();
  adapter = undefined;
  console.log("phase2-replay-contract: ok");
} finally {
  runtime?.close();
  adapter?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
