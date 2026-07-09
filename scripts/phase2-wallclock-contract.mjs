import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createEnvelopeRuntime } from "../.build/index.js";

const FOUR_HOURS_MS = 4n * 60n * 60n * 1000n;
const SIX_HOURS_MS = 6n * 60n * 60n * 1000n;

const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase2-wallclock-"),
);

function createWallclockRuntime(databaseName, nowRef) {
  return createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api", "analytics-sink"],
      reservoir: {
        databasePath: join(tempRoot, databaseName),
        rollingBufferWindowMs: Number(FOUR_HOURS_MS),
        fullOutageMaxWindowMs: Number(SIX_HOURS_MS),
        pruneIntervalMs: 60_000,
        pruneBatchSize: 10,
      },
      replay: {
        healthConfirmationHeartbeats: 1,
        pauseLiveFlowDuringReplay: true,
        retryBackoffMs: 5_000,
      },
      health: {
        "primary-api": {
          degradedAfterMs: Number(SIX_HOURS_MS + 60_000n),
          offlineAfterMs: Number(SIX_HOURS_MS + 120_000n),
        },
        "analytics-sink": {
          degradedAfterMs: 10_000,
          offlineAfterMs: 20_000,
        },
      },
    },
    () => nowRef.value,
  );
}

let rollingRuntime;
let fullOutageRuntime;
let replayRuntime;

try {
  const rollingNow = { value: 0n };
  rollingRuntime = createWallclockRuntime("rolling.sqlite", rollingNow);
  rollingRuntime.observeHeartbeat("primary-api", rollingNow.value);
  rollingRuntime.observeHeartbeat("analytics-sink", rollingNow.value);

  rollingNow.value = 25_000n;
  const rollingIngress = rollingRuntime.inspectIngress({
    id: "evt-wallclock-rolling",
    timestamp: rollingNow.value,
    payload: { scope: "rolling-window" },
  });
  assert.equal(rollingIngress.decision.action, "buffer_only");
  assert.equal(rollingRuntime.getRoutingAssessment().routingMode, "buffer_only");

  rollingNow.value = 25_000n + FOUR_HOURS_MS - 1n;
  assert.equal(rollingRuntime.pruneReservoir(), 0);
  assert.equal(rollingRuntime.getSnapshot().reservoir.totalPendingRows, 1);

  rollingNow.value = 25_000n + FOUR_HOURS_MS + 1n;
  assert.equal(rollingRuntime.pruneReservoir(), 1);
  assert.equal(rollingRuntime.getSnapshot().reservoir.totalDeadLetterRows, 1);
  rollingRuntime.close();
  rollingRuntime = undefined;

  const fullOutageNow = { value: 0n };
  fullOutageRuntime = createWallclockRuntime("full-outage.sqlite", fullOutageNow);
  fullOutageRuntime.overrideServiceState(
    "primary-api",
    "offline",
    "full outage",
    fullOutageNow.value,
  );
  fullOutageRuntime.overrideServiceState(
    "analytics-sink",
    "offline",
    "full outage",
    fullOutageNow.value,
  );

  const fullOutageIngress = fullOutageRuntime.inspectIngress({
    id: "evt-wallclock-full-outage",
    timestamp: fullOutageNow.value,
    payload: { scope: "full-outage-window" },
  });
  assert.equal(fullOutageIngress.decision.action, "buffer_only");
  assert.equal(fullOutageRuntime.getRoutingAssessment().routingMode, "buffer_only");

  fullOutageNow.value = SIX_HOURS_MS - 1n;
  assert.equal(fullOutageRuntime.pruneReservoir(), 0);
  assert.equal(fullOutageRuntime.getSnapshot().reservoir.totalPendingRows, 1);

  fullOutageNow.value = SIX_HOURS_MS + 1n;
  assert.equal(fullOutageRuntime.pruneReservoir(), 1);
  assert.equal(fullOutageRuntime.getSnapshot().reservoir.totalDeadLetterRows, 1);
  fullOutageRuntime.close();
  fullOutageRuntime = undefined;

  const replayNow = { value: 0n };
  replayRuntime = createWallclockRuntime("replay.sqlite", replayNow);
  replayRuntime.observeHeartbeat("primary-api", replayNow.value);
  replayRuntime.observeHeartbeat("analytics-sink", replayNow.value);

  const replayIngress = replayRuntime.inspectIngress({
    id: "evt-wallclock-retry",
    timestamp: replayNow.value,
    payload: { scope: "retry-backoff" },
  });
  assert.equal(replayIngress.decision.action, "accept");
  replayRuntime.observeHeartbeat("primary-api", replayNow.value);
  replayRuntime.observeHeartbeat("analytics-sink", replayNow.value);
  replayRuntime.queueReplay();

  const replayBatch = replayRuntime.claimReplayBatch(10);
  assert.equal(replayBatch.length, 1);
  replayRuntime.failReplay("transient failure");
  assert.equal(replayRuntime.getRoutingAssessment().reasonCode, "replay_retry_backoff");

  replayNow.value = 4_999n;
  assert.deepEqual(replayRuntime.claimReplayBatch(10), []);
  assert.equal(replayRuntime.getRoutingAssessment().reasonCode, "replay_retry_backoff");

  replayNow.value = 5_000n;
  replayRuntime.observeHeartbeat("primary-api", replayNow.value);
  replayRuntime.observeHeartbeat("analytics-sink", replayNow.value);
  const recoveredBatch = replayRuntime.claimReplayBatch(10);
  assert.equal(recoveredBatch.length, 1);
  assert.equal(replayRuntime.getSnapshot().replay.state, "active");
  replayRuntime.acknowledgeReplayBatch(recoveredBatch.map((entry) => entry.rowId));
  assert.equal(replayRuntime.getSnapshot().replay.state, "idle");
  replayRuntime.close();
  replayRuntime = undefined;

  console.log("phase2-wallclock-contract: ok");
} finally {
  rollingRuntime?.close();
  fullOutageRuntime?.close();
  replayRuntime?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
