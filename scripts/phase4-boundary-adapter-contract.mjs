import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { AdapterClosedError, DeliveryRecoveryAdapter } from "../.build/index.js";

const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase4-boundary-adapter-"),
);
let normalAdapter;
let bufferedAdapter;
let pausedAdapter;

try {
  const delivered = [];
  const buffered = [];
  const paused = [];

  normalAdapter = new DeliveryRecoveryAdapter(
    {
      async deliver(event, context) {
        delivered.push({ id: event.id, source: context.source });
      },
    },
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "boundary-normal.sqlite"),
      },
      health: {
        "primary-api": {
          degradedAfterMs: 100,
          offlineAfterMs: 200,
        },
      },
    },
  );

  normalAdapter.observeHeartbeat("primary-api");
  const deliveredResult = await normalAdapter.ingest({
    id: "evt-boundary-live",
    timestamp: 0n,
    payload: { example: "live" },
  });
  assert.equal(deliveredResult.outcome, "delivered");
  assert.equal(deliveredResult.statusCode, 202);
  assert.equal(deliveredResult.accepted, true);
  assert.equal(deliveredResult.persisted, true);
  assert.equal(deliveredResult.delivered, true);
  assert.equal(deliveredResult.routingMode, "normal");
  assert.equal(deliveredResult.reasonCode, "healthy_dependencies");
  assert.equal(deliveredResult.deliveryMode, "direct");
  assert.equal(deliveredResult.reason, "All monitored services are healthy.");
  assert.deepEqual(deliveredResult.handle, { rowId: deliveredResult.rowId });
  assert.notEqual(deliveredResult.rowId, null);
  assert.equal(deliveredResult.decision.action, "accept");
  assert.deepEqual(delivered, [{ id: "evt-boundary-live", source: "live" }]);
  assert.equal(normalAdapter.getSnapshot().reservoir.totalDeliveredRows, 1);

  bufferedAdapter = new DeliveryRecoveryAdapter(
    {
      async deliver() {
        throw new Error("buffered ingress should not deliver immediately");
      },
      async onBuffered(event, decision, rowId, result) {
        buffered.push({
          id: event.id,
          action: decision.action,
          rowId,
          handle: result.handle,
          reasonCode: result.reasonCode,
        });
      },
    },
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "boundary-buffered.sqlite"),
      },
      health: {
        "primary-api": {
          degradedAfterMs: 100,
          offlineAfterMs: 200,
        },
      },
    },
  );

  const bufferedResult = await bufferedAdapter.ingest({
    id: "evt-boundary-buffered",
    timestamp: 0n,
    payload: { example: "buffered" },
  });
  assert.equal(bufferedResult.outcome, "buffered");
  assert.equal(bufferedResult.statusCode, 202);
  assert.equal(bufferedResult.accepted, true);
  assert.equal(bufferedResult.persisted, true);
  assert.equal(bufferedResult.delivered, false);
  assert.equal(bufferedResult.routingMode, "buffer_only");
  assert.equal(bufferedResult.reasonCode, "offline_dependencies");
  assert.equal(bufferedResult.deliveryMode, "buffered");
  assert.match(bufferedResult.reason, /Immediate downstream delivery is unsafe/);
  assert.deepEqual(bufferedResult.handle, { rowId: bufferedResult.rowId });
  assert.notEqual(bufferedResult.rowId, null);
  assert.equal(bufferedResult.decision.action, "buffer_only");
  assert.deepEqual(buffered, [
    {
      id: "evt-boundary-buffered",
      action: "buffer_only",
      rowId: bufferedResult.rowId,
      handle: bufferedResult.handle,
      reasonCode: bufferedResult.reasonCode,
    },
  ]);
  assert.equal(bufferedAdapter.getSnapshot().reservoir.totalPendingRows, 1);

  pausedAdapter = new DeliveryRecoveryAdapter(
    {
      async deliver() {
        throw new Error("paused ingress must not deliver");
      },
      async onBuffered(event, decision, rowId, result) {
        paused.push({
          id: event.id,
          action: decision.action,
          rowId,
          handle: result.handle,
        });
      },
      async onPaused(event, decision, result) {
        paused.push({
          id: event.id,
          action: decision.action,
          status: decision.httpStatus,
          reasonCode: result.reasonCode,
        });
      },
    },
    {
      monitoredServices: ["primary-api"],
      reservoir: {
        databasePath: join(tempRoot, "boundary-paused.sqlite"),
        protectiveStopPendingRowLimit: 1,
      },
      health: {
        "primary-api": {
          degradedAfterMs: 100,
          offlineAfterMs: 200,
        },
      },
    },
  );

  const seededBufferedResult = await pausedAdapter.ingest({
    id: "evt-boundary-paused-seed",
    timestamp: 0n,
    payload: { example: "seed" },
  });
  assert.equal(seededBufferedResult.outcome, "buffered");
  assert.equal(pausedAdapter.getSnapshot().reservoir.totalRows, 1);

  const pausedResult = await pausedAdapter.ingest({
    id: "evt-boundary-paused",
    timestamp: 0n,
    payload: { example: "paused" },
  });
  assert.equal(pausedResult.outcome, "paused");
  assert.equal(pausedResult.statusCode, 503);
  assert.equal(pausedResult.accepted, false);
  assert.equal(pausedResult.persisted, false);
  assert.equal(pausedResult.delivered, false);
  assert.equal(pausedResult.routingMode, "protective_stop");
  assert.equal(pausedResult.reasonCode, "protective_storage_pressure");
  assert.equal(pausedResult.deliveryMode, "paused");
  assert.equal(
    pausedResult.reason,
    "Protective stop is active to shield local storage or downstream recovery.",
  );
  assert.equal(pausedResult.handle, null);
  assert.equal(pausedResult.rowId, null);
  assert.equal(pausedResult.decision.action, "pause");
  assert.equal(pausedResult.decision.httpStatus, 503);
  assert.deepEqual(paused, [
    {
      id: "evt-boundary-paused-seed",
      action: "buffer_only",
      rowId: seededBufferedResult.rowId,
      handle: seededBufferedResult.handle,
    },
    {
      id: "evt-boundary-paused",
      action: "pause",
      status: 503,
      reasonCode: pausedResult.reasonCode,
    },
  ]);
  assert.equal(pausedAdapter.getSnapshot().reservoir.totalRows, 1);

  normalAdapter.close();
  normalAdapter = undefined;
  bufferedAdapter.close();
  bufferedAdapter = undefined;
  pausedAdapter.close();
  assert.throws(() => pausedAdapter.getSnapshot(), AdapterClosedError);
  assert.rejects(() => pausedAdapter.ingest({
    id: "evt-boundary-after-close",
    timestamp: 0n,
    payload: { example: "closed" },
  }), AdapterClosedError);
  pausedAdapter.close();
  pausedAdapter = undefined;
  console.log("phase4-boundary-adapter-contract: ok");
} finally {
  normalAdapter?.close();
  bufferedAdapter?.close();
  pausedAdapter?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
