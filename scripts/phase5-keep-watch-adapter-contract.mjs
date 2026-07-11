import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  AdapterClosedError,
  KeepWatchAdapter,
} from "../.build/index.js";

const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase5-keep-watch-"),
);
const deliveries = [];
const paused = [];
let watch;

try {
  watch = new KeepWatchAdapter(
    {
      async deliver(event, context) {
        deliveries.push({ id: event.id, source: context.source });
      },
      async onPaused(event, decision, result) {
        paused.push({
          id: event.id,
          action: decision.action,
          statusCode: result.statusCode,
        });
      },
    },
    {
      targets: ["payment-gateway"],
      reservoir: {
        databasePath: join(tempRoot, "keep-watch.sqlite"),
        protectiveStopPendingRowLimit: 1,
      },
      replay: {
        healthConfirmationHeartbeats: 1,
      },
    },
  );

  const initial = watch.getStatus();
  assert.equal(initial.state, "watch");
  assert.equal(initial.recommendedAction, "monitor_buffer_capacity");
  assert.deepEqual(initial.affectedTargets, ["payment-gateway"]);
  assert.equal(initial.acceptsIngress, true);

  const online = watch.observe({
    target: "payment-gateway",
    state: "online",
  });
  assert.equal(online.state, "online");
  assert.equal(watch.getStatus().state, "ok");

  const delivered = await watch.ingest({
    id: "evt-keep-watch-live",
    timestamp: BigInt(Date.now()),
    payload: { example: "live" },
  });
  assert.equal(delivered.outcome, "delivered");

  const degraded = watch.observe({
    target: "payment-gateway",
    state: "degraded",
    reason: "elevated latency",
  });
  assert.equal(degraded.state, "degraded");
  assert.equal(degraded.manualOverrideReason, "elevated latency");
  assert.equal(watch.getStatus().state, "watch");
  assert.equal(watch.getStatus().recommendedAction, "investigate_services");

  const offline = watch.observe({
    target: "payment-gateway",
    state: "offline",
    reason: "connection refused",
  });
  assert.equal(offline.state, "offline");

  const buffered = await watch.ingest({
    id: "evt-keep-watch-buffered",
    timestamp: BigInt(Date.now()),
    payload: { example: "buffered" },
  });
  assert.equal(buffered.outcome, "buffered");

  const alert = watch.getStatus();
  assert.equal(alert.state, "alert");
  assert.equal(alert.recommendedAction, "relieve_storage_pressure");
  assert.equal(alert.acceptsIngress, false);
  assert.equal(alert.backlogPending, 1);
  assert.equal(alert.operator.storagePressure.protectiveStopActive, true);

  const refused = await watch.ingest({
    id: "evt-keep-watch-refused",
    timestamp: BigInt(Date.now()),
    payload: { example: "refused" },
  });
  assert.equal(refused.outcome, "paused");
  assert.equal(refused.statusCode, 503);
  assert.equal(refused.persisted, false);
  assert.deepEqual(paused, [
    {
      id: "evt-keep-watch-refused",
      action: "pause",
      statusCode: 503,
    },
  ]);

  watch.observe({
    target: "payment-gateway",
    state: "online",
  });
  assert.equal(await watch.pumpReplay(), 1);
  const recovered = watch.getStatus();
  assert.equal(recovered.state, "ok");
  assert.equal(recovered.recommendedAction, "none");
  assert.equal(recovered.backlogPending, 0);
  assert.deepEqual(deliveries, [
    { id: "evt-keep-watch-live", source: "live" },
    { id: "evt-keep-watch-buffered", source: "replay" },
  ]);

  assert.throws(
    () => watch.observe({ target: "unknown-target", state: "online" }),
    /Unknown monitored service/,
  );

  watch.close();
  assert.throws(() => watch.getStatus(), AdapterClosedError);
  watch.close();
  watch = undefined;
  console.log("phase5-keep-watch-adapter-contract: ok");
} finally {
  watch?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
