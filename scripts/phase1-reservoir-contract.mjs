import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  ReservoirStartupError,
  SQLiteReservoir,
  resolveEnvelopeConfig,
} from "../.build/index.js";

const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase1-reservoir-"),
);
let reservoir;

try {
  let now = 0n;
  const config = resolveEnvelopeConfig({
    monitoredServices: ["primary-api"],
    reservoir: {
      databasePath: join(tempRoot, "reservoir.sqlite"),
      rollingBufferWindowMs: 1_000,
      fullOutageMaxWindowMs: 2_000,
      pruneIntervalMs: 1_000,
      pruneBatchSize: 10,
    },
  });

  reservoir = new SQLiteReservoir(config, () => now);
  assert.deepEqual(reservoir.getStorageSettings(), {
    journalMode: "wal",
    synchronous: "NORMAL",
  });

  now = 1_500n;
  const rowOne = reservoir.appendIngressEvent(
    { id: "evt-1", timestamp: 1_000n, payload: { ok: true } },
    {
      action: "buffer_only",
      routingMode: "buffer_only",
      deliveryMode: "buffered",
      reason: "buffer",
      shouldBuffer: true,
      shouldDeliverNow: false,
      httpStatus: 202,
    },
  );

  now = 1_600n;
  const rowTwo = reservoir.appendIngressEvent(
    { id: "evt-2", timestamp: 1_100n, payload: { ok: true } },
    {
      action: "accept",
      routingMode: "normal",
      deliveryMode: "direct",
      reason: "normal",
      shouldBuffer: false,
      shouldDeliverNow: true,
      httpStatus: 202,
    },
  );

  assert.equal(rowOne, 1);
  assert.equal(rowTwo, 2);
  assert.equal(reservoir.getStats().totalPendingRows, 2);

  const replayBatch = reservoir.claimReplayBatch(1);
  assert.equal(replayBatch.length, 1);
  assert.equal(reservoir.getStats().totalReplayingRows, 1);

  assert.equal(reservoir.releaseReplayBatch([replayBatch[0].rowId]), 1);
  assert.equal(reservoir.getStats().totalPendingRows, 2);

  const prunedRolling = reservoir.pruneExpired(2_550, false);
  assert.equal(prunedRolling, 1);
  assert.equal(reservoir.getStats().totalDeadLetterRows, 1);

  const prunedFullOutage = reservoir.pruneExpired(3_600, true);
  assert.equal(prunedFullOutage, 1);
  assert.equal(reservoir.getStats().totalDeadLetterRows, 2);

  reservoir.close();
  reservoir = undefined;

  assert.throws(
    () =>
      new SQLiteReservoir(
        resolveEnvelopeConfig({
          monitoredServices: ["primary-api"],
          reservoir: {
            databasePath: "",
          },
        }),
      ),
    /non-empty reservoir\.databasePath/,
  );

  assert.equal(ReservoirStartupError.name, "ReservoirStartupError");
  console.log("phase1-reservoir-contract: ok");
} finally {
  reservoir?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
