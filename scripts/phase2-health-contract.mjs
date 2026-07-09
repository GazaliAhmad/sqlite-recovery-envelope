import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createEnvelopeRuntime } from "../.build/index.js";

let now = 0n;
const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase2-health-"),
);
let runtime;

try {
  runtime = createEnvelopeRuntime(
    {
      monitoredServices: ["primary-api", "analytics-sink"],
      reservoir: {
        databasePath: join(tempRoot, "health.sqlite"),
      },
    },
    () => now,
  );

  runtime.observeHeartbeat("primary-api", now);
  runtime.observeHeartbeat("analytics-sink", now);

  let assessment = runtime.getRoutingAssessment();
  assert.equal(assessment.routingMode, "normal");

  const overridden = runtime.overrideServiceState(
    "analytics-sink",
    "offline",
    "manual maintenance window",
    now,
  );
  assert.equal(overridden.state, "offline");
  assert.equal(overridden.signalSource, "manual_override");
  assert.equal(overridden.manualOverrideReason, "manual maintenance window");

  assessment = runtime.getRoutingAssessment();
  assert.equal(assessment.routingMode, "buffer_only");
  assert.deepEqual(assessment.affectedServices, ["analytics-sink"]);

  const inspected = runtime.getInspectedSnapshot();
  assert.equal(inspected.affectedServices.includes("analytics-sink"), true);

  runtime.clearServiceStateOverride("analytics-sink", now);
  assessment = runtime.getRoutingAssessment();
  assert.equal(assessment.routingMode, "normal");

  runtime.close();
  runtime = undefined;
  console.log("phase2-health-contract: ok");
} finally {
  runtime?.close();
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    // Windows can briefly hold SQLite temp handles after close; cleanup is best-effort.
  }
}
