import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  DEFAULT_ENVELOPE_CONFIG_FILE,
  ENVELOPE_CONFIG_ENV_VAR,
  createDefaultEnvelopeConfig,
  loadEnvelopeConfigFile,
  loadEnvelopeConfigFromEnvironment,
  parseEnvelopeConfigJson,
  resolveEnvelopeConfig,
  resolveEnvelopeConfigFromEnvironment,
} from "../.build/index.js";

const tempRoot = mkdtempSync(
  join(tmpdir(), "sqlite-recovery-envelope-phase1-config-"),
);

try {
  const configPath = join(tempRoot, "recovery.config.json");
  const rawConfig = {
    monitoredServices: ["primary-api", "analytics-sink"],
    reservoir: {
      databasePath: "./storage.sqlite",
      rollingBufferWindowMs: "4h",
      fullOutageMaxWindowMs: "6h",
      pruneIntervalMs: "30s",
      pruneBatchSize: 50,
    },
  };

  writeFileSync(configPath, JSON.stringify(rawConfig, null, 2));

  const parsed = parseEnvelopeConfigJson(JSON.stringify(rawConfig));
  assert.equal(parsed.monitoredServices.length, 2);

  const loaded = loadEnvelopeConfigFile(configPath);
  assert.equal(loaded.reservoir.pruneBatchSize, 50);

  const envLoaded = loadEnvelopeConfigFromEnvironment({
    [ENVELOPE_CONFIG_ENV_VAR]: configPath,
  });
  assert.equal(envLoaded.monitoredServices[0], "primary-api");

  const resolved = resolveEnvelopeConfig(loaded);
  assert.equal(resolved.reservoir.rollingBufferWindowMs, 4 * 60 * 60 * 1000);
  assert.equal(resolved.reservoir.fullOutageMaxWindowMs, 6 * 60 * 60 * 1000);

  const resolvedFromEnv = resolveEnvelopeConfigFromEnvironment(undefined, {
    [ENVELOPE_CONFIG_ENV_VAR]: configPath,
  });
  assert.equal(resolvedFromEnv.reservoir.pruneIntervalMs, 30 * 1000);

  assert.throws(
    () =>
      resolveEnvelopeConfig({
        monitoredServices: ["primary-api", "primary-api"],
        reservoir: { databasePath: "db.sqlite" },
      }),
    /must be unique/,
  );

  assert.throws(
    () =>
      resolveEnvelopeConfig({
        monitoredServices: ["primary-api"],
        reservoir: {
          databasePath: "db.sqlite",
          rollingBufferWindowMs: "6h",
          fullOutageMaxWindowMs: "4h",
        },
      }),
    /greater than or equal/,
  );

  assert.equal(DEFAULT_ENVELOPE_CONFIG_FILE, "recovery.config.json");
  assert.equal(createDefaultEnvelopeConfig().replay.healthConfirmationHeartbeats, 3);

  console.log("phase1-config-contract: ok");
} finally {
  rmSync(tempRoot, { recursive: true, force: true });
}
