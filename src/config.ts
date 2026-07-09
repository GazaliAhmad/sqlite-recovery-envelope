import { existsSync, readFileSync } from "node:fs";

import type {
  EnvelopeConfig,
  EnvelopeReplayConfig,
  EnvelopeReservoirConfig,
  EnvelopeServiceHealthConfig,
} from "./types.js";

const DURATION_PATTERN = /^(\d+)(ms|s|m|h)?$/;
export const DEFAULT_ENVELOPE_CONFIG_FILE = "recovery.config.json";
export const ENVELOPE_CONFIG_ENV_VAR = "SQLITE_RECOVERY_ENVELOPE_CONFIG";

function parseDuration(value: number | string | undefined, fallbackMs: number): number {
  if (value === undefined) {
    return fallbackMs;
  }

  if (typeof value === "number") {
    return value;
  }

  const match = DURATION_PATTERN.exec(value.trim());
  if (!match) {
    throw new Error(`Unsupported duration value: ${value}`);
  }

  const amount = Number(match[1]);
  const unit = match[2] ?? "ms";

  switch (unit) {
    case "ms":
      return amount;
    case "s":
      return amount * 1_000;
    case "m":
      return amount * 60_000;
    case "h":
      return amount * 3_600_000;
    default:
      throw new Error(`Unsupported duration unit: ${String(unit)}`);
  }
}

export interface ResolvedEnvelopeConfig {
  monitoredServices: string[];
  reservoir: {
    databasePath: string;
    rollingBufferWindowMs: number;
    fullOutageMaxWindowMs: number;
    pruneIntervalMs: number;
    pruneBatchSize: number;
    protectiveStopPendingRowLimit: number | null;
  };
  replay: {
    healthConfirmationHeartbeats: number;
    recoveryStabilizationMs: number;
    pauseLiveFlowDuringReplay: boolean;
    retryBackoffMs: number;
    retryBackoffMultiplier: number;
    maxRetryBackoffMs: number;
    maxReplayAttempts: number | null;
  };
  health: Record<string, EnvelopeServiceHealthConfig>;
}

function assertPositiveInteger(value: number, label: string): void {
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error(`${label} must be a positive integer.`);
  }
}

function assertPositiveDuration(value: number, label: string): void {
  if (!Number.isFinite(value) || value <= 0) {
    throw new Error(`${label} must be greater than 0.`);
  }
}

function normalizeMonitoredServices(monitoredServices: string[]): string[] {
  const normalized = monitoredServices.map((service) => service.trim());

  if (normalized.some((service) => service.length === 0)) {
    throw new Error("Monitored services cannot include empty service names.");
  }

  const unique = [...new Set(normalized)];
  if (unique.length !== normalized.length) {
    throw new Error("Monitored services must be unique.");
  }

  return unique;
}

export function createDefaultEnvelopeConfig(): ResolvedEnvelopeConfig {
  return {
    monitoredServices: [],
    reservoir: {
      databasePath: "./.recovery-reservoir/storage.sqlite",
      rollingBufferWindowMs: 4 * 60 * 60 * 1_000,
      fullOutageMaxWindowMs: 6 * 60 * 60 * 1_000,
      pruneIntervalMs: 60 * 1_000,
      pruneBatchSize: 1_000,
      protectiveStopPendingRowLimit: null,
    },
    replay: {
      healthConfirmationHeartbeats: 3,
      recoveryStabilizationMs: 0,
      pauseLiveFlowDuringReplay: true,
      retryBackoffMs: 5_000,
      retryBackoffMultiplier: 2,
      maxRetryBackoffMs: 60_000,
      maxReplayAttempts: null,
    },
    health: {},
  };
}

export function resolveEnvelopeConfig(config: EnvelopeConfig): ResolvedEnvelopeConfig {
  if (config.monitoredServices.length === 0) {
    throw new Error("Envelope config requires at least one monitored service.");
  }

  const defaults = createDefaultEnvelopeConfig();
  const monitoredServices = normalizeMonitoredServices(config.monitoredServices);

  const databasePath = config.reservoir.databasePath.trim();
  if (databasePath.length === 0) {
    throw new Error("Envelope config requires a non-empty reservoir.databasePath.");
  }

  const health = Object.fromEntries(
    monitoredServices.map((service) => {
      const override = config.health?.[service];
      const degradedAfterMs = parseDuration(override?.degradedAfterMs, 10_000);
      const offlineAfterMs = parseDuration(override?.offlineAfterMs, 30_000);
      assertPositiveDuration(degradedAfterMs, `health.${service}.degradedAfterMs`);
      assertPositiveDuration(offlineAfterMs, `health.${service}.offlineAfterMs`);
      if (offlineAfterMs <= degradedAfterMs) {
        throw new Error(
          `health.${service}.offlineAfterMs must be greater than degradedAfterMs.`,
        );
      }

      return [
        service,
        {
          degradedAfterMs,
          offlineAfterMs,
        },
      ];
    }),
  ) as Record<string, EnvelopeServiceHealthConfig>;

  const rollingBufferWindowMs = parseDuration(
    config.reservoir.rollingBufferWindowMs,
    defaults.reservoir.rollingBufferWindowMs,
  );
  const fullOutageMaxWindowMs = parseDuration(
    config.reservoir.fullOutageMaxWindowMs,
    defaults.reservoir.fullOutageMaxWindowMs,
  );
  const pruneIntervalMs = parseDuration(
    config.reservoir.pruneIntervalMs,
    defaults.reservoir.pruneIntervalMs,
  );
  const pruneBatchSize = config.reservoir.pruneBatchSize ?? defaults.reservoir.pruneBatchSize;
  const protectiveStopPendingRowLimit =
    config.reservoir.protectiveStopPendingRowLimit ??
    defaults.reservoir.protectiveStopPendingRowLimit;
  const healthConfirmationHeartbeats =
    config.replay?.healthConfirmationHeartbeats ??
    defaults.replay.healthConfirmationHeartbeats;
  const retryBackoffMs = parseDuration(
    config.replay?.retryBackoffMs,
    defaults.replay.retryBackoffMs,
  );
  const retryBackoffMultiplier =
    config.replay?.retryBackoffMultiplier ??
    defaults.replay.retryBackoffMultiplier;
  const maxRetryBackoffMs = parseDuration(
    config.replay?.maxRetryBackoffMs,
    defaults.replay.maxRetryBackoffMs,
  );
  const maxReplayAttempts =
    config.replay?.maxReplayAttempts ??
    defaults.replay.maxReplayAttempts;
  const recoveryStabilizationMs = parseDuration(
    config.replay?.recoveryStabilizationMs,
    defaults.replay.recoveryStabilizationMs,
  );

  assertPositiveDuration(rollingBufferWindowMs, "reservoir.rollingBufferWindowMs");
  assertPositiveDuration(fullOutageMaxWindowMs, "reservoir.fullOutageMaxWindowMs");
  assertPositiveDuration(pruneIntervalMs, "reservoir.pruneIntervalMs");
  assertPositiveInteger(pruneBatchSize, "reservoir.pruneBatchSize");
  if (protectiveStopPendingRowLimit !== null) {
    assertPositiveInteger(
      protectiveStopPendingRowLimit,
      "reservoir.protectiveStopPendingRowLimit",
    );
  }
  assertPositiveInteger(
    healthConfirmationHeartbeats,
    "replay.healthConfirmationHeartbeats",
  );
  if (recoveryStabilizationMs < 0) {
    throw new Error("replay.recoveryStabilizationMs must be greater than or equal to 0.");
  }
  assertPositiveDuration(retryBackoffMs, "replay.retryBackoffMs");
  if (!Number.isFinite(retryBackoffMultiplier) || retryBackoffMultiplier < 1) {
    throw new Error("replay.retryBackoffMultiplier must be greater than or equal to 1.");
  }
  assertPositiveDuration(maxRetryBackoffMs, "replay.maxRetryBackoffMs");
  if (maxRetryBackoffMs < retryBackoffMs) {
    throw new Error(
      "replay.maxRetryBackoffMs must be greater than or equal to replay.retryBackoffMs.",
    );
  }
  if (maxReplayAttempts !== null) {
    assertPositiveInteger(maxReplayAttempts, "replay.maxReplayAttempts");
  }

  if (fullOutageMaxWindowMs < rollingBufferWindowMs) {
    throw new Error(
      "reservoir.fullOutageMaxWindowMs must be greater than or equal to rollingBufferWindowMs.",
    );
  }

  return {
    monitoredServices,
    reservoir: {
      databasePath,
      rollingBufferWindowMs,
      fullOutageMaxWindowMs,
      pruneIntervalMs,
      pruneBatchSize,
      protectiveStopPendingRowLimit,
    },
    replay: {
      healthConfirmationHeartbeats,
      recoveryStabilizationMs,
      pauseLiveFlowDuringReplay:
        config.replay?.pauseLiveFlowDuringReplay ??
        defaults.replay.pauseLiveFlowDuringReplay,
      retryBackoffMs,
      retryBackoffMultiplier,
      maxRetryBackoffMs,
      maxReplayAttempts,
    },
    health,
  };
}

export function parseEnvelopeConfigJson(jsonText: string): EnvelopeConfig {
  return JSON.parse(jsonText) as EnvelopeConfig;
}

export function loadEnvelopeConfigFile(
  filePath = DEFAULT_ENVELOPE_CONFIG_FILE,
): EnvelopeConfig {
  const jsonText = readFileSync(filePath, "utf8");
  return parseEnvelopeConfigJson(jsonText);
}

export function loadEnvelopeConfigFromEnvironment(
  env = process.env,
): EnvelopeConfig {
  const filePath = env[ENVELOPE_CONFIG_ENV_VAR];
  if (!filePath) {
    throw new Error(
      `Environment variable ${ENVELOPE_CONFIG_ENV_VAR} is not set.`,
    );
  }

  return loadEnvelopeConfigFile(filePath);
}

export function resolveEnvelopeConfigFromEnvironment(
  inlineConfig?: EnvelopeConfig,
  env = process.env,
): ResolvedEnvelopeConfig {
  if (inlineConfig) {
    return resolveEnvelopeConfig(inlineConfig);
  }

  const envPath = env[ENVELOPE_CONFIG_ENV_VAR];
  if (envPath) {
    return resolveEnvelopeConfig(loadEnvelopeConfigFile(envPath));
  }

  if (existsSync(DEFAULT_ENVELOPE_CONFIG_FILE)) {
    return resolveEnvelopeConfig(loadEnvelopeConfigFile(DEFAULT_ENVELOPE_CONFIG_FILE));
  }

  throw new Error(
    `No inline config provided and no ${ENVELOPE_CONFIG_ENV_VAR} or ${DEFAULT_ENVELOPE_CONFIG_FILE} was found.`,
  );
}
