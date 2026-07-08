import { performance } from "node:perf_hooks";

import {
  DEFAULT_ENVELOPE_CONFIG_FILE,
  createDefaultEnvelopeConfig,
  loadEnvelopeConfigFile,
  loadEnvelopeConfigFromEnvironment,
  resolveEnvelopeConfig,
  resolveEnvelopeConfigFromEnvironment,
  type ResolvedEnvelopeConfig,
} from "./config.js";
import { HealthTracker } from "./health.js";
import { inspectEnvelopeSnapshot } from "./inspect.js";
import { ReplayController, ReplayOwnershipError } from "./replay.js";
import { createIngressDecision, deriveRoutingMode } from "./routing.js";
import { SQLiteReservoir } from "./storage.js";
import type {
  EnvelopeConfig,
  EnvelopeSnapshot,
  IngressEvent,
  ReplayEntry,
  ReplayOrchestrationOwner,
} from "./types.js";

function createMonotonicNow(): () => bigint {
  const base = BigInt(Date.now());
  const start = performance.now();

  return () => base + BigInt(Math.floor(performance.now() - start));
}

export class EnvelopeRuntime {
  readonly #config: ResolvedEnvelopeConfig;
  readonly #now: () => bigint;
  readonly #health: HealthTracker;
  readonly #replay: ReplayController;
  readonly #reservoir: SQLiteReservoir;

  constructor(config: EnvelopeConfig, now = createMonotonicNow()) {
    this.#config = resolveEnvelopeConfig(config);
    this.#now = now;
    this.#health = new HealthTracker(this.#config, now);
    this.#replay = new ReplayController(this.#config.replay.pauseLiveFlowDuringReplay);
    this.#reservoir = new SQLiteReservoir(this.#config);
  }

  observeHeartbeat(service: string, at = this.#now()) {
    return this.#health.observeHeartbeat(service, at);
  }

  getIngressDecision() {
    const routingMode = deriveRoutingMode(
      this.#health,
      this.#replay,
      this.#reservoir.getStats(),
    );
    return createIngressDecision(routingMode);
  }

  inspectIngress<TPayload>(event: IngressEvent<TPayload>) {
    const decision = this.getIngressDecision();
    const rowId = this.#reservoir.appendIngressEvent(event, decision);
    return { rowId, decision };
  }

  acknowledgeDelivery(rowIds: readonly number[]): number {
    return this.#reservoir.markDelivered(rowIds);
  }

  queueReplay(owner: ReplayOrchestrationOwner = "manual") {
    return this.#replay.queue(owner);
  }

  claimReplayBatch(
    limit = this.#config.reservoir.pruneBatchSize,
    owner: ReplayOrchestrationOwner = "manual",
  ): ReplayEntry[] {
    this.#replay.assertOwnership(owner);
    const batch = this.#reservoir.claimReplayBatch(limit);
    this.#replay.start(owner, batch.map((entry) => entry.rowId));
    return batch;
  }

  acknowledgeReplayBatch(rowIds: readonly number[]): number {
    const updated = this.#reservoir.markDelivered(rowIds);
    if (this.#reservoir.getStats().totalPendingRows === 0) {
      this.#replay.complete();
      this.#replay.reset();
      this.#health.resetConsecutiveHealthyHeartbeats();
    }
    return updated;
  }

  failReplay(error: string): void {
    const retryAt = this.#now() + BigInt(this.#config.replay.retryBackoffMs);
    this.#replay.fail(error, retryAt);
  }

  releaseReplayBatch(rowIds: readonly number[]): number {
    return this.#reservoir.releaseReplayBatch(rowIds);
  }

  pruneReservoir(): number {
    this.#reservoir.reclaimStaleReplayRows(this.#config.replay.retryBackoffMs);
    const services = this.#health.getSnapshot();
    const fullOutageActive = services.every((service) => service.state === "offline");
    return this.#reservoir.pruneExpired(Number(this.#now()), fullOutageActive);
  }

  getSnapshot(): EnvelopeSnapshot {
    const routingMode = deriveRoutingMode(
      this.#health,
      this.#replay,
      this.#reservoir.getStats(),
    );
    return {
      routingMode,
      ingressDecision: createIngressDecision(routingMode),
      services: this.#health.getSnapshot(),
      replay: this.#replay.getSnapshot(),
      reservoir: this.#reservoir.getStats(),
    };
  }

  getInspectedSnapshot() {
    return inspectEnvelopeSnapshot(this.getSnapshot());
  }

  close(): void {
    this.#reservoir.close();
  }
}

export function createEnvelopeRuntime(config: EnvelopeConfig): EnvelopeRuntime {
  return new EnvelopeRuntime(config);
}

export function createEnvelopeRuntimeFromFile(
  filePath = DEFAULT_ENVELOPE_CONFIG_FILE,
): EnvelopeRuntime {
  return new EnvelopeRuntime(loadEnvelopeConfigFile(filePath));
}

export function createEnvelopeRuntimeFromEnvironment(
  env = process.env,
): EnvelopeRuntime {
  return new EnvelopeRuntime(loadEnvelopeConfigFromEnvironment(env));
}

export {
  ReplayOwnershipError,
  createDefaultEnvelopeConfig,
  createMonotonicNow,
  resolveEnvelopeConfigFromEnvironment,
};
