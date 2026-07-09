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
import { assessRouting, createIngressDecision } from "./routing.js";
import { SQLiteReservoir } from "./storage.js";
import type {
  EnvelopeConfig,
  EnvelopeRoutingAssessment,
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
    this.#reservoir = new SQLiteReservoir(this.#config, now);
  }

  observeHeartbeat(service: string, at = this.#now()) {
    const snapshot = this.#health.observeHeartbeat(service, at);
    this.#syncReplayReadiness();
    return snapshot;
  }

  overrideServiceState(
    service: string,
    nextState: "online" | "degraded" | "offline",
    reason: string | null = null,
    at = this.#now(),
  ) {
    const snapshot = this.#health.overrideServiceState(service, nextState, reason, at);
    this.#syncReplayReadiness();
    return snapshot;
  }

  clearServiceStateOverride(service: string, at = this.#now()) {
    const snapshot = this.#health.clearServiceStateOverride(service, at);
    this.#syncReplayReadiness();
    return snapshot;
  }

  getRoutingAssessment(): EnvelopeRoutingAssessment {
    return assessRouting(
      this.#health,
      this.#replay,
      this.#reservoir.getStats(),
      this.#config.reservoir.protectiveStopPendingRowLimit,
    );
  }

  getIngressDecision() {
    return createIngressDecision(this.getRoutingAssessment());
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
    if (this.#reservoir.getStats().totalPendingRows === 0) {
      this.#replay.assertOwnership(owner);
      return this.#replay.reset();
    }
    const snapshot = this.#replay.queue(owner);
    this.#syncReplayReadiness(owner);
    return snapshot;
  }

  resetReplay(owner: ReplayOrchestrationOwner = "manual") {
    this.#replay.assertOwnership(owner);
    const activeRowIds = this.#replay.getActiveRowIds();
    if (activeRowIds.length > 0) {
      this.#reservoir.releaseReplayBatch(activeRowIds);
    }
    return this.#replay.reset();
  }

  claimReplayBatch(
    limit = this.#config.reservoir.pruneBatchSize,
    owner: ReplayOrchestrationOwner = "manual",
  ): ReplayEntry[] {
    this.#replay.assertOwnership(owner);
    this.#syncReplayReadiness(owner);
    const replayState = this.#replay.getState();
    if (replayState === "waiting_confirmation") {
      return [];
    }
    if (replayState === "retry_wait" && !this.#replay.isRetryReady(this.#now())) {
      return [];
    }
    if (!this.#isReplayReady()) {
      return [];
    }
    const batch = this.#reservoir.claimReplayBatch(limit);
    if (batch.length === 0) {
      return [];
    }
    this.#replay.start(owner, batch.map((entry) => entry.rowId));
    return batch;
  }

  acknowledgeReplayBatch(rowIds: readonly number[]): number {
    const updated = this.#reservoir.markDelivered(rowIds);
    const remainingPendingRows = this.#reservoir.getStats().totalPendingRows;
    if (remainingPendingRows === 0) {
      this.#replay.complete();
      this.#replay.reset();
      this.#health.resetConsecutiveHealthyHeartbeats();
      return updated;
    }

    const owner = this.#replay.getOwner() ?? "manual";
    this.#replay.markQueued(owner);
    this.#syncReplayReadiness(owner);
    return updated;
  }

  failReplay(error: string): void {
    const activeRowIds = this.#replay.getActiveRowIds();
    if (activeRowIds.length > 0) {
      this.#reservoir.releaseReplayBatch(activeRowIds);
    }
    const retryAt = this.#now() + BigInt(this.#config.replay.retryBackoffMs);
    this.#replay.fail(error, retryAt);
  }

  releaseReplayBatch(rowIds: readonly number[]): number {
    const updated = this.#reservoir.releaseReplayBatch(rowIds);
    if (updated > 0) {
      this.#reconcileReplayStateAfterStorageMutation();
    }
    return updated;
  }

  pruneReservoir(): number {
    const reclaimed = this.#reservoir.reclaimStaleReplayRows(this.#config.replay.retryBackoffMs);
    if (reclaimed > 0) {
      this.#reconcileReplayStateAfterStorageMutation();
    }
    const services = this.#health.getSnapshot();
    const fullOutageActive = services.every((service) => service.state === "offline");
    const pruned = this.#reservoir.pruneExpired(Number(this.#now()), fullOutageActive);
    if (pruned > 0) {
      this.#reconcileReplayStateAfterStorageMutation();
    }
    return pruned;
  }

  getSnapshot(): EnvelopeSnapshot {
    const routingAssessment = this.getRoutingAssessment();
    return {
      routingMode: routingAssessment.routingMode,
      ingressDecision: createIngressDecision(routingAssessment),
      routingAssessment,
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

  #isReplayReady(): boolean {
    const health = this.#health.getSummary();
    if (health.counts.total === 0 || health.counts.online !== health.counts.total) {
      return false;
    }

    return this.#health.getMinimumConsecutiveHealthyHeartbeats() >=
      this.#config.replay.healthConfirmationHeartbeats;
  }

  #syncReplayReadiness(owner: ReplayOrchestrationOwner = "manual"): void {
    const replayState = this.#replay.getState();
    if (
      replayState !== "queued" &&
      replayState !== "waiting_confirmation" &&
      replayState !== "retry_wait"
    ) {
      return;
    }

    const effectiveOwner = this.#replay.getOwner() ?? owner;
    if (replayState === "retry_wait" && !this.#replay.isRetryReady(this.#now())) {
      return;
    }

    if (this.#reservoir.getStats().totalPendingRows === 0) {
      this.#replay.markQueued(effectiveOwner);
      return;
    }

    if (this.#isReplayReady()) {
      this.#replay.markQueued(effectiveOwner);
      return;
    }

    this.#replay.waitForConfirmation(effectiveOwner);
  }

  #reconcileReplayStateAfterStorageMutation(): void {
    const replayState = this.#replay.getState();
    if (replayState === "active") {
      this.#reconcileActiveReplayState();
      return;
    }

    if (
      replayState !== "queued" &&
      replayState !== "waiting_confirmation" &&
      replayState !== "retry_wait"
    ) {
      return;
    }

    const stats = this.#reservoir.getStats();
    if (stats.totalPendingRows === 0 && stats.totalReplayingRows === 0) {
      this.#replay.reset();
      return;
    }

    const owner = this.#replay.getOwner() ?? "manual";
    this.#syncReplayReadiness(owner);
  }

  #reconcileActiveReplayState(): void {
    const activeRowIds = this.#replay.getActiveRowIds();
    if (activeRowIds.length === 0) {
      this.#replay.reset();
      return;
    }

    const replayingRowIds = this.#reservoir.getRowIdsByReplayState(activeRowIds, "replaying");
    if (replayingRowIds.length === activeRowIds.length) {
      return;
    }

    const owner = this.#replay.getOwner() ?? "manual";
    if (replayingRowIds.length > 0) {
      this.#replay.updateActiveRows(owner, replayingRowIds);
      return;
    }

    const stats = this.#reservoir.getStats();
    if (stats.totalPendingRows === 0 && stats.totalReplayingRows === 0) {
      this.#replay.reset();
      return;
    }

    this.#replay.markQueued(owner);
    this.#syncReplayReadiness(owner);
  }
}

export function createEnvelopeRuntime(
  config: EnvelopeConfig,
  now?: () => bigint,
): EnvelopeRuntime {
  return new EnvelopeRuntime(config, now);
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
