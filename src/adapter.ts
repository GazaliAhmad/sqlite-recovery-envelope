import { EnvelopeRuntime } from "./runtime.js";
import type {
  BoundaryIngressResult,
  DeliveryAdapterOptions,
  EnvelopeConfig,
  IngressEvent,
} from "./types.js";

function formatReplayError(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export class AdapterClosedError extends Error {
  constructor() {
    super("DeliveryRecoveryAdapter is closed and can no longer be used.");
    this.name = "AdapterClosedError";
  }
}

export class DeliveryRecoveryAdapter<TPayload = unknown> {
  readonly #runtime: EnvelopeRuntime;
  readonly #options: DeliveryAdapterOptions<TPayload>;
  #closed = false;

  constructor(options: DeliveryAdapterOptions<TPayload>, config: EnvelopeConfig) {
    this.#options = options;
    this.#runtime = new EnvelopeRuntime(config);
  }

  observeHeartbeat(service: string, at?: bigint) {
    this.#assertOpen();
    return this.#runtime.observeHeartbeat(service, at);
  }

  overrideServiceState(
    service: string,
    nextState: "online" | "degraded" | "offline",
    reason: string | null = null,
    at?: bigint,
  ) {
    this.#assertOpen();
    return this.#runtime.overrideServiceState(service, nextState, reason, at);
  }

  clearServiceStateOverride(service: string, at?: bigint) {
    this.#assertOpen();
    return this.#runtime.clearServiceStateOverride(service, at);
  }

  async ingest(event: IngressEvent<TPayload>): Promise<BoundaryIngressResult> {
    this.#assertOpen();
    const decision = this.#runtime.getIngressDecision();

    if (decision.action === "pause") {
      const result: BoundaryIngressResult = {
        outcome: "paused",
        statusCode: decision.httpStatus,
        accepted: false,
        persisted: false,
        delivered: false,
        routingMode: decision.routingMode,
        reasonCode: decision.reasonCode,
        deliveryMode: decision.deliveryMode,
        reason: decision.reason,
        handle: null,
        rowId: null,
        decision,
      };
      await this.#options.onPaused?.(event, decision, result);
      return result;
    }

    const { rowId } = this.#runtime.inspectIngress(event);

    if (decision.shouldDeliverNow) {
      await this.#options.deliver(event, {
        rowId,
        decision,
        source: "live",
      });
      this.#runtime.acknowledgeDelivery([rowId]);
      return {
        outcome: "delivered",
        statusCode: decision.httpStatus,
        accepted: true,
        persisted: true,
        delivered: true,
        routingMode: decision.routingMode,
        reasonCode: decision.reasonCode,
        deliveryMode: decision.deliveryMode,
        reason: decision.reason,
        handle: { rowId },
        rowId,
        decision,
      };
    }

    const result: BoundaryIngressResult = {
      outcome: "buffered",
      statusCode: decision.httpStatus,
      accepted: true,
      persisted: true,
      delivered: false,
      routingMode: decision.routingMode,
      reasonCode: decision.reasonCode,
      deliveryMode: decision.deliveryMode,
      reason: decision.reason,
      handle: { rowId },
      rowId,
      decision,
    };
    await this.#options.onBuffered?.(event, decision, rowId, result);
    return result;
  }

  async pumpReplay(limit = 100): Promise<number> {
    this.#assertOpen();
    this.#runtime.queueReplay("adapter");
    const batch = this.#runtime.claimReplayBatch(limit, "adapter");
    if (batch.length === 0) {
      return 0;
    }

    let delivered = 0;
    try {
      for (const entry of batch) {
        await this.#options.deliver(entry.event as IngressEvent<TPayload>, {
          rowId: entry.rowId,
          decision: this.#runtime.getIngressDecision(),
          source: "replay",
        });
        this.#runtime.acknowledgeReplayBatch([entry.rowId]);
        delivered += 1;
      }

      return delivered;
    } catch (error) {
      this.#runtime.failReplay(formatReplayError(error));
      throw error;
    }
  }

  resetReplay() {
    this.#assertOpen();
    return this.#runtime.resetReplay("adapter");
  }

  restartReplay() {
    this.#assertOpen();
    this.#runtime.resetReplay("adapter");
    return this.#runtime.queueReplay("adapter");
  }

  getSnapshot() {
    this.#assertOpen();
    return this.#runtime.getSnapshot();
  }

  getInspectedSnapshot() {
    this.#assertOpen();
    return this.#runtime.getInspectedSnapshot();
  }

  getReservoirStorageSettings() {
    this.#assertOpen();
    return this.#runtime.getReservoirStorageSettings();
  }

  close(): void {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    this.#runtime.close();
  }

  #assertOpen(): void {
    if (this.#closed) {
      throw new AdapterClosedError();
    }
  }
}
