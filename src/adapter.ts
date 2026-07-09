import { EnvelopeRuntime } from "./runtime.js";
import type {
  DeliveryAdapterOptions,
  EnvelopeConfig,
  IngressEvent,
} from "./types.js";

export class DeliveryRecoveryAdapter<TPayload = unknown> {
  readonly #runtime: EnvelopeRuntime;
  readonly #options: DeliveryAdapterOptions<TPayload>;

  constructor(options: DeliveryAdapterOptions<TPayload>, config: EnvelopeConfig) {
    this.#options = options;
    this.#runtime = new EnvelopeRuntime(config);
  }

  observeHeartbeat(service: string, at?: bigint) {
    return this.#runtime.observeHeartbeat(service, at);
  }

  async ingest(event: IngressEvent<TPayload>) {
    const { rowId, decision } = this.#runtime.inspectIngress(event);

    if (decision.shouldDeliverNow) {
      await this.#options.deliver(event, {
        rowId,
        decision,
        source: "live",
      });
      this.#runtime.acknowledgeDelivery([rowId]);
      return { rowId, decision, delivered: true };
    }

    await this.#options.onBuffered?.(event, decision, rowId);
    return { rowId, decision, delivered: false };
  }

  async pumpReplay(limit = 100): Promise<number> {
    this.#runtime.queueReplay("adapter");
    const batch = this.#runtime.claimReplayBatch(limit, "adapter");

    for (const entry of batch) {
      await this.#options.deliver(entry.event as IngressEvent<TPayload>, {
        rowId: entry.rowId,
        decision: this.#runtime.getIngressDecision(),
        source: "replay",
      });
    }

    this.#runtime.acknowledgeReplayBatch(batch.map((entry) => entry.rowId));
    return batch.length;
  }

  getSnapshot() {
    return this.#runtime.getSnapshot();
  }

  getInspectedSnapshot() {
    return this.#runtime.getInspectedSnapshot();
  }

  close(): void {
    this.#runtime.close();
  }
}
