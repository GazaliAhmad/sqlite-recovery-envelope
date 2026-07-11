import { DeliveryRecoveryAdapter } from "./adapter.js";
import type {
  BoundaryIngressResult,
  DeliveryAdapterOptions,
  EnvelopeConfig,
  EnvelopeHealthState,
  EnvelopeOperatorRecommendedAction,
  IngressEvent,
  InspectedEnvelopeSnapshot,
} from "./types.js";

export type KeepWatchState = "ok" | "watch" | "alert";

export interface KeepWatchConfig extends Omit<EnvelopeConfig, "monitoredServices"> {
  targets: string[];
}

export interface KeepWatchObservation {
  target: string;
  state: EnvelopeHealthState;
  reason?: string | null;
  observedAt?: bigint;
}

export interface KeepWatchStatus {
  state: KeepWatchState;
  recommendedAction: EnvelopeOperatorRecommendedAction;
  affectedTargets: string[];
  acceptsIngress: boolean;
  backlogPending: number;
  operator: InspectedEnvelopeSnapshot;
}

function deriveKeepWatchState(
  snapshot: InspectedEnvelopeSnapshot,
): KeepWatchState {
  switch (snapshot.status) {
    case "healthy":
      return "ok";
    case "degraded":
    case "recovering":
      return "watch";
    case "critical":
      return "alert";
  }
}

/**
 * Reference domain adapter showing how target observations can sit on top of the
 * generic recovery envelope without adding target topology to the core runtime.
 */
export class KeepWatchAdapter<TPayload = unknown> {
  readonly #adapter: DeliveryRecoveryAdapter<TPayload>;

  constructor(
    options: DeliveryAdapterOptions<TPayload>,
    config: KeepWatchConfig,
  ) {
    const { targets, ...envelopeConfig } = config;
    this.#adapter = new DeliveryRecoveryAdapter(options, {
      ...envelopeConfig,
      monitoredServices: targets,
    });
  }

  observe(observation: KeepWatchObservation) {
    const { target, state, reason = null, observedAt } = observation;
    if (state === "online") {
      this.#adapter.clearServiceStateOverride(target, observedAt);
      return this.#adapter.observeHeartbeat(target, observedAt);
    }
    return this.#adapter.overrideServiceState(
      target,
      state,
      reason,
      observedAt,
    );
  }

  ingest(event: IngressEvent<TPayload>): Promise<BoundaryIngressResult> {
    return this.#adapter.ingest(event);
  }

  pumpReplay(limit = 100): Promise<number> {
    return this.#adapter.pumpReplay(limit);
  }

  resetReplay() {
    return this.#adapter.resetReplay();
  }

  restartReplay() {
    return this.#adapter.restartReplay();
  }

  getStatus(): KeepWatchStatus {
    const operator = this.#adapter.getInspectedSnapshot();
    return {
      state: deriveKeepWatchState(operator),
      recommendedAction: operator.recommendedAction,
      affectedTargets: [...operator.services.affected],
      acceptsIngress: operator.ingress.acceptsIngress,
      backlogPending: operator.backlog.pending,
      operator,
    };
  }

  getReservoirStorageSettings() {
    return this.#adapter.getReservoirStorageSettings();
  }

  close(): void {
    this.#adapter.close();
  }
}
