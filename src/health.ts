import type {
  EnvelopeHealthState,
  EnvelopeServiceSnapshot,
} from "./types.js";
import type { ResolvedEnvelopeConfig } from "./config.js";

type MonotonicNow = () => bigint;

interface InternalHealthState {
  service: string;
  lastHeartbeatAt: bigint | null;
  consecutiveHealthyHeartbeats: number;
}

export class HealthTracker {
  readonly #now: MonotonicNow;
  readonly #services = new Map<string, InternalHealthState>();
  readonly #config: ResolvedEnvelopeConfig;

  constructor(config: ResolvedEnvelopeConfig, now: MonotonicNow) {
    this.#config = config;
    this.#now = now;

    for (const service of config.monitoredServices) {
      this.#services.set(service, {
        service,
        lastHeartbeatAt: null,
        consecutiveHealthyHeartbeats: 0,
      });
    }
  }

  observeHeartbeat(service: string, at = this.#now()): EnvelopeServiceSnapshot {
    const state = this.#services.get(service);
    if (!state) {
      throw new Error(`Unknown monitored service: ${service}`);
    }

    state.lastHeartbeatAt = at;
    state.consecutiveHealthyHeartbeats += 1;

    return this.getServiceSnapshot(service);
  }

  getServiceSnapshot(service: string, at = this.#now()): EnvelopeServiceSnapshot {
    const state = this.#services.get(service);
    if (!state) {
      throw new Error(`Unknown monitored service: ${service}`);
    }

    return {
      service,
      state: this.#deriveState(service, at),
      lastHeartbeatAt: state.lastHeartbeatAt,
      consecutiveHealthyHeartbeats: state.consecutiveHealthyHeartbeats,
    };
  }

  getSnapshot(at = this.#now()): EnvelopeServiceSnapshot[] {
    return [...this.#services.keys()].map((service) =>
      this.getServiceSnapshot(service, at),
    );
  }

  getHealthyServiceCount(at = this.#now()): number {
    return this.getSnapshot(at).filter((service) => service.state === "online").length;
  }

  resetConsecutiveHealthyHeartbeats(): void {
    for (const state of this.#services.values()) {
      state.consecutiveHealthyHeartbeats = 0;
    }
  }

  #deriveState(service: string, at: bigint): EnvelopeHealthState {
    const state = this.#services.get(service);
    if (!state || state.lastHeartbeatAt === null) {
      return "offline";
    }

    const elapsedMs = Number(at - state.lastHeartbeatAt);
    const thresholds = this.#config.health[service];

    if (elapsedMs >= thresholds.offlineAfterMs) {
      return "offline";
    }

    if (elapsedMs >= thresholds.degradedAfterMs) {
      return "degraded";
    }

    return "online";
  }
}
