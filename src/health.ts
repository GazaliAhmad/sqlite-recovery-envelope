import type {
  EnvelopeHealthSummary,
  EnvelopeHealthState,
  EnvelopeServiceSignalSource,
  EnvelopeServiceSnapshot,
} from "./types.js";
import type { ResolvedEnvelopeConfig } from "./config.js";

type MonotonicNow = () => bigint;

interface InternalHealthState {
  service: string;
  lastHeartbeatAt: bigint | null;
  onlineSinceAt: bigint | null;
  consecutiveHealthyHeartbeats: number;
  manualOverrideState: EnvelopeHealthState | null;
  manualOverrideReason: string | null;
  manualOverrideObservedAt: bigint | null;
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
        onlineSinceAt: null,
        consecutiveHealthyHeartbeats: 0,
        manualOverrideState: null,
        manualOverrideReason: null,
        manualOverrideObservedAt: null,
      });
    }
  }

  observeHeartbeat(service: string, at = this.#now()): EnvelopeServiceSnapshot {
    const state = this.#services.get(service);
    if (!state) {
      throw new Error(`Unknown monitored service: ${service}`);
    }

    const wasOnline =
      state.manualOverrideState === null &&
      this.#deriveState(service, at).state === "online";

    state.lastHeartbeatAt = at;
    state.onlineSinceAt = wasOnline ? state.onlineSinceAt ?? at : at;
    state.consecutiveHealthyHeartbeats = wasOnline
      ? state.consecutiveHealthyHeartbeats + 1
      : 1;

    return this.getServiceSnapshot(service);
  }

  getServiceSnapshot(service: string, at = this.#now()): EnvelopeServiceSnapshot {
    const state = this.#services.get(service);
    if (!state) {
      throw new Error(`Unknown monitored service: ${service}`);
    }

    const derived = this.#deriveState(service, at);

    return {
      service,
      state: derived.state,
      lastHeartbeatAt: state.lastHeartbeatAt,
      consecutiveHealthyHeartbeats: state.consecutiveHealthyHeartbeats,
      signalSource: derived.signalSource,
      manualOverrideReason: state.manualOverrideReason,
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

  getMinimumConsecutiveHealthyHeartbeats(at = this.#now()): number {
    const services = this.getSnapshot(at);
    if (services.length === 0) {
      return 0;
    }

    return services.reduce((minimum, service) => {
      if (service.state !== "online") {
        return 0;
      }

      return Math.min(minimum, service.consecutiveHealthyHeartbeats);
    }, Number.POSITIVE_INFINITY);
  }

  getMinimumOnlineStabilityDuration(at = this.#now()): bigint {
    const services = this.getSnapshot(at);
    if (services.length === 0) {
      return 0n;
    }

    return [...this.#services.values()].reduce((minimum, state) => {
      const snapshot = services.find((service) => service.service === state.service);
      if (!snapshot || snapshot.state !== "online" || state.onlineSinceAt === null) {
        return 0n;
      }

      const duration = at - state.onlineSinceAt;
      return minimum < duration ? minimum : duration;
    }, BigInt(Number.MAX_SAFE_INTEGER));
  }

  getSummary(at = this.#now()): EnvelopeHealthSummary {
    const services = this.getSnapshot(at);
    const onlineServices = services
      .filter((service) => service.state === "online")
      .map((service) => service.service);
    const degradedServices = services
      .filter((service) => service.state === "degraded")
      .map((service) => service.service);
    const offlineServices = services
      .filter((service) => service.state === "offline")
      .map((service) => service.service);

    return {
      counts: {
        online: onlineServices.length,
        degraded: degradedServices.length,
        offline: offlineServices.length,
        total: services.length,
      },
      onlineServices,
      degradedServices,
      offlineServices,
    };
  }

  resetConsecutiveHealthyHeartbeats(): void {
    for (const state of this.#services.values()) {
      state.consecutiveHealthyHeartbeats = 0;
    }
  }

  overrideServiceState(
    service: string,
    nextState: EnvelopeHealthState,
    reason: string | null = null,
    observedAt = this.#now(),
  ): EnvelopeServiceSnapshot {
    const state = this.#services.get(service);
    if (!state) {
      throw new Error(`Unknown monitored service: ${service}`);
    }

    state.manualOverrideState = nextState;
    state.manualOverrideReason = reason;
    state.manualOverrideObservedAt = observedAt;
    state.onlineSinceAt = null;
    state.consecutiveHealthyHeartbeats = 0;

    return this.getServiceSnapshot(service, observedAt);
  }

  clearServiceStateOverride(service: string, at = this.#now()): EnvelopeServiceSnapshot {
    const state = this.#services.get(service);
    if (!state) {
      throw new Error(`Unknown monitored service: ${service}`);
    }

    state.manualOverrideState = null;
    state.manualOverrideReason = null;
    state.manualOverrideObservedAt = null;
    state.onlineSinceAt = null;
    state.consecutiveHealthyHeartbeats = 0;

    return this.getServiceSnapshot(service, at);
  }

  #deriveState(
    service: string,
    at: bigint,
  ): { state: EnvelopeHealthState; signalSource: EnvelopeServiceSignalSource } {
    const state = this.#services.get(service);
    if (!state) {
      return {
        state: "offline",
        signalSource: "heartbeat",
      };
    }

    if (state.manualOverrideState !== null) {
      return {
        state: state.manualOverrideState,
        signalSource: "manual_override",
      };
    }

    if (state.lastHeartbeatAt === null) {
      return {
        state: "offline",
        signalSource: "heartbeat",
      };
    }

    const elapsedMs = Number(at - state.lastHeartbeatAt);
    const thresholds = this.#config.health[service];

    if (elapsedMs >= thresholds.offlineAfterMs) {
      return {
        state: "offline",
        signalSource: "heartbeat",
      };
    }

    if (elapsedMs >= thresholds.degradedAfterMs) {
      return {
        state: "degraded",
        signalSource: "heartbeat",
      };
    }

    return {
      state: "online",
      signalSource: "heartbeat",
    };
  }
}
