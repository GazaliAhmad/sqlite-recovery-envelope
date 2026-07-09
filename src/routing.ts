import type { ReplayController } from "./replay.js";
import type { HealthTracker } from "./health.js";
import type {
  EnvelopeIngressDecision,
  EnvelopeRoutingAssessment,
  EnvelopeRoutingMode,
  ReservoirStats,
} from "./types.js";

export function assessRouting(
  healthTracker: HealthTracker,
  replay: ReplayController,
  reservoir: ReservoirStats,
  protectiveStopPendingRowLimit: number | null = null,
): EnvelopeRoutingAssessment {
  const health = healthTracker.getSummary();
  const replayState = replay.getState();

  if (
    replay.isGateClosed() &&
    (reservoir.totalPendingRows > 0 || reservoir.totalReplayingRows > 0)
  ) {
    const reasonCode =
      replayState === "waiting_confirmation"
        ? "replay_waiting_confirmation"
        : replayState === "retry_wait"
          ? "replay_retry_backoff"
          : replayState === "failed"
            ? "replay_terminal_failure"
          : "replay_gate_closed";
    return {
      routingMode: "gated_replay",
      reasonCode,
      affectedServices: [...health.offlineServices, ...health.degradedServices],
      health,
    };
  }

  if (
    protectiveStopPendingRowLimit !== null &&
    reservoir.totalPendingRows >= protectiveStopPendingRowLimit
  ) {
    return {
      routingMode: "protective_stop",
      reasonCode: "protective_storage_pressure",
      affectedServices: [
        ...health.offlineServices,
        ...health.degradedServices,
      ],
      health,
    };
  }

  if (
    reservoir.totalDeadLetterRows > 0 &&
    health.counts.offline === health.counts.total &&
    health.counts.total > 0
  ) {
    return {
      routingMode: "protective_stop",
      reasonCode: "protective_storage_pressure",
      affectedServices: health.offlineServices,
      health,
    };
  }

  if (health.counts.offline > 0) {
    return {
      routingMode: "buffer_only",
      reasonCode: "offline_dependencies",
      affectedServices: health.offlineServices,
      health,
    };
  }

  if (health.counts.degraded > 0) {
    return {
      routingMode: "degraded_bypass",
      reasonCode: "degraded_dependencies",
      affectedServices: health.degradedServices,
      health,
    };
  }

  return {
    routingMode: "normal",
    reasonCode: "healthy_dependencies",
    affectedServices: [],
    health,
  };
}

export function deriveRoutingMode(
  healthTracker: HealthTracker,
  replay: ReplayController,
  reservoir: ReservoirStats,
  protectiveStopPendingRowLimit: number | null = null,
): EnvelopeRoutingMode {
  return assessRouting(
    healthTracker,
    replay,
    reservoir,
    protectiveStopPendingRowLimit,
  ).routingMode;
}

export function createIngressDecision(
  assessment: EnvelopeRoutingAssessment,
): EnvelopeIngressDecision {
  const { routingMode, reasonCode, affectedServices } = assessment;

  const serviceList =
    affectedServices.length === 0 ? "" : ` (${affectedServices.join(", ")})`;

  switch (routingMode) {
    case "normal":
      return {
        action: "accept",
        routingMode,
        reasonCode,
        deliveryMode: "direct",
        reason: "All monitored services are healthy.",
        shouldBuffer: false,
        shouldDeliverNow: true,
        httpStatus: 202,
      };
    case "degraded_bypass":
      return {
        action: "accept",
        routingMode,
        reasonCode,
        deliveryMode: "degraded",
        reason: `At least one monitored service is degraded${serviceList}; use reduced-path delivery.`,
        shouldBuffer: false,
        shouldDeliverNow: true,
        httpStatus: 202,
      };
    case "buffer_only":
      return {
        action: "buffer_only",
        routingMode,
        reasonCode,
        deliveryMode: "buffered",
        reason: `Immediate downstream delivery is unsafe${serviceList}; ingress should be buffered locally.`,
        shouldBuffer: true,
        shouldDeliverNow: false,
        httpStatus: 202,
      };
    case "gated_replay":
      const replayReason =
        reasonCode === "replay_waiting_confirmation"
          ? "Replay is queued and waiting for healthy confirmation before backlog drains."
          : reasonCode === "replay_retry_backoff"
            ? "Replay is paused in retry backoff after a failed drain attempt."
            : reasonCode === "replay_terminal_failure"
              ? "Replay is blocked after reaching its retry limit and now requires explicit operator intervention."
            : "Replay gating is active while buffered backlog drains safely.";
      return {
        action: "buffer_only",
        routingMode,
        reasonCode,
        deliveryMode: "replay",
        reason: replayReason,
        shouldBuffer: true,
        shouldDeliverNow: false,
        httpStatus: 202,
      };
    case "protective_stop":
      return {
        action: "pause",
        routingMode,
        reasonCode,
        deliveryMode: "paused",
        reason: "Protective stop is active to shield local storage or downstream recovery.",
        shouldBuffer: false,
        shouldDeliverNow: false,
        httpStatus: 503,
      };
  }
}
