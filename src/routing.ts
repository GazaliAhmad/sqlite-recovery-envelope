import type { ReplayController } from "./replay.js";
import type { HealthTracker } from "./health.js";
import type { EnvelopeIngressDecision, EnvelopeRoutingMode, ReservoirStats } from "./types.js";

export function deriveRoutingMode(
  healthTracker: HealthTracker,
  replay: ReplayController,
  reservoir: ReservoirStats,
): EnvelopeRoutingMode {
  const services = healthTracker.getSnapshot();
  const offlineCount = services.filter((service) => service.state === "offline").length;
  const degradedCount = services.filter((service) => service.state === "degraded").length;

  if (replay.isGateClosed()) {
    return "gated_replay";
  }

  if (reservoir.totalDeadLetterRows > 0 && offlineCount === services.length) {
    return "protective_stop";
  }

  if (offlineCount > 0) {
    return "buffer_only";
  }

  if (degradedCount > 0) {
    return "degraded_bypass";
  }

  return "normal";
}

export function createIngressDecision(routingMode: EnvelopeRoutingMode): EnvelopeIngressDecision {
  switch (routingMode) {
    case "normal":
      return {
        action: "accept",
        routingMode,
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
        deliveryMode: "degraded",
        reason: "At least one monitored service is degraded; use reduced-path delivery.",
        shouldBuffer: false,
        shouldDeliverNow: true,
        httpStatus: 202,
      };
    case "buffer_only":
      return {
        action: "buffer_only",
        routingMode,
        deliveryMode: "buffered",
        reason: "Immediate downstream delivery is unsafe; ingress should be buffered locally.",
        shouldBuffer: true,
        shouldDeliverNow: false,
        httpStatus: 202,
      };
    case "gated_replay":
      return {
        action: "buffer_only",
        routingMode,
        deliveryMode: "replay",
        reason: "Replay gating is active while buffered backlog drains safely.",
        shouldBuffer: true,
        shouldDeliverNow: false,
        httpStatus: 202,
      };
    case "protective_stop":
      return {
        action: "pause",
        routingMode,
        deliveryMode: "paused",
        reason: "Protective stop is active to shield local storage or downstream recovery.",
        shouldBuffer: false,
        shouldDeliverNow: false,
        httpStatus: 503,
      };
  }
}
