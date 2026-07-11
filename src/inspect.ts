import type {
  EnvelopeOperatorRecommendedAction,
  EnvelopeOperatorStatus,
  EnvelopeSnapshot,
  InspectedEnvelopeSnapshot,
} from "./types.js";

function toSafeMillisecondNumber(value: bigint, field: string): number {
  const converted = Number(value);
  if (!Number.isSafeInteger(converted)) {
    throw new RangeError(`${field} must fit within a safe integer millisecond value.`);
  }
  return converted;
}

function deriveOldestPendingAgeMs(
  observedAt: bigint,
  oldestPendingTimestamp: bigint | null,
): number | null {
  if (oldestPendingTimestamp === null) {
    return null;
  }
  const age = observedAt - oldestPendingTimestamp;
  return toSafeMillisecondNumber(age < 0n ? 0n : age, "oldestPendingAgeMs");
}

function deriveOperatorState(snapshot: EnvelopeSnapshot): {
  status: EnvelopeOperatorStatus;
  recommendedAction: EnvelopeOperatorRecommendedAction;
} {
  if (
    snapshot.replay.state === "failed" ||
    snapshot.ingressDecision.reasonCode === "replay_terminal_failure"
  ) {
    return { status: "critical", recommendedAction: "restart_replay" };
  }

  switch (snapshot.routingMode) {
    case "protective_stop":
      return { status: "critical", recommendedAction: "relieve_storage_pressure" };
    case "gated_replay":
      return { status: "recovering", recommendedAction: "monitor_recovery" };
    case "buffer_only":
      return { status: "degraded", recommendedAction: "monitor_buffer_capacity" };
    case "degraded_bypass":
      return { status: "degraded", recommendedAction: "investigate_services" };
    case "normal":
      return { status: "healthy", recommendedAction: "none" };
  }
}

function deriveStoragePressure(snapshot: EnvelopeSnapshot) {
  const pendingRows = snapshot.reservoir.totalPendingRows;
  const pendingRowLimit =
    snapshot.reservoirLimits?.protectiveStopPendingRowLimit ?? null;

  if (pendingRowLimit === null) {
    return {
      pendingRows,
      pendingRowLimit: null,
      remainingPendingRows: null,
      utilizationRatio: null,
      atOrAboveLimit: false,
      protectiveStopActive: snapshot.routingMode === "protective_stop",
    };
  }

  return {
    pendingRows,
    pendingRowLimit,
    remainingPendingRows: Math.max(0, pendingRowLimit - pendingRows),
    utilizationRatio: pendingRows / pendingRowLimit,
    atOrAboveLimit: pendingRows >= pendingRowLimit,
    protectiveStopActive: snapshot.routingMode === "protective_stop",
  };
}

export function inspectEnvelopeSnapshot(
  snapshot: EnvelopeSnapshot,
  observedAt: bigint = BigInt(Date.now()),
): InspectedEnvelopeSnapshot {
  const acceptsIngress = snapshot.ingressDecision.action !== "pause";
  const liveFlowGated =
    snapshot.routingMode === "gated_replay" || snapshot.replay.state === "active";
  const backlogPending = snapshot.reservoir.totalPendingRows;
  const { status, recommendedAction } = deriveOperatorState(snapshot);
  const operatorAttention = status !== "healthy";

  return {
    schemaVersion: 1,
    observedAtMs: toSafeMillisecondNumber(observedAt, "observedAtMs"),
    status,
    recommendedAction,
    ingress: {
      acceptsIngress,
      routingMode: snapshot.routingMode,
      deliveryMode: snapshot.ingressDecision.deliveryMode,
      reasonCode: snapshot.ingressDecision.reasonCode,
      statusCode: snapshot.ingressDecision.httpStatus,
    },
    services: {
      counts: { ...snapshot.routingAssessment.health.counts },
      affected: [...snapshot.routingAssessment.affectedServices],
    },
    backlog: {
      pending: snapshot.reservoir.totalPendingRows,
      replaying: snapshot.reservoir.totalReplayingRows,
      deadLetter: snapshot.reservoir.totalDeadLetterRows,
      oldestPendingAgeMs: deriveOldestPendingAgeMs(
        observedAt,
        snapshot.reservoir.oldestPendingTimestamp,
      ),
    },
    replay: {
      state: snapshot.replay.state,
      retryCount: snapshot.replay.retryCount,
      retryAtMs:
        snapshot.replay.retryAt === null
          ? null
          : toSafeMillisecondNumber(snapshot.replay.retryAt, "retryAtMs"),
      lastError: snapshot.replay.lastError,
      liveFlowGated,
    },
    storagePressure: deriveStoragePressure(snapshot),
    operationalState: snapshot.routingMode,
    acceptsIngress,
    liveFlowGated,
    backlogPending,
    replayState: snapshot.replay.state,
    operatorAttention,
    affectedServices: [...snapshot.routingAssessment.affectedServices],
    summary: `${snapshot.routingMode}: ${snapshot.ingressDecision.reason}`,
  };
}

export type {
  EnvelopeOperatorBacklogSnapshot,
  EnvelopeOperatorIngressSnapshot,
  EnvelopeOperatorRecommendedAction,
  EnvelopeOperatorReplaySnapshot,
  EnvelopeOperatorServiceSnapshot,
  EnvelopeOperatorStatus,
  EnvelopeOperatorStoragePressureSnapshot,
  InspectedEnvelopeSnapshot,
} from "./types.js";
