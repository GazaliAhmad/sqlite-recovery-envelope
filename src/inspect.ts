import type { EnvelopeSnapshot, InspectedEnvelopeSnapshot } from "./types.js";

export function inspectEnvelopeSnapshot(
  snapshot: EnvelopeSnapshot,
): InspectedEnvelopeSnapshot {
  const acceptsIngress = snapshot.ingressDecision.action !== "pause";
  const liveFlowGated =
    snapshot.routingMode === "gated_replay" || snapshot.replay.state === "active";
  const backlogPending = snapshot.reservoir.totalPendingRows;
  const operatorAttention =
    snapshot.routingMode !== "normal" || snapshot.replay.state === "failed";

  return {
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
