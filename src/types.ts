export type EnvelopeHealthState = "online" | "degraded" | "offline";
export type EnvelopeServiceSignalSource = "heartbeat" | "manual_override";

export type EnvelopeRoutingMode =
  | "normal"
  | "degraded_bypass"
  | "buffer_only"
  | "gated_replay"
  | "protective_stop";

export type EnvelopeRoutingReasonCode =
  | "healthy_dependencies"
  | "degraded_dependencies"
  | "offline_dependencies"
  | "replay_gate_closed"
  | "replay_waiting_confirmation"
  | "replay_retry_backoff"
  | "replay_terminal_failure"
  | "protective_storage_pressure";

export type EnvelopeIngressAction = "accept" | "buffer_only" | "pause";

export type EnvelopeDeliveryMode =
  | "direct"
  | "degraded"
  | "buffered"
  | "replay"
  | "paused";

export type EnvelopeReplaySessionState =
  | "idle"
  | "queued"
  | "waiting_confirmation"
  | "active"
  | "retry_wait"
  | "completed"
  | "failed";

export type ReplayOrchestrationOwner = "manual" | "adapter";

export interface IngressEvent<TPayload = unknown> {
  id: string;
  timestamp: bigint;
  payload: TPayload;
}

export interface EnvelopeServiceHealthConfig {
  degradedAfterMs: number;
  offlineAfterMs: number;
}

export interface EnvelopeReservoirConfig {
  databasePath: string;
  rollingBufferWindowMs?: number | string;
  fullOutageMaxWindowMs?: number | string;
  pruneIntervalMs?: number | string;
  pruneBatchSize?: number;
  protectiveStopPendingRowLimit?: number;
}

export interface EnvelopeReplayConfig {
  healthConfirmationHeartbeats?: number;
  recoveryStabilizationMs?: number | string;
  pauseLiveFlowDuringReplay?: boolean;
  retryBackoffMs?: number | string;
  retryBackoffMultiplier?: number;
  maxRetryBackoffMs?: number | string;
  maxReplayAttempts?: number | null;
}

export interface EnvelopeConfig {
  monitoredServices: string[];
  reservoir: EnvelopeReservoirConfig;
  replay?: EnvelopeReplayConfig;
  health?: Record<string, Partial<EnvelopeServiceHealthConfig>>;
}

export interface EnvelopeIngressDecision {
  action: EnvelopeIngressAction;
  routingMode: EnvelopeRoutingMode;
  reasonCode: EnvelopeRoutingReasonCode;
  deliveryMode: EnvelopeDeliveryMode;
  reason: string;
  shouldBuffer: boolean;
  shouldDeliverNow: boolean;
  httpStatus: 202 | 503;
}

export interface EnvelopeServiceCounts {
  online: number;
  degraded: number;
  offline: number;
  total: number;
}

export interface EnvelopeHealthSummary {
  counts: EnvelopeServiceCounts;
  onlineServices: string[];
  degradedServices: string[];
  offlineServices: string[];
}

export interface EnvelopeRoutingAssessment {
  routingMode: EnvelopeRoutingMode;
  reasonCode: EnvelopeRoutingReasonCode;
  affectedServices: string[];
  health: EnvelopeHealthSummary;
}

export interface EnvelopeServiceSnapshot {
  service: string;
  state: EnvelopeHealthState;
  lastHeartbeatAt: bigint | null;
  consecutiveHealthyHeartbeats: number;
  signalSource: EnvelopeServiceSignalSource;
  manualOverrideReason: string | null;
}

export interface ReservoirStats {
  totalRows: number;
  totalPendingRows: number;
  totalDeliveredRows: number;
  totalReplayingRows: number;
  totalDeadLetterRows: number;
  oldestPendingTimestamp: bigint | null;
}

export interface ReservoirStorageSettings {
  journalMode: string;
  synchronous: string;
}

export interface ReplaySessionSnapshot {
  state: EnvelopeReplaySessionState;
  lastError: string | null;
  retryAt: bigint | null;
  retryCount: number;
  activeRowIds: number[];
}

export interface EnvelopeSnapshot {
  routingMode: EnvelopeRoutingMode;
  ingressDecision: EnvelopeIngressDecision;
  routingAssessment: EnvelopeRoutingAssessment;
  services: EnvelopeServiceSnapshot[];
  replay: ReplaySessionSnapshot;
  reservoir: ReservoirStats;
  reservoirLimits?: {
    protectiveStopPendingRowLimit: number | null;
  };
}

export type EnvelopeOperatorStatus =
  | "healthy"
  | "degraded"
  | "recovering"
  | "critical";

export type EnvelopeOperatorRecommendedAction =
  | "none"
  | "investigate_services"
  | "monitor_buffer_capacity"
  | "monitor_recovery"
  | "restart_replay"
  | "relieve_storage_pressure";

export interface EnvelopeOperatorIngressSnapshot {
  acceptsIngress: boolean;
  routingMode: EnvelopeRoutingMode;
  deliveryMode: EnvelopeDeliveryMode;
  reasonCode: EnvelopeRoutingReasonCode;
  statusCode: 202 | 503;
}

export interface EnvelopeOperatorServiceSnapshot {
  counts: EnvelopeServiceCounts;
  affected: string[];
}

export interface EnvelopeOperatorBacklogSnapshot {
  pending: number;
  replaying: number;
  deadLetter: number;
  oldestPendingAgeMs: number | null;
}

export interface EnvelopeOperatorReplaySnapshot {
  state: EnvelopeReplaySessionState;
  retryCount: number;
  retryAtMs: number | null;
  lastError: string | null;
  liveFlowGated: boolean;
}

export interface EnvelopeOperatorStoragePressureSnapshot {
  pendingRows: number;
  pendingRowLimit: number | null;
  remainingPendingRows: number | null;
  utilizationRatio: number | null;
  atOrAboveLimit: boolean;
  protectiveStopActive: boolean;
}

export interface InspectedEnvelopeSnapshot {
  schemaVersion: 1;
  observedAtMs: number;
  status: EnvelopeOperatorStatus;
  recommendedAction: EnvelopeOperatorRecommendedAction;
  ingress: EnvelopeOperatorIngressSnapshot;
  services: EnvelopeOperatorServiceSnapshot;
  backlog: EnvelopeOperatorBacklogSnapshot;
  replay: EnvelopeOperatorReplaySnapshot;
  storagePressure: EnvelopeOperatorStoragePressureSnapshot;
  /**
   * Backward-compatible flattened fields. Prefer the structured operator fields above.
   */
  operationalState: EnvelopeRoutingMode;
  acceptsIngress: boolean;
  liveFlowGated: boolean;
  backlogPending: number;
  replayState: EnvelopeReplaySessionState;
  operatorAttention: boolean;
  affectedServices: string[];
  summary: string;
}

export interface DeliveryContext {
  rowId: number;
  decision: EnvelopeIngressDecision;
  source: "live" | "replay";
}

export type BoundaryIngressOutcome = "delivered" | "buffered" | "paused";

export interface BoundaryIngressHandle {
  rowId: number;
}

export interface BoundaryIngressResult {
  outcome: BoundaryIngressOutcome;
  statusCode: 202 | 503;
  accepted: boolean;
  persisted: boolean;
  delivered: boolean;
  routingMode: EnvelopeRoutingMode;
  reasonCode: EnvelopeRoutingReasonCode;
  deliveryMode: EnvelopeDeliveryMode;
  reason: string;
  /**
   * Public adapter-facing ingress handle for accepted work.
   */
  handle: BoundaryIngressHandle | null;
  /**
   * Backward-compatible raw storage row id. Prefer `handle` in adapter-facing code.
   */
  rowId: number | null;
  /**
   * Full low-level ingress decision. Adapter-facing boundary code can usually rely on the
   * flattened top-level fields instead.
   */
  decision: EnvelopeIngressDecision;
}

export interface DeliveryAdapterOptions<TPayload = unknown> {
  deliver(
    event: IngressEvent<TPayload>,
    context: DeliveryContext,
  ): Promise<void>;
  onBuffered?(
    event: IngressEvent<TPayload>,
    decision: EnvelopeIngressDecision,
    rowId: number,
    result: BoundaryIngressResult,
  ): Promise<void>;
  onPaused?(
    event: IngressEvent<TPayload>,
    decision: EnvelopeIngressDecision,
    result: BoundaryIngressResult,
  ): Promise<void>;
}

export interface ReplayEntry<TPayload = unknown> {
  rowId: number;
  event: IngressEvent<TPayload>;
}
