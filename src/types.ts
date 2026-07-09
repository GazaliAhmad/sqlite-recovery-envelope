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
}

export interface InspectedEnvelopeSnapshot {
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

export interface DeliveryAdapterOptions<TPayload = unknown> {
  deliver(
    event: IngressEvent<TPayload>,
    context: DeliveryContext,
  ): Promise<void>;
  onBuffered?(
    event: IngressEvent<TPayload>,
    decision: EnvelopeIngressDecision,
    rowId: number,
  ): Promise<void>;
}

export interface ReplayEntry<TPayload = unknown> {
  rowId: number;
  event: IngressEvent<TPayload>;
}
