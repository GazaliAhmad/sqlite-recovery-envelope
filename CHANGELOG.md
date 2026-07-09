## v0.2.4

- made `queueReplay()` a no-op when no backlog exists so the Phase 2 state machine no longer creates misleading replay-gate states without pending work
- extended the Phase 2 replay contract to validate the empty-backlog replay-queue edge directly

## v0.2.3

- split replay-gated ingress reasoning into distinct Phase 2 reason codes so callers can tell the difference between queued replay confirmation, generic active replay gating, and retry-backoff gating without relying only on raw replay state snapshots
- extended the Phase 2 routing and replay contracts to validate `replay_waiting_confirmation` and `replay_retry_backoff` directly through routing assessments and ingress decisions

## v0.2.2

- tightened replay batch state transitions so partially drained backlog returns to a clean queued/waiting state instead of leaving stale `active` snapshot data behind
- extended the Phase 2 replay contract to cover fail -> `retry_wait` -> fresh health reconfirmation -> retry drain, plus multi-batch replay progression when backlog remains after one acknowledged replay batch

## v0.2.1

- added explicit manual service-state override support so callers can force dependency health to `online`, `degraded`, or `offline` without waiting on heartbeat thresholds
- added a dedicated Phase 2 health contract covering manual override behavior and routing transitions
- added `runtime.resetReplay()` so queued replay can be returned to idle explicitly without waiting for a full drain cycle
- turned `replay.healthConfirmationHeartbeats` into enforced runtime behavior so queued replay now waits in `waiting_confirmation` until monitored services satisfy the configured confirmation threshold
- updated the adapter replay pump to queue before claiming, ensuring replay-gate semantics match the low-level runtime path
- added a dedicated Phase 2 replay contract covering confirmation-gated replay start at both runtime and adapter levels
- reset healthy-heartbeat confirmation after stale health periods and manual overrides so replay readiness depends on fresh recovery signals rather than stale historical counts
- turned `retry_wait` into a real replay state so failed replay batches back off coherently, re-enter pending storage, and require fresh health confirmation before retrying

## v0.2.0

- completed the first real Phase 2 state-machine layer for `sqlite-recovery-envelope`
- added routing assessments, reason codes, affected-service reporting, and deterministic routing contract validation
- added a configurable `protectiveStopPendingRowLimit` threshold plus Phase 2 routing coverage for threshold-driven `protective_stop`

## v0.1.1

- aligned the SQLite reservoir startup pattern more closely with `C:\dev\causal-order-monitor` by normalizing database paths and improving local-filesystem guidance in startup errors
- updated the Phase 1 contract scripts to use OS temp workspaces created with `mkdtempSync(join(tmpdir(), ...))` instead of depending on repo-local SQLite test paths
- tightened the README examples so they match the current shipped API precisely, including explicit `.pumpReplay()` usage and the exported config/bootstrap helpers
- separated internal monitor-ingest/runtime timing from event timestamps in the SQLite reservoir and removed raw `Date.now()` usage from core storage operations
- corrected reservoir persistence so `event_timestamp_ms` stores the ingress event timestamp while retention continues to use monitor-ingest time

## v0.1.0

- completed the Phase 1 storage/bootstrap foundation for `sqlite-recovery-envelope`
- added validated config resolution, file/env config loading, and stricter reservoir startup checks
- added a native `node:sqlite` reservoir contract and Phase 1 validation scripts

## v0.0.2

- aligned the scaffold docs with the authoritative architectural specification in `.local/tech-specs.md`
- rewrote the package story around a topology-agnostic monitor core with pluggable adapters
- clarified that domain-specific "keep watch" integrations should sit on top of the generic runtime instead of shaping the core API

## v0.0.1

- scaffolded the initial npm package metadata for `sqlite-recovery-envelope`
- established a minimal TypeScript build surface
- documented the package as a domain-agnostic, zero-dependency ingress recovery proxy while the runtime API is being designed
