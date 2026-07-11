## v0.6.0

- expanded GitHub Actions CI coverage to run the full validation suite on both Node.js 22 and Node.js 24, preserving the minimum supported runtime check while validating the active development runtime line

## v0.5.7

- added the published `./keep-watch` reference adapter, translating domain target observations into generic health signals and reducing the stable operator contract to `ok`, `watch`, or `alert` without introducing target topology into the core runtime
- exposed adapter-level manual state override and clear operations needed by specialized compositions, and added a lifecycle contract covering healthy delivery, degradation, outage buffering, protective-stop refusal, recovery replay, unknown targets, and shutdown safety

## v0.5.6

- hardened every documented package subpath with an offline packed-tarball consumer contract that installs the actual npm artifact into a clean ESM project, verifies all runtime entry points and exported package metadata, and compiles TypeScript against every declaration surface

## v0.5.5

- completed Phase 5 snapshot query-safety validation with a deterministic 25,000-row populated-reservoir benchmark that measures the real operator snapshot path and reports median, p95, and maximum latency without imposing an environment-sensitive timing threshold

## v0.5.4

- completed structured backlog, replay, and storage-pressure visibility with configured pending-row limits, remaining capacity, exact utilization ratios, numeric boundary state, and actual protective-stop posture while preserving `null` when no storage limit is configured

## v0.5.3

- added `npm run test:phase5` to the full CI path with contract and documentation coverage for healthy, degraded, buffered, recovering, retry-wait, terminal replay failure, and protective-stop semantics

## v0.5.2

- reduced runtime operator snapshots to one reservoir-statistics read and moved state aggregation onto a covering `(replay_state, monitor_ingest_at_ms)` index with query-plan contract coverage

## v0.5.1

- made empty-reservoir backlog age remain explicitly `null`, preserved real `0n` timestamps, and clamped ahead-of-runtime-clock age calculations without implying phantom pending work

## v0.5.0

- introduced the versioned Phase 5 operator snapshot contract with deterministic status/action synthesis, structured ingress/service/backlog/replay views, JSON-safe millisecond timestamps, and backward-compatible flattened inspection fields
- exported the new operator status, recommended-action, ingress, service, backlog, and replay snapshot types through the root and `./inspect` public surfaces
- defined `monitor_buffer_capacity` as contained `202` buffering and `relieve_storage_pressure` as non-persisted `503` protective stop so external operator tooling can distinguish degraded service from blocked ingress

## v0.4.4

- added GitHub Actions CI and release-publish workflows modeled on the monitor package, including a release-triggered npm provenance publish flow for OIDC setup
- added package-level `ci`, `pack:check`, `publish:dry-run`, and `release:check` scripts plus `prepublishOnly` enforcement so local and CI release validation use the same checks

## v0.4.3

- hardened adapter lifecycle semantics with an idempotent `close()` and typed `AdapterClosedError` guards so post-shutdown adapter usage now fails fast instead of touching a closed runtime

## v0.4.2

- threaded the structured boundary `ingest()` result into adapter `onBuffered()` and `onPaused()` hooks so callback code can use `statusCode`, `handle`, and top-level routing/reason metadata without re-deriving them from older positional arguments

## v0.4.1

- flattened adapter-facing routing and reason metadata onto `ingest()` results with top-level `routingMode`, `reasonCode`, `deliveryMode`, and `reason` fields so HTTP or worker boundary code no longer needs to reach into `result.decision` for common response mapping

## v0.4.0

- turned the high-level adapter into a clearer boundary-facing ingress surface by returning structured `ingest()` results with explicit `delivered`, `buffered`, and `paused` outcomes
- added top-level adapter result `statusCode` and ingress `handle` fields, and documented `handle` as the preferred adapter-facing accepted-work reference instead of encouraging direct raw storage row-id usage
- made adapter-side protective-stop ingress refuse work without persisting a reservoir row, so paused outcomes now match the documented `503` admission-refusal boundary more closely
- added optional adapter `onPaused()` handling plus a dedicated Phase 4 boundary contract covering delivered, buffered, and refused ingress behavior
- added concrete README integration patterns for HTTP handlers, webhook receivers, and worker-style consumers plus a dedicated `npm run test:phase4` entrypoint for boundary-surface validation

## v0.3.4

- made adapter-managed replay acknowledge rows one at a time so a mid-batch failure no longer causes already-delivered replay rows to be re-queued and duplicated on retry
- added adapter-side `resetReplay()`, `restartReplay()`, and reservoir-settings passthroughs so adapter-owned runtimes have explicit operator recovery controls after terminal replay failure
- added a dedicated Phase 3 adapter orchestration contract covering partial replay delivery failure, terminal adapter-owned replay failure, explicit operator restart, and clean replay completion after restart

## v0.3.3

- added configurable `replay.maxReplayAttempts` so repeated replay failures can transition into a terminal `failed` posture instead of retrying forever
- made terminal replay failure keep ingress clamped with a distinct `replay_terminal_failure` routing reason until an operator explicitly re-queues replay
- added a dedicated Phase 3 terminal-failure contract covering retry-limit exhaustion, terminal replay gating, buffered ingress under terminal failure, and manual replay restart after operator intervention

## v0.3.2

- turned replay retry backoff into a configurable bounded exponential policy with `replay.retryBackoffMultiplier` and `replay.maxRetryBackoffMs`
- added `retryCount` to replay snapshots so callers can observe retry escalation directly across repeated failed drain attempts
- added a dedicated Phase 3 retry-loop contract covering first-retry base delay, exponential growth across repeated failures, max-backoff clamping, and retry-count reset after successful drain completion

## v0.3.1

- added configurable `replay.recoveryStabilizationMs` so replay can require dependencies to remain continuously healthy for a minimum time window, not just hit a heartbeat count
- made replay readiness reset cleanly after degraded/manual override flaps, so recovery drain waits for a fresh healthy stabilization period before resuming
- added a dedicated Phase 3 recovery-stability contract covering stabilization windows, flapping recovery resets, and replay start after sustained health

## v0.3.0

- made active replay clamping strict so ingress remains `gated_replay` while replay-owned rows are still actively draining, even when the current batch has already been claimed out of pending storage
- closed the manual replay-start loophole by requiring `queueReplay()` before `claimReplayBatch()` can begin a drain cycle, making replay start policy explicit instead of allowing silent idle-state claims
- added a dedicated Phase 3 clamping contract covering active replay live-flow gating, buffered ingress during drain, and clean return to normal routing after replay completion

## v0.2.9

- added a deterministic Phase 2 `10-minute` smoke contract that walks one runtime through healthy ingress, outage buffering, replay confirmation gating, retry backoff, and final backlog drain without relying on real elapsed time
- added `npm run test:phase2:smoke10m` and folded it into the sequential Phase 2 validation suite as the fastest end-to-end confidence check for the current runtime
- aligned the README test story around the new simulated operational smoke path so Phase 2 now has a compact final verification loop before Phase 3 work begins

## v0.2.8

- hardened stale-claim recovery so `pruneReservoir()` now reconciles active replay controller state after reclaiming interrupted `replaying` rows back to pending storage
- made replay-controller state self-heal when reclaimed or pruned rows no longer match the active in-memory claim, including reset-to-idle when an interrupted claim fully ages out to dead-letter
- extended the Phase 2 replay contract to validate interruption-style stale-claim recovery, confirmation-gated re-entry after reclaim, and controller cleanup after reclaimed rows expire

## v0.2.7

- made `runtime.releaseReplayBatch()` reconcile in-memory replay state with released SQLite rows so partial releases keep the remaining claim active instead of leaving stale `activeRowIds`
- made full active-batch release re-queue replay cleanly and immediately re-evaluate readiness so replay returns to `queued` or `waiting_confirmation` instead of staying in a mismatched active state
- extended the Phase 2 replay contract to validate partial release shrinkage, full release re-queueing, and confirmation-gated replay restart after a released batch

## v0.2.6

- added a dedicated deterministic wall-clock contract covering the `rollingBufferWindowMs`, `fullOutageMaxWindowMs`, and `retryBackoffMs` boundaries without relying on real elapsed time
- extended the Phase 2 validation suite so time-based routing, pruning, and replay-backoff behavior are asserted directly through injected `now()` control

## v0.2.5

- made `runtime.resetReplay()` release actively claimed replay rows back to pending storage so reset is a true operational reset instead of only clearing the in-memory replay snapshot
- extended the Phase 2 replay contract to validate active replay reset behavior directly
- documented that Phase 1 and Phase 2 validation suites should be run sequentially because they share the same `./.build` output directory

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
- documented the package as a domain-agnostic, zero-dependency ingress recovery proxy during the initial runtime API design pass
