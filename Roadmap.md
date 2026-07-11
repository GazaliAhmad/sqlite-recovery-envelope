# Roadmap: `sqlite-recovery-envelope`

This document tracks completed milestones and upcoming phases for developing `sqlite-recovery-envelope` as a generic, zero-dependency, in-process monitor core and recovery envelope.

Current baseline:

* [x] Initial TypeScript package scaffold exists under `src/`
* [x] Native SQLite bootstrap is anchored on `node:sqlite`
* [x] Package engine requirement is Node.js `>= 22.13.0`
* [x] Phase 1 foundation work is complete for storage, config/bootstrap, and baseline validation
* [x] Phase 4 adapter ergonomics are now in place for boundary-facing integration
* [x] Phase 5 operator visibility and ecosystem tooling are complete in v0.5.7

---

## Phase 1: Core Storage & Reservoir Primitives (Target: v0.1.0)

Establish the embedded persistence foundation using native Node.js storage, independent of any specific broker or pipeline stack.

* [x] **Native SQLite Engine Integration:** Baseline connector scaffold now uses `node:sqlite` with WAL mode and a host-local database path.
* [x] **Schema Bootstrapping:** Initial indexed ingress reservoir schema is scaffolded for event persistence and replay-state tracking.
* [x] **High-Throughput Batch Pruning:** First bounded prune path exists through configurable `pruneBatchSize`; production-grade tuning and validation remain.
* [x] **Monotonic Timing Baseline:** Default runtime clock scaffold is monotonic-backed to avoid backward time shifts during process lifetime.
* [x] **Phase 1 Hardening:** Schema semantics, startup validation, config/bootstrap flow, and retention behavior now meet the current Phase 1 foundation bar.

---

## Phase 2: Dynamic State Machine & Ingress Routing (Target: v0.2.0)

Develop the core logical state machine so the envelope can pivot routing posture based on arbitrary dependency telemetry.

Phase 2 is complete. The health/routing layer, replay readiness gates, reclaim semantics, and deterministic validation coverage are now in place.

* [x] **Abstract Health Telemetry Trackers:** Heartbeat-driven health transitions and explicit manual service-state overrides now exist for arbitrary dependency names, with healthy-heartbeat confirmation tracking now part of the core runtime behavior.
* [x] **Dynamic Ingress Evaluator:** `inspectIngress()` now returns richer routing assessments and reason codes, including threshold-driven protective-stop posture and replay-gating semantics.
* [x] **Posture Transition Logic:** The core transition path is now validated across all five universal postures:
* `normal` (Healthy pass-through)
* `degraded_bypass` (Throttled/alternate pathing)
* `buffer_only` (Downstream down; local containment)
* `gated_replay` (Downstream recovered; executing controlled backlog drain)
* `protective_stop` (Storage constraints breached; shedding boundary load)

* [x] **Replay Readiness Gates:** Replay now waits for configured healthy-heartbeat confirmation before draining backlog, supports retry backoff and stale-claim recovery, and is covered by deterministic replay, wall-clock, and ten-minute smoke contracts.



---

## Phase 3: Gated Replay & Fault Isolation (Target: v0.3.0)

Build the automated recovery engine designed to pump local backlog safely without destabilizing newly recovered downstream dependencies.

Phase 3 is complete. The replay engine now has strict live-flow clamping, explicit replay queueing, healthy-stabilization gates, bounded exponential retry backoff, terminal replay failure semantics, stale-claim recovery, and adapter-owned replay restart coverage.

* [x] **Live-Flow Recovery Clamping:** Active replay keeps ingress clamped even when the current drain batch has already been claimed out of pending storage, preventing fresh live flow from bypassing backlog drain during the final active replay window.
* [x] **Policy-Driven Pre-Replay Gates:** Replay start requires an explicit queue step, heartbeat confirmation gates recovery start, and `replay.recoveryStabilizationMs` can require a continuously healthy stabilization window before replay begins.
* [x] **Stale-Claim Garbage Collection:** Reclaim/reset semantics re-synchronize controller state after interruption-style storage recovery and preserve coherent replay posture after reclaimed rows move back to pending storage.
* [x] **Exponential Backoff Replay Loops:** Replay retry backoff is a validated bounded exponential policy with observable retry counts, terminal retry ceilings, and explicit operator restart semantics for adapter-owned replay control.

---

## Phase 4: High-Level Interface Adapters (Target: v0.4.0)

Wrap the lower-level runtime in user-friendly adapters that can plug into multiple integration points.

Phase 4 is complete. The adapter surface now provides structured boundary-facing ingress results, top-level HTTP/status and routing metadata, preferred accepted-work handles, typed replay ownership boundaries, lifecycle safety after shutdown, and concrete integration guidance for API, webhook, and worker-style boundaries.

* [x] **Boundary-Friendly Adapter Contract:** `DeliveryAdapterOptions` now acts as a stable single adapter contract, with structured boundary results threaded back into adapter hooks so callers can integrate without leaking transport-specific assumptions into the package.
* [x] **HTTP/Ingress Ergonomics:** `ingest()` now returns explicit `delivered`, `buffered`, and `paused` outcomes with top-level `statusCode`, `handle`, routing metadata, and human-readable reason fields so outer boundaries can map directly to HTTP or worker responses.
* [x] **Production-Ready Generic Adapter:** The adapter now has safer replay orchestration, explicit paused handling, post-close lifecycle guards, a dedicated Phase 4 validation entrypoint, and concrete integration guidance for HTTP handlers, webhook receivers, and worker/queue consumers.
* [x] **Rigid Control-Layer Segregation:** Typed `ReplayOwnershipError` boundaries remain enforced between adapter-owned replay and manual runtime replay, and the public adapter surface now preserves that separation while maturing around it.

---

## Phase 5: Operator Visibility & Ecosystem Tooling (Complete: v0.5.7)

Provide operators with absolute clarity over the real-time operational state of the monitor envelope.

Phase 5 is complete. The package now has a versioned operator snapshot, indexed and benchmarked state synthesis, packed-artifact subpath validation, explicit operator-action semantics, and a reference domain adapter built without introducing topology into the generic core.

* [x] **Versioned Operator Snapshot Contract:** `InspectedEnvelopeSnapshot` now provides a versioned, JSON-safe operator schema with observation time, overall status, ingress posture, affected-service context, structured backlog/replay views, and an explicit recommended action while preserving the earlier flattened fields for compatibility.
* [x] **Backlog, Replay, and Storage Visibility:** Operator snapshots now expose validated pending, replaying, and dead-letter counts; null-safe oldest-pending age; replay retry/error state; live-flow gating; and raw storage-pressure proximity through configured limit, remaining capacity, utilization ratio, numeric boundary state, and active protective-stop posture. An empty reservoir preserves `oldestPendingAgeMs: null`, and an unconfigured storage limit remains explicitly `null` rather than implying capacity.
* [x] **Snapshot Query Safety:** Each operator snapshot now uses one reservoir-statistics read without per-state query round trips, and state aggregation uses the covering `(replay_state, monitor_ingest_at_ms)` index under an `EXPLAIN QUERY PLAN` contract. A deterministic 25,000-row benchmark exercises the real runtime path and reports median, p95, and maximum latency for environment-specific regression comparison without making universal performance claims.
* [x] **Stable Inspection Semantics:** Routing modes, retry and terminal replay failures, protective stop, and recovery transitions now map deterministically into operator status, attention, summaries, and recommended actions. `monitor_buffer_capacity` is documented as contained downstream failure with accepted/persisted `202` ingress, while `relieve_storage_pressure` is protective stop with non-persisted `503` ingress requiring operator intervention.
* [x] **Decoupled Subpath Export Hardening:** The existing root, `./adapter`, `./config`, `./health`, `./inspect`, `./replay`, `./routing`, `./runtime`, `./storage`, `./types`, and package-manifest entry points are now documented and protected by an offline packed-tarball contract that installs the actual npm artifact into a clean ESM consumer, verifies every runtime target, and compiles against every declaration surface.
* [x] **Reference "Keep Watch" Adapter:** The published `./keep-watch` composition translates domain target observations into generic health signals, consumes the stable inspection contract as an `ok`/`watch`/`alert` view, delegates ingress and replay to the boundary adapter, and demonstrates specialization without leaking target topology into the core package.
* [x] **Phase 5 Operator Contract:** A dedicated Phase 5 validation entrypoint and operator documentation now cover healthy, degraded, buffered, recovering, retry-wait, replay-failed, storage-pressure, and protective-stop snapshots, including empty-reservoir null preservation, a real `0n` timestamp, non-negative age clamping, one-read backlog synthesis, query-plan expectations, and the `202` versus `503` recommended-action boundaries.

---

## Phase 6: Persistence Lifecycle & Schema Compatibility (Target: v0.6.0)

Turn the SQLite reservoir format into an explicit compatibility contract that can evolve safely across package upgrades.

* [ ] **Schema Versioning:** Record and expose the reservoir schema version instead of relying only on idempotent table creation.
* [ ] **Forward Migration Framework:** Implement deterministic, transactional migrations with clear behavior for older, newer, incomplete, and incompatible schemas.
* [ ] **Restart and Upgrade Recovery:** Validate pending, replaying, delivered, and dead-letter state across normal restarts, interrupted shutdowns, and supported package upgrades.
* [ ] **Retention and Database Growth Policy:** Define tested policies for dead-letter retention, hard deletion, bounded cleanup, WAL maintenance, and long-running database growth.
* [ ] **Operational Storage Procedures:** Document backup, restore, relocation, migration failure recovery, and the single-host filesystem assumptions required by the reservoir.

---

## Phase 7: Failure, Concurrency & Soak Hardening (Target: v0.7.0)

Prove that the envelope remains deterministic under sustained load and realistic host, storage, process, and downstream failure conditions.

* [ ] **Crash-Point Validation:** Exercise termination and restart during append, direct delivery, replay claim, acknowledgement, retry, reset, and pruning boundaries.
* [ ] **SQLite Failure Matrix:** Validate busy/locked databases, disk-full behavior, read-only paths, WAL failures, corrupt or incompatible files, and actionable startup/runtime errors.
* [ ] **Concurrent Runtime Pressure:** Stress concurrent ingress, health updates, replay, inspection, pruning, and shutdown while preserving documented ownership and ordering guarantees.
* [ ] **Payload Boundary Semantics:** Document and validate serialization failures, unsupported payload values, size expectations, and the package's responsibility boundary for sensitive data.
* [ ] **Long-Duration Soak Contracts:** Establish bounded memory, file-descriptor, retry, and database-growth expectations under healthy flow, extended outage, and repeated recovery cycles.

---

## Phase 8: Public API Stabilization (Target: v0.8.0)

Converge the package surface before the `1.0.0` compatibility promise begins.

* [ ] **Public Surface Audit:** Review every root export, subpath, adapter result, callback, configuration field, snapshot type, reason code, and error class for long-term necessity and naming consistency.
* [ ] **Compatibility Policy:** Define what semantic versioning means for TypeScript types, subpath exports, configuration defaults, reason codes, operator snapshots, and the SQLite schema.
* [ ] **Deprecation Path:** Mark transitional or redundant fields, provide supported replacements, and test the deprecation window before removal or stabilization.
* [ ] **Supported Platform Matrix:** Declare and continuously test supported Node.js releases and operating systems using the same package artifact consumers install.
* [ ] **API Freeze Candidate:** Stop adding avoidable surface area and require explicit compatibility review for subsequent public-contract changes.

---

## Phase 9: Release Candidate & Reference Operations (Target: v0.9.0)

Validate the frozen package as an external consumer would install, deploy, observe, upgrade, and recover it.

* [ ] **Packed-Package Consumer Suite:** Install the generated npm tarball into clean ESM TypeScript consumers and validate every documented entry point without relying on repository source files.
* [ ] **Reference Service:** Run a complete example service through healthy delivery, degradation, outage buffering, protective stop, recovery gating, replay, restart, and upgrade scenarios.
* [ ] **Performance Baselines:** Publish repeatable ingress, replay, pruning, startup, and snapshot benchmarks plus clearly stated operating limits rather than universal throughput claims.
* [ ] **Production Documentation:** Complete the API reference, integration guide, operator runbook, storage migration guide, troubleshooting guide, and release-upgrade checklist.
* [ ] **Release-Candidate Burn-In:** Limit scope expansion while resolving correctness, compatibility, data-safety, and operational defects discovered during external-style validation.

---

## Version 1.0: Stable Recovery Envelope Contract (Target: v1.0.0)

Publish `1.0.0` only after the public API, operator model, persistence format, and recovery behavior are mature enough to support without planned breaking redesigns.

* [ ] **Phase Completion:** Phases 5 through 9 are complete, with their contract suites running in CI and against the packed npm artifact where applicable.
* [ ] **Stable Public API:** No known adapter, configuration, snapshot, subpath, reason-code, or error-model redesign remains pending.
* [ ] **Stable Persistence Contract:** Schema versioning, supported migrations, crash/restart recovery, retention, and database-growth behavior are documented and validated.
* [ ] **Operational Confidence:** The reference integration passes failure, recovery, upgrade, and soak scenarios across the supported platform matrix.
* [ ] **Release Readiness:** Documentation and migration guidance are complete, npm provenance publishing is verified, and no unresolved critical correctness or data-loss issue remains.
