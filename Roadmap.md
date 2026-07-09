# Roadmap: `sqlite-recovery-envelope`

This document outlines the strategic milestones and execution phases for developing `sqlite-recovery-envelope` as a generic, zero-dependency, in-process monitor core and recovery envelope.

Current baseline:

* [x] Initial TypeScript package scaffold exists under `src/`
* [x] Native SQLite bootstrap is anchored on `node:sqlite`
* [x] Package engine requirement is Node.js `>= 22.13.0`
* [x] Phase 1 foundation work is complete for storage, config/bootstrap, and baseline validation
* [ ] High-level adapter ergonomics and fuller operator visibility are not phase-complete yet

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

Phase 4 is not started in a release-quality sense. The current adapter surface is still a developer scaffold, and this phase is where the package becomes comfortable to drop behind a real API, webhook, job, or queue boundary.

* [ ] **Boundary-Friendly Adapter Contract:** Stabilize the generic adapter contract so applications can wrap the core runtime cleanly behind HTTP handlers, webhook consumers, background workers, and queue processors without leaking topology-specific assumptions into the package.
* [ ] **HTTP/Ingress Ergonomics:** Provide a clear boundary-integration story for `accept`, `buffer_only`, and `pause` outcomes so outer applications can translate envelope decisions into API-facing behavior without each consumer reinventing the same wrapper shape.
* [ ] **Production-Ready Generic Adapter:** Turn the current adapter scaffold into a more complete wrapper with safe replay orchestration, healthier lifecycle semantics, and release-quality integration guidance.
* [ ] **Rigid Control-Layer Segregation:** Preserve and validate typed `ReplayOwnershipError` boundaries so adapter-managed replay and manual runtime replay remain clearly separated as the public integration surface matures.

---

## Phase 5: Operator Visibility & Ecosystem Tooling (Target: v0.5.0)

Provide operators with absolute clarity over the real-time operational state of the monitor envelope.

Phase 5 remains future work. The current inspection/export surfaces are scaffolds, not the finished operator story.

* [ ] **Derived Operator Snapshots:** Turn the current `.getInspectedSnapshot()` scaffold into a fuller operator-facing summary with validated semantics.
* [ ] **Decoupled Subpath Exports Architecture:** Confirm and harden the subpath export layout as part of the package's semver-safe public surface.
* [ ] **Reference "Keep Watch" Adapter:** Publish one specialized adapter that demonstrates how a domain-specific monitor can sit on top of the generic runtime without leaking its topology back into the core package.
