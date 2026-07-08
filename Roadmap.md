# Roadmap: `sqlite-recovery-envelope`

This document outlines the strategic milestones and execution phases for developing `sqlite-recovery-envelope` as a generic, zero-dependency, in-process monitor core and recovery envelope.

Current baseline:

* [x] Initial TypeScript package scaffold exists under `src/`
* [x] Native SQLite bootstrap is anchored on `node:sqlite`
* [x] Package engine requirement is Node.js `>= 22.13.0`
* [x] Phase 1 foundation work is complete for storage, config/bootstrap, and baseline validation
* [ ] Later runtime semantics, replay hardening, and operator polish are not phase-complete yet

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

Phase 2 has only placeholder scaffolding today. It should not be treated as complete implementation work yet.

* [ ] **Abstract Health Telemetry Trackers:** Replace the current placeholder health surface with a production-grade tracker for arbitrary, user-configured dependency names.
* [ ] **Dynamic Ingress Evaluator:** Turn the current `inspectIngress()` scaffold into a stable state-machine decision engine.
* [ ] **Posture Transition Logic:** Implement and validate the automated boundary state machine across five universal postures:
* `normal` (Healthy pass-through)
* `degraded_bypass` (Throttled/alternate pathing)
* `buffer_only` (Downstream down; local containment)
* `gated_replay` (Downstream recovered; executing controlled backlog drain)
* `protective_stop` (Storage constraints breached; shedding boundary load)



---

## Phase 3: Gated Replay & Fault Isolation (Target: v0.3.0)

Build the automated recovery engine designed to pump local backlog safely without destabilizing newly recovered downstream dependencies.

Phase 3 is still future work. Current replay code is only enough to support Phase 1 scaffolding and should not be treated as operationally complete.

* [ ] **Live-Flow Recovery Clamping:** Implement a strict boundary gate that locks live streaming pass-through during active replay cycles, ensuring chronological safety during a recovery pump.
* [ ] **Policy-Driven Pre-Replay Gates:** Enforce a heartbeat confirmation door that holds the recovery replay until a target service sustains a configurable number of continuous healthy signals.
* [ ] **Stale-Claim Garbage Collection:** Harden the reclaim routine for rows stuck in `replaying` after worker interruption or crash.
* [ ] **Exponential Backoff Replay Loops:** Turn retry-backoff placeholders into a validated replay retry loop for unstable recoveries.

---

## Phase 4: High-Level Interface Adapters (Target: v0.4.0)

Wrap the lower-level runtime in user-friendly adapters that can plug into multiple integration points.

Phase 4 is not started in a release-quality sense. The current adapter surface is a developer scaffold only.

* [ ] **Generic Delivery Adapter Interface:** Stabilize the adapter contract so integration-specific handlers reduce to a small generic delivery and buffering surface.
* [ ] **First High-Level Adapter:** Turn the current adapter scaffold into a production-ready wrapper with safe replay orchestration.
* [ ] **Rigid Control-Layer Segregation:** Preserve and validate typed `ReplayOwnershipError` boundaries as the adapter lifecycle becomes real.

---

## Phase 5: Operator Visibility & Ecosystem Tooling (Target: v0.5.0)

Provide operators with absolute clarity over the real-time operational state of the monitor envelope.

Phase 5 remains future work. The current inspection/export surfaces are scaffolds, not the finished operator story.

* [ ] **Derived Operator Snapshots:** Turn the current `.getInspectedSnapshot()` scaffold into a fuller operator-facing summary with validated semantics.
* [ ] **Decoupled Subpath Exports Architecture:** Confirm and harden the subpath export layout as part of the package's semver-safe public surface.
* [ ] **Reference "Keep Watch" Adapter:** Publish one specialized adapter that demonstrates how a domain-specific monitor can sit on top of the generic runtime without leaking its topology back into the core package.
