# Roadmap: `sqlite-recovery-envelope`

This document outlines the strategic milestones and execution phases for developing `sqlite-recovery-envelope` as a high-performance, zero-dependency, in-process active architectural shield.

---

## Phase 1: Core Storage & Reservoir Primitives (Target: v0.1.0)

Establish the underlying embedded persistence foundation using native Node.js storage, completely independent of external broker infrastructure.

* [ ] **Native SQLite Engine Integration:** Build the baseline database connector using `node:sqlite`, enforcing WAL (Write-Ahead Logging) mode for optimal concurrent reads/writes.
* [ ] **Schema Bootstrapping:** Define index-optimized database structures for incoming telemetry payloads, service heartbeats, and replay tracking rows.
* [ ] **High-Throughput Batch Pruning:** Implement the index-optimized retention routine using a configurable `pruneBatchSize` to safely transition expired or unacknowledged rows into a `dead_letter` state without blocking local host disk I/O.
* [ ] **Monotonic Timing Baseline:** Ensure all internal log sequences and payload ingest wrappers utilize monotonic-backed wall-clock timing to prevent backward time shifts on host systems.

---

## Phase 2: Dynamic State Machine & Ingress Routing (Target: v0.2.0)

Develop the core logical state machine to dynamically pivot routing postures at the ingress boundary based on downstream component telemetry.

* [ ] **Abstract Health Telemetry Trackers:** Create the heartbeat tracking system to observe real-time health data for arbitrary, user-configured service strings.
* [ ] **Dynamic Ingress Evaluator:** Implement the live `inspectIngress()` interface to instantly calculate whether incoming payloads should pass through, buffer to disk, or face immediate admission rejection.
* [ ] **Posture Transition Logic:** Code the automated boundary state machine handling transitions across five universal postures:
* `normal` (Healthy pass-through)
* `degraded_bypass` (Throttled/alternate pathing)
* `buffer_only` (Downstream down; local containment)
* `gated_replay` (Downstream recovered; executing controlled backlog drain)
* `protective_stop` (Storage constraints breached; shedding boundary load)



---

## Phase 3: Gated Replay & Fault Isolation (Target: v0.3.0)

Build the automated recovery engine designed to pump local backlog safely without destabilizing newly recovered downstream endpoints.

* [ ] **Live-Flow Recovery Clamping:** Implement a strict boundary gate that locks live streaming pass-through during active replay cycles, ensuring chronological causal ordering remains preserved during a recovery pump.
* [ ] **Policy-Driven Pre-Replay Gates:** Enforce a heartbeat confirmation door that holds the recovery replay until a target service sustains a configurable number of continuous healthy signals.
* [ ] **Stale-Claim Garbage Collection:** Build a background sweep routine that auto-reclaims records stuck in a phantom `replaying` state if an active processing worker thread crashes or experiences mid-drain execution dropouts.
* [ ] **Exponential Backoff Replay Loops:** Integrate localized retry backoffs directly into the replay pump to gracefully handle shaky, oscillating downstream connections.

---

## Phase 4: High-Level Interface Adapters (Target: v0.4.0)

Wrap the lower-level runtime in user-friendly, transparent proxies that plug directly into microservice ingress layers.

* [ ] **Universal Pipeline Delivery Interface:** Define a simplified `PipelineAdapterOptions` configuration signature, reducing complex pipeline handlers into a single abstract `deliver` promise hook.
* [ ] **`TransportRecoveryAdapter` Core:** Author the production-ready wrapper that exposes direct `.ingest()` and `.observeHeartbeat()` APIs to shield external network boundaries seamlessly.
* [ ] **Rigid Control-Layer Segregation:** Hard-code strict safety boundaries that instantly throw a typed `ReplayOwnershipError` if manual runtime calls try to interact with an active, adapter-governed lifecycle thread.

---

## Phase 5: Operator Visibility & Ecosystem Tooling (Target: v0.5.0)

Provide operators with absolute clarity over the real-time operational state of the ingress envelope.

* [ ] **Derived Operator Snapshots:** Expose a unified `.getInspectedSnapshot()` endpoint returning human-scannable metrics, including active operational status, exact live-gate status reasons, and backlog progress percentages.
* [ ] **Decoupled Subpath Exports Architecture:** Structure package entry points to leverage clean subpath target modules (e.g., `/health`, `/replay`, `/routing`), shrinking bundle overhead and safeguarding semver stability during future refactors.