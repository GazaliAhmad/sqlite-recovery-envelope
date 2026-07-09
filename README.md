# sqlite-recovery-envelope

An in-process, health-aware active architectural shield and local SQLite recovery envelope for fragile downstream systems.

```text
               ┌──────────────────────────────┐
               │   sqlite-recovery-envelope   │
               │                              │
 Ingress ─────►│   ┌────────┐    ┌────────┐   │─────► Target Handler
  / Jobs /     │   │ Ingress│    │ Gated  │   │        / API / Queue /
  Webhooks     │   │ Router │    │ Replay │   │        Workflow
               └───┴───┬────┴────┴────▲───┴───┘
                       │              │
                       ▼              │
                 ┌────────────────────┴┐
                 │ Local SQLite Buffer │
                 │  (Zero-Dependency)  │
                 └─────────────────────┘

```

`sqlite-recovery-envelope` sits directly on an ingress or handoff boundary. It transparently intercepts application work, watches one or more downstream dependencies, decides whether work should pass through, buffer locally, or pause, and preserves accepted work in an embedded SQLite reservoir when immediate delivery is unsafe.

Unlike heavy brokers that require external infrastructure, or in-memory retry loops that fall apart during sustained outages, this library acts as a lightweight, pluggable **active architectural shield** with a zero-dependency storage core.

## Current Status

The repository is currently at **v0.2.9**, with **Phase 1 complete** and the Phase 2 runtime layer nearing close-out.

That means the package now has a real Node.js `>= 22.13.0` TypeScript scaffold, a native `node:sqlite` storage baseline, config/bootstrap helpers, startup validation, Phase 1 contract checks, and meaningful Phase 2 routing/health/replay-gating work. Replay, adapter lifecycle, and operator semantics are still under active development rather than release-complete.

Phase 1 validation commands:

```bash
npm run check
npm run test:phase1
npm run test:phase2
```

Fastest operational smoke check:

```bash
npm run test:phase2:smoke10m
```

That smoke contract simulates ten minutes of runtime behavior in a few seconds and walks through healthy ingress, outage buffering, replay confirmation, retry backoff, and clean recovery drain.

Run `npm run test:phase1` and `npm run test:phase2` sequentially, not in parallel. Both suites rebuild into the shared `./.build` output directory, so parallel execution can produce transient build/output contention.

## Core Features

* **Generic Monitor Core:** Tracks arbitrary named dependencies instead of hard-coding a single topology.
* **Zero-Dependency Storage Core:** Uses native Node.js `node:sqlite` with no external database service.
* **Policy-Driven Routing:** Flips between pass-through, degraded handling, buffering, and protective pause based on real-time health signals with explicit routing assessments and reason codes.
* **Downstream Safety Gating:** Keeps live flow gated when required so backlog recovery does not stampede a freshly recovered downstream.
* **Fail-Fast Safety:** Prevents manual replay control and adapter-managed replay from colliding on the same runtime.
* **Automatic Housekeeping:** Prunes old buffered rows in bounded batches to keep disk usage constrained during longer outages.
* **Separated Internal Timing:** Uses a monotonic-backed internal runtime/storage clock while preserving event timestamps separately for payload timing.
* **Operator Replay Reset:** Lets callers return replay state to idle explicitly when a queued drain should be canceled or restarted later.
* **Replay Health Confirmation Gate:** Holds queued replay in `waiting_confirmation` until monitored services satisfy the configured healthy-heartbeat threshold.

## Install

```bash
npm install sqlite-recovery-envelope

```

*Requires Node.js `>= 22.13.0` for built-in, native SQLite engine support.*

## Integration Model

This package is intended to expose:

* a **generic runtime core** for topology-agnostic monitoring and recovery
* optional **high-level adapters** for HTTP ingress, queue consumers, pipelines, or specialized "keep watch" integrations

The generic runtime is the reusable foundation. Adapters should be thin wrappers around it.

## Deployment Model

`sqlite-recovery-envelope` is meant to be deployed as an **embedded library inside the server process that owns the ingress boundary**.

That means:

* your API worker, webhook receiver, job runner, or queue consumer loads this package directly
* the same process decides whether to pass through, buffer locally, replay later, or pause
* the SQLite reservoir lives on the same host's local filesystem as that process

This repo is **generic in topology**, not generic in deployment shape.

So it should stay:

* **topology-agnostic:** callers choose the monitored service names, payload shape, and delivery hook
* **deployment-simple:** no separate broker, no standalone control plane, and no remote database requirement just to use the core envelope

Recommended server-style deployment looks like:

* config from inline parameters, `recovery.config.json`, or `SQLITE_RECOVERY_ENVELOPE_CONFIG`
* a host-local SQLite path such as `./.recovery-reservoir/storage.sqlite` during development
* a server-local writable path owned by the service account in production
* process supervision through your normal application runtime such as `systemd`, PM2, Docker, or another service manager

Avoid treating this package as:

* a separate central recovery service that other applications call over the network
* a required standalone daemon
* a substitute for validated local-disk requirements around SQLite durability and locking

## Quick Start (Pluggable Adapter Shape)

For most applications, a high-level adapter should wrap your delivery hook on top of the generic runtime.

In the current Phase 1 surface, live ingest is handled by the adapter directly, while replay pumping is still an explicit caller action through `.pumpReplay()`.

```ts
import { DeliveryRecoveryAdapter } from "sqlite-recovery-envelope";

const shield = new DeliveryRecoveryAdapter(
  {
    async deliver(item) {
      await fetch("https://internal-fragile-api/v1/work-items", {
        method: "POST",
        body: JSON.stringify(item.payload),
        headers: { "Content-Type": "application/json" }
      });
    },
    async onBuffered(item, decision, rowId) {
      console.warn(
        `Dependency unavailable. Item ${item.id} buffered as row ${rowId} (${decision.routingMode}).`,
      );
    }
  },
  {
    monitoredServices: ["primary-api", "analytics-sink"],
    reservoir: {
      databasePath: "./.recovery-reservoir/storage.sqlite",
      rollingBufferWindowMs: "4h",
      fullOutageMaxWindowMs: "6h"
    }
  }
);

shield.observeHeartbeat("primary-api");
shield.observeHeartbeat("analytics-sink");

await shield.ingest({
  id: "evt_10024A",
  timestamp: BigInt(Date.now()),
  payload: { userId: "usr_99X", action: "checkout_completed" }
});

// Replay is explicit in the current Phase 1 adapter surface
await shield.pumpReplay();

```

## Low-Level Orchestration (Generic Runtime)

If you want direct control over routing, persistence acknowledgements, and replay loops, use the runtime directly:

```ts
import { createEnvelopeRuntime } from "sqlite-recovery-envelope";

const runtime = createEnvelopeRuntime({
  monitoredServices: ["payment-gateway"],
  reservoir: { databasePath: "./.recovery-reservoir/storage.sqlite" }
});

const { rowId, decision } = runtime.inspectIngress({
  id: "evt_10024B",
  timestamp: BigInt(Date.now()),
  payload: { amount: 500, currency: "USD" }
});

if (decision.action === "accept" && decision.routingMode === "normal") {
  await sendToPaymentGateway();
  await runtime.acknowledgeDelivery([rowId]);
} else if (decision.action === "buffer_only") {
  // Delivery is unsafe right now; the item is already persisted locally
}

```

## Genericity Boundary

This repo is based on `C:\dev\causal-order-monitor`, but the goal here is different.

`@causal-order/monitor` is a concrete monitor for a specific pipeline topology.

`sqlite-recovery-envelope` should keep the same recovery discipline while generalizing:

* dependency names
* work-item shape
* routing vocabulary
* adapter model

The reusable core should be topology-agnostic. Domain-specific "keep watch" packages should sit on top.

## State Machine & Posture Mapping

The envelope continuously balances system load and ingress contracts by pivoting between five generic postures:

| Operational Mode | Pipeline Condition | Ingress Behavior | HTTP Boundary Status |
| --- | --- | --- | --- |
| **`normal`** | Dependencies are active. | Direct pass-through delivery. | `202 Accepted` |
| **`degraded_bypass`** | Some dependencies are unhealthy but a reduced path still exists. | Throttled or alternate delivery. | `202 Accepted` |
| **`buffer_only`** | Immediate downstream delivery is unsafe. | Ingress accepted and written to disk. | `202 Accepted` |
| **`gated_replay`** | Delivery path recovered and backlog is draining. | Live flow can remain clamped while replay finishes. | `202 Accepted` |
| **`protective_stop`** | SQLite reservoir limits are breached or local storage pressure is unsafe. | Admission refused to shield the host or dependency. | `503 Service Unavailable` |

Current Phase 2 progress:

* health transitions now drive `online`, `degraded`, and `offline` dependency states
* runtime routing decisions now expose reason codes, affected services, and aggregate health summaries
* deterministic Phase 2 routing validation now covers `normal`, `degraded_bypass`, `buffer_only`, `gated_replay`, and threshold-based `protective_stop`
* replay gating currently takes precedence over protective-stop admission while a replay gate is still active
* replay now honors `healthConfirmationHeartbeats` and waits in `waiting_confirmation` until monitored services are healthy enough to start draining backlog
* replay confirmation now depends on fresh recovery heartbeats after stale or overridden health periods instead of reusing old healthy counts
* replay failures now enter `retry_wait`, keep live flow gated during backoff, and still require fresh health confirmation before retry draining resumes
* replay-gated ingress now exposes distinct reason codes for waiting confirmation versus retry backoff instead of flattening every gated replay condition into one generic reason
* replay queuing is now a no-op when no backlog exists, avoiding misleading replay-gate state without pending work
* replay reset now releases actively claimed rows back to pending storage instead of only clearing controller state
* replay batch release now keeps active row tracking and replay readiness aligned when only part of an active claim is released or when the full active batch is handed back to pending storage
* stale replay claims reclaimed during housekeeping now resynchronize the in-memory replay session instead of leaving controller state stranded after interruption-style recovery
* a deterministic 10-minute operational smoke contract now exercises the main Phase 2 lifecycle end to end without requiring a real-time wait
* deterministic wall-clock contracts now validate `4h`, `6h`, and replay-backoff boundary behavior through injected `now()` control rather than real waiting

## Retention & Storage Realities

The `sqlite-recovery-envelope` uses an **expiry-driven retention** model rather than immediately hard-rejecting every new item once an outage ceiling is crossed.

* Reaching the maximum outage cutoff does not automatically imply instant hard rejection.
* The runtime can continue to accept and buffer ingress while surfacing backpressure posture to the caller.
* Older unacknowledged rows age out through bounded background pruning and move into a deterministic `dead_letter` state.

The current storage layer now also separates:

* event time carried on `event.timestamp`
* internal monitor-ingest/runtime time used for retention and replay bookkeeping

## Safety Invariants

To avoid silent races and replay drift, the architecture enforces these technical boundaries:

1. **Mutually Exclusive Control Ownership:** A runtime instance cannot have mixed replay governors. If a high-level adapter owns replay, manual replay commands on the same runtime must fail fast with a typed `ReplayOwnershipError`.
2. **Stale-Claim Recovery Engine:** If a background worker node or processing thread crashes or drops offline mid-drain while handling an allocated block of replaying records, the core engine automatically executes a sweep to reclaim abandoned tracking lines. This stops events from becoming permanently trapped in a phantom `replaying` state.

## Configuration Guide

The package can be booted from a `recovery.config.json` file, an environment-provided config path, or inline parameters.

Current exported helpers:

* `loadEnvelopeConfigFile()`
* `loadEnvelopeConfigFromEnvironment()`
* `createEnvelopeRuntimeFromFile()`
* `createEnvelopeRuntimeFromEnvironment()`

Current runtime replay helpers:

* `queueReplay()`
* `claimReplayBatch()`
* `acknowledgeReplayBatch()`
* `releaseReplayBatch()`
* `resetReplay()`

Current replay-start behavior:

* `queueReplay()` can move replay into `waiting_confirmation` when backlog exists but monitored services have not yet met the configured healthy-heartbeat threshold
* `claimReplayBatch()` returns no rows until that confirmation threshold is satisfied
* the adapter now queues replay before attempting a pump so the same gate semantics apply at both runtime and adapter level
* stale health periods and manual overrides reset healthy-heartbeat confirmation so recovery replay requires fresh observed heartbeats
* failed replay now enters `retry_wait`, releases the claimed batch back to pending, and blocks replay claims until backoff has elapsed and health has been reconfirmed
* releasing part of an active replay batch now shrinks `activeRowIds` in place, while releasing the full active claim re-queues backlog and re-applies replay readiness gates before draining can resume
* stale `replaying` rows reclaimed by housekeeping now move the runtime back into a coherent queued or confirmation-gated replay posture, and fully expired interrupted claims are cleared back to `idle`
* `npm run test:phase2:smoke10m` now provides a short deterministic end-to-end confidence pass over the main replay lifecycle

A complete generic configuration shape looks like this:

```json
{
  "monitoredServices": ["target-api-endpoint"],
  "reservoir": {
    "databasePath": "./.recovery-reservoir/storage.sqlite",
    "rollingBufferWindowMs": "4h",
    "fullOutageMaxWindowMs": "6h",
    "pruneIntervalMs": "60s",
    "pruneBatchSize": 1000
  },
  "replay": {
    "healthConfirmationHeartbeats": 3,
    "pauseLiveFlowDuringReplay": true,
    "retryBackoffMs": "5s"
  }
}

```

Example: boot from a file

```ts
import {
  createEnvelopeRuntimeFromFile,
  loadEnvelopeConfigFile,
} from "sqlite-recovery-envelope";

const config = loadEnvelopeConfigFile("./recovery.config.json");
const runtime = createEnvelopeRuntimeFromFile("./recovery.config.json");
```

Example: boot from environment

```ts
import {
  createEnvelopeRuntimeFromEnvironment,
  loadEnvelopeConfigFromEnvironment,
} from "sqlite-recovery-envelope";

process.env.SQLITE_RECOVERY_ENVELOPE_CONFIG = "./recovery.config.json";

const config = loadEnvelopeConfigFromEnvironment();
const runtime = createEnvelopeRuntimeFromEnvironment();
```

If you do not override `reservoir.databasePath`, the package creates `./.recovery-reservoir/storage.sqlite` on the host where the process runs.

On a server, prefer a host-local writable path owned by the service account. Avoid read-only mounts, synced workspace folders, and network filesystems unless you have explicitly validated them for SQLite locking and durability.

## License

MIT
