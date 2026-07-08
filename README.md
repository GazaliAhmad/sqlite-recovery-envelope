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

The repository is currently at **v0.1.1**, with **Phase 1 complete** for the storage/bootstrap foundation.

That means the package now has a real Node.js `>= 22.13.0` TypeScript scaffold, a native `node:sqlite` storage baseline, config/bootstrap helpers, startup validation, and Phase 1 contract checks. The deeper routing, replay, adapter, and operator semantics are still under active development rather than release-complete.

Phase 1 validation commands:

```bash
npm run check
npm run test:phase1
```

## Core Features

* **Generic Monitor Core:** Tracks arbitrary named dependencies instead of hard-coding a single topology.
* **Zero-Dependency Storage Core:** Uses native Node.js `node:sqlite` with no external database service.
* **Policy-Driven Routing:** Flips between pass-through, degraded handling, buffering, and protective pause based on real-time health signals.
* **Downstream Safety Gating:** Keeps live flow gated when required so backlog recovery does not stampede a freshly recovered downstream.
* **Fail-Fast Safety:** Prevents manual replay control and adapter-managed replay from colliding on the same runtime.
* **Automatic Housekeeping:** Prunes old buffered rows in bounded batches to keep disk usage constrained during longer outages.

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

## Retention & Storage Realities

The `sqlite-recovery-envelope` uses an **expiry-driven retention** model rather than immediately hard-rejecting every new item once an outage ceiling is crossed.

* Reaching the maximum outage cutoff does not automatically imply instant hard rejection.
* The runtime can continue to accept and buffer ingress while surfacing backpressure posture to the caller.
* Older unacknowledged rows age out through bounded background pruning and move into a deterministic `dead_letter` state.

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

## License

MIT
