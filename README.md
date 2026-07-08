# sqlite-recovery-envelope

An in-process, health-aware resilience envelope and local SQLite buffer for fragile downstream microservices and streaming pipelines.

```text
               ┌──────────────────────────────┐
               │   sqlite-recovery-envelope   │
               │                              │
 Ingress ─────►│   ┌────────┐    ┌────────┐   │─────► Target Pipeline
  Stream       │   │ Ingress│    │ Gated  │   │        (Fragile Service)
               │   │ Router │    │ Replay │   │
               └───┴───┬────┴────┴────▲───┴───┘
                       │              │
                       ▼              │
                 ┌────────────────────┴┐
                 │ Local SQLite Buffer │
                 │  (Zero-Dependency)  │
                 └─────────────────────┘

```

`sqlite-recovery-envelope` sits directly on your application's ingress boundary. It monitors the real-time availability of your downstream services via a simple heartbeat mechanism, dynamically adjusts its routing posture, and safeguards your data using an embedded, local SQLite database when targets are offline or degraded.

Unlike heavy, distributed message brokers (e.g., Kafka, RabbitMQ) that require external infrastructure, or native in-memory retry loops that choke your process under sustained load, this library acts as a lightweight, **active architectural shield** that compiles down into a zero-dependency footprint.

## Core Features

* **Zero-Dependency Core:** Uses native Node.js `node:sqlite`—no external database servers, container dependencies, or network hops required.
* **Active Traffic Gating:** Dynamically flips between pass-through streaming, local buffering, and backpressure protection based on real-time dependency heartbeats.
* **Gated Recovery Control:** Protects recovered targets from catastrophic reconnect bursts by maintaining a live-flow clamp until the local backlog is systematically drained.
* **Fail-Fast Safety:** Features strict control-layer separation—preventing manual replay commands and high-level adapter orchestrators from causing stream collisions.
* **Automatic Housekeeping:** Enforces strict prune-driven retention thresholds in indexed SQLite batches to keep disk utilization constrained during deep outages.

## Install

```bash
npm install sqlite-recovery-envelope

```

*Requires Node.js `>= 22.13.0` for built-in, native SQLite engine support.*

## Quick Start (High-Level Adapter)

For most applications, the `TransportRecoveryAdapter` provides an automated wrapper that intercepts your streaming flow, manages delivery hooks, and orchestrates background replay pumping.

```ts
import { TransportRecoveryAdapter } from "sqlite-recovery-envelope";

const shield = new TransportRecoveryAdapter(
  {
    // The main execution hook invoked for both live events and backlog recovery
    async deliver(event) {
      await fetch("https://internal-fragile-api/v1/events", {
        method: "POST",
        body: JSON.stringify(event.payload),
        headers: { "Content-Type": "application/json" }
      });
    },
    // Optional hook executed whenever data is forced to disk
    async onBuffered(event, decision) {
      console.warn(`Downstream unavailable. Event ${event.id} secured in local reservoir.`);
    }
  },
  {
    monitoredServices: ["database-stream", "analytics-api"],
    reservoir: {
      databasePath: "./.recovery-reservoir/storage.sqlite",
      rollingBufferWindowMs: "4h",  // Standard rolling buffer window
      fullOutageMaxWindowMs: "6h"   // Hard retention cutoff ceiling
    }
  }
);

// Feed downstream heartbeats into the shield from health checks or polling cronjobs
shield.observeHeartbeat("database-stream");
shield.observeHeartbeat("analytics-api");

// Ingest incoming data safely at your application gateway
await shield.ingest({
  id: "evt_10024A",
  timestamp: BigInt(Date.now()),
  payload: { userId: "usr_99X", action: "checkout_completed" }
});

```

## Low-Level Orchestration (Manual Runtime)

If you prefer to manually control routing decisions, handle persistence commits, and pump replay blocks through custom worker loops, interact with the runtime directly:

```ts
import { createEnvelopeRuntime } from "sqlite-recovery-envelope";

const runtime = createEnvelopeRuntime({
  monitoredServices: ["payment-gateway"],
  reservoir: { databasePath: "./.recovery-reservoir/storage.sqlite" }
});

// Check the real-time routing decision based on active service health
const { rowId, decision } = runtime.inspectIngress({
  id: "evt_10024B",
  timestamp: BigInt(Date.now()),
  payload: { amount: 500, currency: "USD" }
});

if (decision.action === "accept" && decision.routingMode === "normal") {
  // Safe to stream downstream immediately
  await sendToPaymentGateway();
  await runtime.acknowledgeDelivery([rowId]);
} else if (decision.action === "buffer_only") {
  // Target is offline; event is safely locked in local SQLite storage
}

```

## State Machine & Posture Mapping

The envelope continuously balances system load and ingestion contracts by dynamically pivoting between five universal postures:

| Operational Mode | Pipeline Condition | Ingress Behavior | HTTP Boundary Status |
| --- | --- | --- | --- |
| **`normal`** | Dependencies are active. | Direct pass-through delivery. | `202 Accepted` |
| **`degraded_bypass`** | Non-critical service down. | Alternate path or throttled delivery. | `202 Accepted` |
| **`buffer_only`** | Downstream target offline. | Ingress accepted and safely written to disk. | `202 Accepted` |
| **`gated_replay`** | Target service recovered. | Backlog drains; live traffic stays clamped. | `202 Accepted` |
| **`protective_stop`** | Storage ceiling reached/choked. | Admission refused to shield local host. | `503 Service Unavailable` |

## Retention & Storage Realities

The `sqlite-recovery-envelope` operates under an **expiry-driven retention** design rather than an aggressive, immediate ingestion rejection profile at boundary limits.

* Reaching the maximum outage cutoff (e.g., `6h`) does not cause the system to throw hard rejection errors against new incoming traffic instantly.
* Instead, the envelope continues to accept and buffer critical ingress while signaling state changes to upstream gateways.
* Older unacknowledged records smoothly cycle out through index-optimized background database sweeps (`reservoir.pruneBatchSize`), transitioning stale entries into a deterministic `dead_letter` state.

## Safety Invariants

To eliminate the silent race conditions, state drift, and edge cases common to complex distributed pipelines, the architecture strictly enforces the following technical boundaries:

1. **Mutually Exclusive Control Ownership:** A runtime instance cannot have mixed operational governors. If a high-level `TransportRecoveryAdapter` is actively managing delivery, any attempt to call direct manual replay hooks via the underlying `EnvelopeRuntime` will fail fast and throw a typed `ReplayOwnershipError`.
2. **Stale-Claim Recovery Engine:** If a background worker node or processing thread crashes or drops offline mid-drain while handling an allocated block of replaying records, the core engine automatically executes a sweep to reclaim abandoned tracking lines. This stops events from becoming permanently trapped in a phantom `replaying` state.

## Configuration Guide

The package can be fully booted with a `recovery.config.json` file, environment strings, or inline parameters. A complete configuration signature looks like this:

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

## License

MIT