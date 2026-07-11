import { mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";

import type { ResolvedEnvelopeConfig } from "./config.js";
import type {
  EnvelopeIngressDecision,
  IngressEvent,
  ReplayEntry,
  ReservoirStorageSettings,
  ReservoirStats,
} from "./types.js";

type ReplayState = "pending" | "replaying" | "delivered" | "dead_letter";
type ReservoirNow = () => bigint;

function normalizeDatabasePath(databasePath: string): string {
  return databasePath === ":memory:" ? databasePath : resolve(databasePath);
}

function createReservoirWallClockNow(): ReservoirNow {
  return () => BigInt(Date.now());
}

export class ReservoirStartupError extends Error {
  readonly databasePath: string;
  readonly resolvedPath: string;
  readonly cause: unknown;

  constructor(databasePath: string, cause: unknown) {
    const resolvedPath = normalizeDatabasePath(databasePath);
    const reason = cause instanceof Error ? cause.message : String(cause);
    super(
      `Failed to start SQLite reservoir at "${resolvedPath}". ` +
        `Ensure the path is on a writable local filesystem for this host process. ` +
        `Recommended examples are "./.recovery-reservoir/storage.sqlite" during development ` +
        `or a server-local path owned by the service account in production. ` +
        `Avoid read-only mounts, synced workspace folders, and unvalidated network filesystems. ` +
        `SQLite startup error: ${reason}`,
    );
    this.name = "ReservoirStartupError";
    this.databasePath = databasePath;
    this.resolvedPath = resolvedPath;
    this.cause = cause;
  }
}

function mapSynchronousMode(value: number): string {
  switch (value) {
    case 0:
      return "OFF";
    case 1:
      return "NORMAL";
    case 2:
      return "FULL";
    case 3:
      return "EXTRA";
    default:
      return String(value);
  }
}

function serializeEvent(event: IngressEvent): string {
  return JSON.stringify({
    ...event,
    timestamp: event.timestamp.toString(),
  });
}

function parseEvent(serialized: string): IngressEvent {
  const parsed = JSON.parse(serialized) as {
    id: string;
    timestamp: string;
    payload: unknown;
  };

  return {
    id: parsed.id,
    timestamp: BigInt(parsed.timestamp),
    payload: parsed.payload,
  };
}

export class SQLiteReservoir {
  readonly #db: DatabaseSync;
  readonly #config: ResolvedEnvelopeConfig;
  readonly #now: ReservoirNow;

  constructor(
    config: ResolvedEnvelopeConfig,
    now: ReservoirNow = createReservoirWallClockNow(),
  ) {
    this.#config = config;
    this.#now = now;
    try {
      if (config.reservoir.databasePath !== ":memory:") {
        mkdirSync(dirname(normalizeDatabasePath(config.reservoir.databasePath)), {
          recursive: true,
        });
      }
      this.#db = new DatabaseSync(config.reservoir.databasePath);
      this.#db.exec("PRAGMA journal_mode = WAL");
      this.#db.exec("PRAGMA synchronous = NORMAL");
      this.#assertStorageSettings();
      this.#bootstrap();
    } catch (error) {
      throw new ReservoirStartupError(config.reservoir.databasePath, error);
    }
  }

  appendIngressEvent(event: IngressEvent, decision: EnvelopeIngressDecision): number {
    const statement = this.#db.prepare(`
      INSERT INTO ingress_events (
        event_id,
        monitor_ingest_at_ms,
        event_timestamp_ms,
        payload_json,
        routing_mode,
        replay_state,
        created_at_ms,
        updated_at_ms
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `);

    const now = Number(this.#now());
    const replayState: ReplayState = "pending";
    const result = statement.run(
      event.id,
      now,
      Number(event.timestamp),
      serializeEvent(event),
      decision.routingMode,
      replayState,
      now,
      now,
    );

    return Number(result.lastInsertRowid);
  }

  markDelivered(rowIds: readonly number[]): number {
    const statement = this.#db.prepare(`
      UPDATE ingress_events
      SET replay_state = 'delivered',
          updated_at_ms = ?
      WHERE row_id = ?
    `);

    let updated = 0;
    const now = Number(this.#now());
    for (const rowId of rowIds) {
      const result = statement.run(now, rowId);
      updated += Number(result.changes);
    }

    return updated;
  }

  claimReplayBatch(limit: number): ReplayEntry[] {
    const rows = this.#db
      .prepare(`
        SELECT row_id, payload_json
        FROM ingress_events
        WHERE replay_state = 'pending'
        ORDER BY row_id ASC
        LIMIT ?
      `)
      .all(limit) as Array<{ row_id: number; payload_json: string }>;

    const update = this.#db.prepare(`
      UPDATE ingress_events
      SET replay_state = 'replaying',
          updated_at_ms = ?
      WHERE row_id = ?
    `);

    const now = Number(this.#now());
    for (const row of rows) {
      update.run(now, row.row_id);
    }

    return rows.map((row) => ({
      rowId: row.row_id,
      event: parseEvent(row.payload_json),
    }));
  }

  releaseReplayBatch(rowIds: readonly number[]): number {
    const statement = this.#db.prepare(`
      UPDATE ingress_events
      SET replay_state = 'pending',
          updated_at_ms = ?
      WHERE row_id = ?
    `);

    let updated = 0;
    const now = Number(this.#now());
    for (const rowId of rowIds) {
      updated += Number(statement.run(now, rowId).changes);
    }
    return updated;
  }

  getRowIdsByReplayState(
    rowIds: readonly number[],
    replayState: ReplayState,
  ): number[] {
    if (rowIds.length === 0) {
      return [];
    }

    const placeholders = rowIds.map(() => "?").join(", ");
    const rows = this.#db
      .prepare(`
        SELECT row_id
        FROM ingress_events
        WHERE replay_state = ?
          AND row_id IN (${placeholders})
        ORDER BY row_id ASC
      `)
      .all(replayState, ...rowIds) as Array<{ row_id: number }>;

    return rows.map((row) => row.row_id);
  }

  reclaimStaleReplayRows(retryBackoffMs: number): number {
    const now = Number(this.#now());
    const cutoff = now - retryBackoffMs;
    const result = this.#db
      .prepare(`
        UPDATE ingress_events
        SET replay_state = 'pending',
            updated_at_ms = ?
        WHERE replay_state = 'replaying'
          AND updated_at_ms <= ?
      `)
      .run(now, cutoff);

    return Number(result.changes);
  }

  pruneExpired(nowMs: number, fullOutageActive: boolean): number {
    const cutoff = nowMs -
      (fullOutageActive
        ? this.#config.reservoir.fullOutageMaxWindowMs
        : this.#config.reservoir.rollingBufferWindowMs);

    const rows = this.#db
      .prepare(`
        SELECT row_id
        FROM ingress_events
        WHERE replay_state IN ('pending', 'replaying')
          AND monitor_ingest_at_ms <= ?
        ORDER BY row_id ASC
        LIMIT ?
      `)
      .all(cutoff, this.#config.reservoir.pruneBatchSize) as Array<{ row_id: number }>;

    const update = this.#db.prepare(`
      UPDATE ingress_events
      SET replay_state = 'dead_letter',
          updated_at_ms = ?
      WHERE row_id = ?
    `);

    for (const row of rows) {
      update.run(nowMs, row.row_id);
    }

    return rows.length;
  }

  getStats(): ReservoirStats {
    const summary = this.#db
      .prepare(`
        WITH state_summary AS (
          SELECT
            replay_state,
            COUNT(*) AS row_count,
            MIN(monitor_ingest_at_ms) AS oldest_ingest
          FROM ingress_events INDEXED BY idx_ingress_events_replay_state_ingest
          GROUP BY replay_state
        )
        SELECT
          COALESCE(SUM(row_count), 0) AS total_rows,
          COALESCE(MAX(CASE WHEN replay_state = 'pending' THEN row_count END), 0) AS pending_rows,
          COALESCE(MAX(CASE WHEN replay_state = 'delivered' THEN row_count END), 0) AS delivered_rows,
          COALESCE(MAX(CASE WHEN replay_state = 'replaying' THEN row_count END), 0) AS replaying_rows,
          COALESCE(MAX(CASE WHEN replay_state = 'dead_letter' THEN row_count END), 0) AS dead_letter_rows,
          MIN(CASE WHEN replay_state = 'pending' THEN oldest_ingest END) AS oldest_pending
        FROM state_summary
      `)
      .get() as {
        total_rows: number;
        pending_rows: number | null;
        delivered_rows: number | null;
        replaying_rows: number | null;
        dead_letter_rows: number | null;
        oldest_pending: number | null;
      };

    return {
      totalRows: summary.total_rows,
      totalPendingRows: summary.pending_rows ?? 0,
      totalDeliveredRows: summary.delivered_rows ?? 0,
      totalReplayingRows: summary.replaying_rows ?? 0,
      totalDeadLetterRows: summary.dead_letter_rows ?? 0,
      oldestPendingTimestamp:
        summary.oldest_pending === null ? null : BigInt(summary.oldest_pending),
    };
  }

  getStorageSettings(): ReservoirStorageSettings {
    const journalModeRow = this.#db
      .prepare("PRAGMA journal_mode")
      .get() as { journal_mode: string };
    const synchronousRow = this.#db
      .prepare("PRAGMA synchronous")
      .get() as { synchronous: number };

    return {
      journalMode: journalModeRow.journal_mode,
      synchronous: mapSynchronousMode(synchronousRow.synchronous),
    };
  }

  close(): void {
    this.#db.close();
  }

  #bootstrap(): void {
    this.#db.exec(`
      CREATE TABLE IF NOT EXISTS ingress_events (
        row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id TEXT NOT NULL,
        monitor_ingest_at_ms INTEGER NOT NULL,
        event_timestamp_ms INTEGER NOT NULL,
        payload_json TEXT NOT NULL,
        routing_mode TEXT NOT NULL,
        replay_state TEXT NOT NULL CHECK (replay_state IN ('pending', 'replaying', 'delivered', 'dead_letter')),
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_ingress_events_replay_state_row
      ON ingress_events (replay_state, row_id);

      CREATE INDEX IF NOT EXISTS idx_ingress_events_replay_state_ingest
      ON ingress_events (replay_state, monitor_ingest_at_ms);

      CREATE INDEX IF NOT EXISTS idx_ingress_events_timestamp
      ON ingress_events (event_timestamp_ms);

      CREATE INDEX IF NOT EXISTS idx_ingress_events_monitor_ingest
      ON ingress_events (monitor_ingest_at_ms);
    `);
  }

  #assertStorageSettings(): void {
    const settings = this.getStorageSettings();
    if (settings.journalMode.toLowerCase() !== "wal") {
      throw new Error(
        `SQLite reservoir requires WAL journaling, but "${settings.journalMode}" is active. ` +
          `This usually means the configured databasePath is on a filesystem that does not support SQLite WAL shared-memory behavior.`,
      );
    }
    if (settings.synchronous !== "NORMAL") {
      throw new Error(
        `SQLite reservoir requires synchronous=NORMAL, but "${settings.synchronous}" is active.`,
      );
    }
  }
}
