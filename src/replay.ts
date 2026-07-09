import type {
  ReplayOrchestrationOwner,
  ReplaySessionSnapshot,
} from "./types.js";

export class ReplayOwnershipError extends Error {
  readonly currentOwner: ReplayOrchestrationOwner;
  readonly attemptedOwner: ReplayOrchestrationOwner;

  constructor(
    currentOwner: ReplayOrchestrationOwner,
    attemptedOwner: ReplayOrchestrationOwner,
  ) {
    super(
      `Replay is already owned by ${currentOwner}; ${attemptedOwner} cannot control this runtime.`,
    );
    this.name = "ReplayOwnershipError";
    this.currentOwner = currentOwner;
    this.attemptedOwner = attemptedOwner;
  }
}

export class ReplayController {
  #state: ReplaySessionSnapshot = {
    state: "idle",
    lastError: null,
    retryAt: null,
    activeRowIds: [],
  };

  #owner: ReplayOrchestrationOwner | null = null;
  #pauseLiveFlowDuringReplay: boolean;

  constructor(pauseLiveFlowDuringReplay: boolean) {
    this.#pauseLiveFlowDuringReplay = pauseLiveFlowDuringReplay;
  }

  assertOwnership(owner: ReplayOrchestrationOwner): void {
    if (this.#owner === null) {
      this.#owner = owner;
      return;
    }

    if (this.#owner !== owner) {
      throw new ReplayOwnershipError(this.#owner, owner);
    }
  }

  queue(owner: ReplayOrchestrationOwner): ReplaySessionSnapshot {
    this.assertOwnership(owner);
    this.#state = { ...this.#state, state: "queued" };
    return this.getSnapshot();
  }

  waitForConfirmation(owner: ReplayOrchestrationOwner): ReplaySessionSnapshot {
    this.assertOwnership(owner);
    this.#state = {
      ...this.#state,
      state: "waiting_confirmation",
      activeRowIds: [],
    };
    return this.getSnapshot();
  }

  markQueued(owner: ReplayOrchestrationOwner): ReplaySessionSnapshot {
    this.assertOwnership(owner);
    this.#state = {
      ...this.#state,
      state: "queued",
      activeRowIds: [],
    };
    return this.getSnapshot();
  }

  start(owner: ReplayOrchestrationOwner, rowIds: number[]): ReplaySessionSnapshot {
    this.assertOwnership(owner);
    this.#state = {
      state: "active",
      lastError: null,
      retryAt: null,
      activeRowIds: [...rowIds],
    };
    return this.getSnapshot();
  }

  updateActiveRows(
    owner: ReplayOrchestrationOwner,
    rowIds: number[],
  ): ReplaySessionSnapshot {
    this.assertOwnership(owner);
    this.#state = {
      ...this.#state,
      state: "active",
      activeRowIds: [...rowIds],
    };
    return this.getSnapshot();
  }

  complete(): ReplaySessionSnapshot {
    this.#state = {
      state: "completed",
      lastError: null,
      retryAt: null,
      activeRowIds: [],
    };
    return this.getSnapshot();
  }

  fail(error: string, retryAt: bigint | null): ReplaySessionSnapshot {
    this.#state = {
      state: retryAt === null ? "failed" : "retry_wait",
      lastError: error,
      retryAt,
      activeRowIds: [],
    };
    return this.getSnapshot();
  }

  reset(): ReplaySessionSnapshot {
    this.#state = {
      state: "idle",
      lastError: null,
      retryAt: null,
      activeRowIds: [],
    };
    return this.getSnapshot();
  }

  isGateClosed(): boolean {
    if (!this.#pauseLiveFlowDuringReplay) {
      return false;
    }

    return (
      this.#state.state === "queued" ||
      this.#state.state === "waiting_confirmation" ||
      this.#state.state === "active" ||
      this.#state.state === "retry_wait"
    );
  }

  getSnapshot(): ReplaySessionSnapshot {
    return {
      ...this.#state,
      activeRowIds: [...this.#state.activeRowIds],
    };
  }

  getState(): ReplaySessionSnapshot["state"] {
    return this.#state.state;
  }

  getOwner(): ReplayOrchestrationOwner | null {
    return this.#owner;
  }

  getActiveRowIds(): number[] {
    return [...this.#state.activeRowIds];
  }

  isRetryReady(now: bigint): boolean {
    return this.#state.state !== "retry_wait" ||
      this.#state.retryAt === null ||
      now >= this.#state.retryAt;
  }
}
