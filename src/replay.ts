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
      state: "failed",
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
}
