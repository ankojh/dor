import type { CameraOwner } from "./camera-owner";
import {
  DEFAULT_TOUR_MAX_STOPS,
  selectTourStops,
  type TourCandidate,
  type TourSelection,
  type TourStop,
} from "./tour-select";

export type TourPhase = "idle" | "flying" | "dwelling" | "returning" | "done";

export type TourEndReason = "completed" | "stopped" | "interrupted" | "preempted";

export type TourState = {
  readonly phase: TourPhase;
  /** True while flying, dwelling, or returning (including while paused). */
  readonly active: boolean;
  /** True while paused during an active tour. */
  readonly paused: boolean;
  /** Zero-based index into `stops` while flying or dwelling, else -1. */
  readonly stopIndex: number;
  /** Current stop while flying or dwelling, else null. */
  readonly currentStop: TourStop | null;
  /** Selected stops for the active or most recent tour run. */
  readonly stops: readonly TourStop[];
  /** Non-null when the most recent startTour() attempt was refused. */
  readonly refusedReason: string | null;
  /** How the most recent run finished; null before the first finish or while active. */
  readonly lastEndReason: TourEndReason | null;
  /** Whether the current or most recent run used reduced-motion timing and instant jumps. */
  readonly reducedMotion: boolean;
};

export type TourStartResult =
  | { readonly ok: true; readonly stops: readonly TourStop[] }
  | { readonly ok: false; readonly reason: string };

export type TourTimers = {
  setTimeout(callback: () => void, ms: number): ReturnType<typeof setTimeout>;
  clearTimeout(id: ReturnType<typeof setTimeout>): void;
  now(): number;
};

export type TourTimingConfig = {
  /** Camera flight duration per stop (default 2500 ms). */
  flyDurationMs?: number;
  /** Dwell duration per stop when motion is enabled (default 8000 ms). */
  dwellDurationMs?: number;
  /** Dwell duration per stop under prefers-reduced-motion: reduce (default 6000 ms). */
  reducedMotionDwellMs?: number;
  /** Return flight duration back to global view (default 2500 ms). */
  returnDurationMs?: number;
  /** Maximum stops to visit per tour (default 5). */
  maxStops?: number;
};

export type TourMoveOptions = {
  readonly durationMs: number;
  readonly instant: boolean;
};

export type TourActions = {
  /** Read currently located ranked topStories in rank order. */
  getRankedStories(): readonly TourCandidate[];
  /** Optional fallback pool of remaining located stories (used for pins or short ranked lists). */
  getTailStories?(): readonly TourCandidate[];
  /** Fly or jump the camera to a stop. Returns false if the story is no longer present. */
  flyToStop(stop: TourStop, options: TourMoveOptions): boolean;
  /**
   * Focus the stop via the app's existing focusStory path without starting a second flight.
   * Returns false if the story disappeared before arrival.
   */
  focusStop(storyId: string): boolean;
  /** Emphasize (or clear) the focused stop's strongest relationship arc without network requests. */
  highlightStrongestArc(active: boolean): void;
  /** Clear story focus and close the story panel. */
  clearFocus(): void;
  /** Fly or jump the camera back to the global view. */
  returnToGlobalView(options: TourMoveOptions): void;
  /** Stop any active camera animation, leaving the camera where it currently is. */
  cancelCamera(): void;
  /** Report whether prefers-reduced-motion: reduce is active. */
  prefersReducedMotion(): boolean;
};

export type TourControllerOptions = {
  actions: TourActions;
  cameraOwner: CameraOwner;
  onStateChange?: (state: TourState) => void;
  timers?: TourTimers;
  timing?: TourTimingConfig;
};

export type TourController = {
  getState(): TourState;
  /** Evaluate stop selection and eligibility without starting the tour. */
  previewStops(pinnedIds?: readonly string[]): TourSelection;
  startTour(pinnedIds?: readonly string[]): TourStartResult;
  stopTour(reason?: Exclude<TourEndReason, "completed">): void;
  pauseTour(): void;
  resumeTour(): void;
  dispose(): void;
};

export const TOUR_TIMING_DEFAULTS = {
  flyDurationMs: 2500,
  dwellDurationMs: 8000,
  reducedMotionDwellMs: 6000,
  returnDurationMs: 2500,
  maxStops: DEFAULT_TOUR_MAX_STOPS,
} as const;

export const INITIAL_TOUR_STATE: TourState = {
  phase: "idle",
  active: false,
  paused: false,
  stopIndex: -1,
  currentStop: null,
  stops: [],
  refusedReason: null,
  lastEndReason: null,
  reducedMotion: false,
};

const DEFAULT_TIMERS: TourTimers = {
  setTimeout: (callback, ms) => globalThis.setTimeout(callback, ms),
  clearTimeout: (id) => globalThis.clearTimeout(id),
  now: () => Date.now(),
};

/**
 * Autopilot tour state machine:
 *   idle -> flying(i) -> dwelling(i) -> ... -> returning -> done
 *
 * Every camera flight is followed by a stationary dwell (or completion) so
 * LiveGlobe's PatchHold can flush queued live updates on moveend. Flights are
 * never chained back to back.
 */
export function createTourController(options: TourControllerOptions): TourController {
  const { actions, cameraOwner, onStateChange } = options;
  const timers = options.timers ?? DEFAULT_TIMERS;
  const flyDurationMs = options.timing?.flyDurationMs ?? TOUR_TIMING_DEFAULTS.flyDurationMs;
  const dwellDurationMs = options.timing?.dwellDurationMs ?? TOUR_TIMING_DEFAULTS.dwellDurationMs;
  const reducedMotionDwellMs =
    options.timing?.reducedMotionDwellMs ?? TOUR_TIMING_DEFAULTS.reducedMotionDwellMs;
  const returnDurationMs =
    options.timing?.returnDurationMs ?? TOUR_TIMING_DEFAULTS.returnDurationMs;
  const maxStops = options.timing?.maxStops ?? TOUR_TIMING_DEFAULTS.maxStops;

  let state: TourState = INITIAL_TOUR_STATE;
  let timerId: ReturnType<typeof setTimeout> | null = null;
  let timerDeadlineMs = 0;
  let remainingDwellMs = 0;
  let runId = 0;
  let releaseOwner: (() => void) | null = null;
  let disposed = false;

  const setState = (next: TourState): void => {
    state = next;
    onStateChange?.(state);
  };

  const clearTimer = (): void => {
    if (timerId !== null) {
      timers.clearTimeout(timerId);
      timerId = null;
    }
  };

  const schedule = (expectedRunId: number, delayMs: number, callback: () => void): void => {
    clearTimer();
    const clamped = Math.max(0, delayMs);
    timerDeadlineMs = timers.now() + clamped;
    timerId = timers.setTimeout(() => {
      timerId = null;
      if (disposed || runId !== expectedRunId || state.paused) return;
      callback();
    }, clamped);
  };

  const releaseOwnership = (): void => {
    const release = releaseOwner;
    releaseOwner = null;
    release?.();
  };

  const enterDone = (expectedRunId: number): void => {
    if (disposed || runId !== expectedRunId) return;
    clearTimer();
    runId += 1;
    releaseOwnership();
    setState({
      phase: "done",
      active: false,
      paused: false,
      stopIndex: -1,
      currentStop: null,
      stops: state.stops,
      refusedReason: null,
      lastEndReason: "completed",
      reducedMotion: state.reducedMotion,
    });
  };

  const enterReturning = (
    expectedRunId: number,
    stops: readonly TourStop[],
    reduced: boolean,
  ): void => {
    if (disposed || runId !== expectedRunId) return;
    actions.highlightStrongestArc(false);
    actions.clearFocus();
    actions.returnToGlobalView({ durationMs: returnDurationMs, instant: reduced });
    setState({
      phase: "returning",
      active: true,
      paused: false,
      stopIndex: -1,
      currentStop: null,
      stops,
      refusedReason: null,
      lastEndReason: null,
      reducedMotion: reduced,
    });
    schedule(expectedRunId, reduced ? 0 : returnDurationMs, () => {
      enterDone(expectedRunId);
    });
  };

  const enterDwelling = (
    expectedRunId: number,
    stops: readonly TourStop[],
    index: number,
    reduced: boolean,
  ): void => {
    if (disposed || runId !== expectedRunId) return;
    const stop = stops[index];
    if (!stop) {
      enterReturning(expectedRunId, stops, reduced);
      return;
    }
    const focused = actions.focusStop(stop.storyId);
    if (!focused) {
      actions.highlightStrongestArc(false);
      actions.clearFocus();
      enterFlying(expectedRunId, stops, index + 1, reduced);
      return;
    }
    actions.highlightStrongestArc(true);
    setState({
      phase: "dwelling",
      active: true,
      paused: false,
      stopIndex: index,
      currentStop: stop,
      stops,
      refusedReason: null,
      lastEndReason: null,
      reducedMotion: reduced,
    });
    const dwellMs = reduced ? reducedMotionDwellMs : dwellDurationMs;
    remainingDwellMs = dwellMs;
    schedule(expectedRunId, dwellMs, () => {
      enterFlying(expectedRunId, stops, index + 1, reduced);
    });
  };

  const enterFlying = (
    expectedRunId: number,
    stops: readonly TourStop[],
    startIndex: number,
    reduced: boolean,
  ): void => {
    if (disposed || runId !== expectedRunId) return;
    actions.highlightStrongestArc(false);
    for (let index = startIndex; index < stops.length; index++) {
      const stop = stops[index]!;
      const moved = actions.flyToStop(stop, { durationMs: flyDurationMs, instant: reduced });
      if (!moved) continue;
      setState({
        phase: "flying",
        active: true,
        paused: false,
        stopIndex: index,
        currentStop: stop,
        stops,
        refusedReason: null,
        lastEndReason: null,
        reducedMotion: reduced,
      });
      schedule(expectedRunId, reduced ? 0 : flyDurationMs, () => {
        enterDwelling(expectedRunId, stops, index, reduced);
      });
      return;
    }
    enterReturning(expectedRunId, stops, reduced);
  };

  const stopInternal = (reason: Exclude<TourEndReason, "completed">): void => {
    if (!state.active) return;
    clearTimer();
    runId += 1;
    actions.highlightStrongestArc(false);
    actions.cancelCamera();
    releaseOwnership();
    setState({
      phase: "idle",
      active: false,
      paused: false,
      stopIndex: -1,
      currentStop: null,
      stops: state.stops,
      refusedReason: null,
      lastEndReason: reason,
      reducedMotion: state.reducedMotion,
    });
  };

  const previewStops = (pinnedIds: readonly string[] = []): TourSelection =>
    selectTourStops(
      actions.getRankedStories(),
      pinnedIds,
      maxStops,
      actions.getTailStories?.() ?? [],
    );

  const startTour = (pinnedIds: readonly string[] = []): TourStartResult => {
    if (disposed) {
      return { ok: false, reason: "Tour is unavailable." };
    }
    const selection = previewStops(pinnedIds);
    if (!selection.eligible || selection.reason !== null) {
      const reason = selection.reason ?? "Not enough located stories to start the tour.";
      if (!state.active) {
        setState({
          ...state,
          refusedReason: reason,
        });
      }
      return { ok: false, reason };
    }

    clearTimer();
    const activeRunId = ++runId;
    const reduced = actions.prefersReducedMotion();

    releaseOwner = cameraOwner.claim("tour", () => {
      if (runId !== activeRunId) return;
      stopInternal("preempted");
    });

    actions.highlightStrongestArc(false);
    actions.clearFocus();
    enterFlying(activeRunId, selection.stops, 0, reduced);
    return { ok: true, stops: selection.stops };
  };

  const stopTour = (reason: Exclude<TourEndReason, "completed"> = "stopped"): void => {
    stopInternal(reason);
  };

  const pauseTour = (): void => {
    if (disposed || !state.active || state.paused) return;
    clearTimer();
    if (state.phase === "dwelling") {
      remainingDwellMs = Math.max(0, timerDeadlineMs - timers.now());
    } else if (state.phase === "flying" || state.phase === "returning") {
      actions.cancelCamera();
    }
    setState({
      ...state,
      paused: true,
    });
  };

  const resumeTour = (): void => {
    if (disposed || !state.active || !state.paused) return;
    const activeRunId = runId;
    const stops = state.stops;
    const reduced = state.reducedMotion;
    if (state.phase === "dwelling") {
      const index = state.stopIndex;
      setState({
        ...state,
        paused: false,
      });
      schedule(activeRunId, remainingDwellMs, () => {
        enterFlying(activeRunId, stops, index + 1, reduced);
      });
      return;
    }
    if (state.phase === "flying") {
      enterFlying(activeRunId, stops, Math.max(0, state.stopIndex), reduced);
      return;
    }
    if (state.phase === "returning") {
      enterReturning(activeRunId, stops, reduced);
    }
  };

  const dispose = (): void => {
    if (disposed) return;
    clearTimer();
    runId += 1;
    releaseOwnership();
    disposed = true;
  };

  return {
    getState: () => state,
    previewStops,
    startTour,
    stopTour,
    pauseTour,
    resumeTour,
    dispose,
  };
}
