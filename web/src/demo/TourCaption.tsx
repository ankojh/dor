import { Show } from "solid-js";
import type { TourState } from "./tour";

export type TourCaptionProps = {
  state: TourState;
  onPause: () => void;
  onResume: () => void;
  onStop: () => void;
};

/**
 * Floating in-tour caption: shows stop progress + headline, plus Pause/Resume
 * and Stop buttons. Marked with `data-tour-control="true"` so clicks inside it
 * do not trigger user-input interruption.
 */
export function TourCaption(props: TourCaptionProps) {
  const stopLabel = (): string => {
    const state = props.state;
    if (state.phase === "returning") {
      return "Returning to global view";
    }
    const stop = state.currentStop;
    if (!stop || state.stopIndex < 0) return "Starting tour";
    return `Stop ${state.stopIndex + 1} of ${state.stops.length} · ${stop.title}`;
  };

  return (
    <Show when={props.state.active}>
      <div
        class="tour-caption glass"
        role="region"
        aria-label="Autopilot tour"
        data-tour-control="true"
      >
        <div class="tour-caption-copy" aria-live="polite">
          <Show when={props.state.paused}>
            <span class="pill pill--warn">Paused</span>
          </Show>
          <span class="tour-caption-text" title={stopLabel()}>
            {stopLabel()}
          </span>
        </div>
        <div class="tour-caption-actions">
          <button
            type="button"
            class="chip"
            aria-pressed={props.state.paused}
            onClick={() => (props.state.paused ? props.onResume() : props.onPause())}
          >
            {props.state.paused ? "Resume" : "Pause"}
          </button>
          <button type="button" class="chip" onClick={() => props.onStop()}>
            Stop
          </button>
        </div>
      </div>
    </Show>
  );
}

export type TourHandoffToastProps = {
  visible: boolean;
  onDismiss: () => void;
};

/** Short handoff toast shown when the autopilot tour returns to the global view. */
export function TourHandoffToast(props: TourHandoffToastProps) {
  return (
    <Show when={props.visible}>
      <div class="tour-toast glass" role="status" aria-live="polite" onClick={props.onDismiss}>
        <span class="pill pill--ok">Your turn</span>
        <span class="tour-toast-copy">Explore the globe or open any story.</span>
      </div>
    </Show>
  );
}
