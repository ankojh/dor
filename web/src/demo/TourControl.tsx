import { Show, createEffect, createMemo, createSignal, onCleanup } from "solid-js";
import { MAX_TOUR_PINS } from "./tour-pins";

export type TourControlProps = {
  /** Whether the autopilot tour is currently running. */
  active: boolean;
  /** Whether enough located stories exist to start a tour. */
  eligible: boolean;
  /** Reason the tour cannot start when `eligible` is false. */
  disabledReason: string | null;
  /** Total stored pin ids (including any currently expired/missing stories). */
  storedPinCount: number;
  /** Stored pin ids currently present on the globe. */
  activePinCount: number;
  onStart: () => void;
  onStop: () => void;
  onClearPins: () => void;
};

/**
 * Top-bar Tour control: starts/stops the 60-second autopilot tour, surfaces
 * eligibility tooltip reasons when disabled, shows pinned count, and offers a
 * compact menu to clear pins.
 */
export function TourControl(props: TourControlProps) {
  const [menuOpen, setMenuOpen] = createSignal(false);
  let rootRef: HTMLSpanElement | undefined;

  const expiredPinCount = createMemo(() =>
    Math.max(0, props.storedPinCount - props.activePinCount),
  );

  const tooltip = createMemo(() => {
    if (props.active) return "Stop the autopilot tour";
    if (!props.eligible) {
      return props.disabledReason ?? "Need at least 3 located stories to start the tour.";
    }
    if (props.storedPinCount === 0) {
      return "Take a 60-second autopilot tour of top stories";
    }
    const pinNote =
      expiredPinCount() > 0
        ? `Pinned: ${props.activePinCount} active (${expiredPinCount()} expired, skipped)`
        : `Pinned: ${props.activePinCount} of ${MAX_TOUR_PINS} (visited first)`;
    return `Take a 60-second autopilot tour · ${pinNote}`;
  });

  createEffect(() => {
    if (props.storedPinCount === 0 || props.active) {
      setMenuOpen(false);
    }
  });

  createEffect(() => {
    if (!menuOpen()) return;
    const onPointerDown = (event: PointerEvent): void => {
      if (rootRef && event.target instanceof Node && rootRef.contains(event.target)) return;
      setMenuOpen(false);
    };
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key === "Escape") {
        event.preventDefault();
        event.stopPropagation();
        setMenuOpen(false);
      }
    };
    window.addEventListener("pointerdown", onPointerDown, true);
    window.addEventListener("keydown", onKeyDown, true);
    onCleanup(() => {
      window.removeEventListener("pointerdown", onPointerDown, true);
      window.removeEventListener("keydown", onKeyDown, true);
    });
  });

  return (
    <span ref={rootRef} class="tour-control" title={tooltip()} data-tour-control="true">
      <button
        type="button"
        class={`chip${props.active ? " primary" : ""}`}
        aria-pressed={props.active}
        aria-label={tooltip()}
        disabled={!props.active && !props.eligible}
        onClick={() => {
          setMenuOpen(false);
          if (props.active) props.onStop();
          else props.onStart();
        }}
      >
        {props.active ? "Stop tour" : "Tour"}
        <Show when={!props.active && props.activePinCount > 0}>
          <span class="tour-pin-badge" aria-hidden="true">
            {props.activePinCount}
          </span>
        </Show>
      </button>
      <Show when={!props.active && props.storedPinCount > 0}>
        <button
          type="button"
          class="chip tour-pins-trigger"
          aria-expanded={menuOpen()}
          aria-haspopup="menu"
          aria-label={`Pinned tour stories (${props.activePinCount} active). Open pin options`}
          title={`Pinned: ${props.activePinCount} of ${MAX_TOUR_PINS} · Manage or clear pins`}
          onClick={() => setMenuOpen((open) => !open)}
        >
          <span aria-hidden="true">▾</span>
        </button>
      </Show>
      <Show when={menuOpen() && props.storedPinCount > 0}>
        <div class="tour-pin-menu glass" role="menu" aria-label="Pinned tour stops">
          <div class="tour-pin-menu-meta">
            <strong>
              {props.activePinCount} pinned {props.activePinCount === 1 ? "stop" : "stops"}
            </strong>
            <Show when={expiredPinCount() > 0}>
              <span class="cap">
                {expiredPinCount()} expired {expiredPinCount() === 1 ? "pin" : "pins"} skipped
              </span>
            </Show>
            <span class="cap">Pinned stories appear first in the tour.</span>
          </div>
          <button
            type="button"
            class="text-btn tour-pin-clear"
            role="menuitem"
            onClick={() => {
              setMenuOpen(false);
              props.onClearPins();
            }}
          >
            Clear pins
          </button>
        </div>
      </Show>
    </span>
  );
}
