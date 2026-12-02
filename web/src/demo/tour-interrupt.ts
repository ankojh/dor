import { isTypingTarget } from "../keyboard";

/** Attribute marking DOM subtrees belonging to the tour's own UI controls. */
export const TOUR_CONTROL_ATTR = "data-tour-control";
const TOUR_CONTROL_SELECTOR = `[${TOUR_CONTROL_ATTR}="true"]`;

const MODIFIER_KEYS = new Set(["Shift", "Control", "Alt", "Meta", "CapsLock", "OS"]);

export type TourInterruptHandlers = {
  onInterrupt: () => void;
  onTogglePause: () => void;
};

function isInsideTourControl(target: EventTarget | null): boolean {
  if (typeof Element === "undefined") return false;
  if (target instanceof Element) {
    return Boolean(target.closest(TOUR_CONTROL_SELECTOR));
  }
  if (target && typeof Node !== "undefined" && target instanceof Node) {
    return Boolean(target.parentElement?.closest(TOUR_CONTROL_SELECTOR));
  }
  return false;
}

/**
 * Attach capture-phase interruption listeners while an autopilot tour runs.
 *
 * - Pointer down, wheel, and touch start outside `[data-tour-control="true"]`
 *   immediately stop the tour and leave the camera where it is.
 * - Escape stops the tour (and consumes the key so Esc does not also clear
 *   globe focus behind it).
 * - Space toggles Pause/Resume everywhere except typing targets (including when
 *   focus is on a tour control button, so pressing Space right after clicking
 *   "Tour" pauses rather than activating "Stop tour").
 * - Any other non-modifier key outside the tour's own controls stops the tour.
 */
export function attachTourInterrupt(handlers: TourInterruptHandlers): () => void {
  if (typeof window === "undefined") return () => {};

  const onPointerOrTouch = (event: Event): void => {
    if (isInsideTourControl(event.target)) return;
    handlers.onInterrupt();
  };

  const onWheel = (event: WheelEvent): void => {
    if (isInsideTourControl(event.target)) return;
    handlers.onInterrupt();
  };

  const onKeyDown = (event: KeyboardEvent): void => {
    if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      event.stopImmediatePropagation();
      handlers.onInterrupt();
      return;
    }

    if (MODIFIER_KEYS.has(event.key)) return;

    if (event.key === " ") {
      if (isTypingTarget(event.target)) return;
      event.preventDefault();
      event.stopPropagation();
      handlers.onTogglePause();
      return;
    }

    if (isInsideTourControl(event.target)) {
      // Allow keyboard navigation and activation inside the tour's own controls.
      if (event.key === "Enter" || event.key === "Tab") return;
    }

    handlers.onInterrupt();
  };

  window.addEventListener("pointerdown", onPointerOrTouch, { capture: true, passive: true });
  window.addEventListener("touchstart", onPointerOrTouch, { capture: true, passive: true });
  window.addEventListener("wheel", onWheel, { capture: true, passive: true });
  window.addEventListener("keydown", onKeyDown, { capture: true });

  return () => {
    window.removeEventListener("pointerdown", onPointerOrTouch, { capture: true });
    window.removeEventListener("touchstart", onPointerOrTouch, { capture: true });
    window.removeEventListener("wheel", onWheel, { capture: true });
    window.removeEventListener("keydown", onKeyDown, { capture: true });
  };
}
