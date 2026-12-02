import { For, Show, createEffect, createMemo } from "solid-js";
import {
  CATEGORY_CLIMATE,
  CATEGORY_CONFLICT,
  CATEGORY_CULTURE,
  CATEGORY_DISASTER,
  CATEGORY_ECONOMY,
  CATEGORY_HEALTH,
  CATEGORY_OTHER,
  CATEGORY_POLITICS,
  CATEGORY_SCIENCE,
  CATEGORY_SPORTS,
  CATEGORY_TECH,
  LINK_CAUSAL,
  LINK_REACTION,
  LINK_THEMATIC,
  categoryColor,
  categoryLabel,
  encodeArc,
  linkColor,
  linkLabel,
} from "../globe/encoding";
import { sheetSwipeDirection } from "../ui/sheet-gesture";

export const FIRST_RUN_HINT_STORAGE_KEY = "dor.firstRunHint.dismissed.v1";

/** Read dismissal flag from localStorage. Never throws (works in private windows). */
export function loadFirstRunHintDismissed(): boolean {
  try {
    if (typeof localStorage === "undefined") return false;
    return localStorage.getItem(FIRST_RUN_HINT_STORAGE_KEY) === "1";
  } catch {
    return false;
  }
}

/** Persist dismissal flag in localStorage. Never throws (works in private windows). */
export function saveFirstRunHintDismissed(): void {
  try {
    if (typeof localStorage === "undefined") return;
    localStorage.setItem(FIRST_RUN_HINT_STORAGE_KEY, "1");
  } catch {
    // Storage unavailable or blocked; dismissal stays active for this session.
  }
}

function rgbCss(rgb: readonly [number, number, number]): string {
  return `rgb(${rgb[0]}, ${rgb[1]}, ${rgb[2]})`;
}

const LEGEND_CATEGORIES = [
  CATEGORY_CONFLICT,
  CATEGORY_ECONOMY,
  CATEGORY_POLITICS,
  CATEGORY_CLIMATE,
  CATEGORY_TECH,
  CATEGORY_DISASTER,
  CATEGORY_HEALTH,
  CATEGORY_SCIENCE,
  CATEGORY_SPORTS,
  CATEGORY_CULTURE,
  CATEGORY_OTHER,
].map((category) => ({
  category,
  label: categoryLabel(category),
  color: rgbCss(categoryColor(category)),
}));

const LEGEND_LINKS = [LINK_CAUSAL, LINK_REACTION, LINK_THEMATIC].map((type) => ({
  type,
  label: linkLabel(type),
  color: rgbCss(linkColor(type)),
  dashed: encodeArc(type, 0.7).dashed,
}));

const PULSE_COLOR = rgbCss(categoryColor(CATEGORY_TECH));
const HEX_COLOR = rgbCss(categoryColor(CATEGORY_ECONOMY));

export type FirstRunHintProps = {
  /** Whether the hint card / mobile sheet is visible. */
  visible: boolean;
  /** Move focus to the card's Close button when opened via the "?" trigger. */
  focusOnOpen?: boolean;
  /** Whether the autopilot tour currently has enough located stories to start. */
  tourEligible: boolean;
  /** Reason the tour cannot start when `tourEligible` is false. */
  tourDisabledReason: string | null;
  /** Start the autopilot tour (caller closes the hint when started). */
  onStartTour: () => void;
  /** Dismiss the card (Explore, close button, Esc, or mobile sheet swipe). */
  onDismiss: (returnFocus?: boolean) => void;
};

/**
 * First-run orientation card and globe legend.
 *
 * Non-modal floating card on desktop (does not block globe interaction outside
 * its own bounds) and a swipe-dismissible bottom sheet on phone widths using
 * the existing `.detail-grab` handle and `sheetSwipeDirection` gesture.
 */
export function FirstRunHint(props: FirstRunHintProps) {
  let touchStartY = 0;
  let closeButton: HTMLButtonElement | undefined;

  createEffect(() => {
    if (!props.visible || !props.focusOnOpen) return;
    queueMicrotask(() => {
      if (props.visible && props.focusOnOpen) {
        closeButton?.focus({ preventScroll: true });
      }
    });
  });

  const tourDisabledMessage = createMemo(
    () => props.tourDisabledReason ?? "Need at least 3 located stories to start the tour.",
  );

  return (
    <Show when={props.visible}>
      <aside
        id="first-run-hint"
        class="first-run-hint glass"
        role="region"
        aria-labelledby="first-run-hint-title"
      >
        <div
          class="detail-grab"
          aria-hidden="true"
          onTouchStart={(event) => {
            touchStartY = event.touches[0]?.clientY ?? 0;
          }}
          onTouchEnd={(event) => {
            const endY = event.changedTouches[0]?.clientY ?? touchStartY;
            if (sheetSwipeDirection(touchStartY, endY) === -1) {
              props.onDismiss(false);
            }
          }}
        />
        <div class="first-run-hint-head">
          <h2 id="first-run-hint-title">About Dor</h2>
          <button
            ref={(el) => {
              closeButton = el;
            }}
            type="button"
            class="text-btn first-run-hint-close"
            aria-label="Close guide"
            onClick={() => props.onDismiss(true)}
          >
            Close ×
          </button>
        </div>

        <div class="first-run-hint-body">
          <p class="first-run-hint-opener">
            Dor places live news on the globe and links related stories. Start with the world; open
            a story for its sources.
          </p>

          <div class="first-run-hint-section">
            <span class="cap">Categories</span>
            <ul class="first-run-hint-cats" aria-label="Story category colours">
              <For each={LEGEND_CATEGORIES}>
                {(item) => (
                  <li class="first-run-hint-cat">
                    <span
                      class="first-run-hint-dot"
                      style={{ "--swatch": item.color }}
                      aria-hidden="true"
                    />
                    <span>{item.label}</span>
                  </li>
                )}
              </For>
            </ul>
          </div>

          <ul class="first-run-hint-marks" aria-label="Globe marks">
            <li class="first-run-hint-mark">
              <span
                class="first-run-hint-pulse"
                style={{ "--swatch": PULSE_COLOR }}
                aria-hidden="true"
              />
              <div class="first-run-hint-mark-copy">
                <strong>Pulses</strong>
                <span>Expanding rings mark new arrivals; edge glows point to the far side.</span>
              </div>
            </li>

            <li class="first-run-hint-mark">
              <div class="first-run-hint-arcs" aria-hidden="true">
                <For each={LEGEND_LINKS}>
                  {(link) => (
                    <span
                      class={`first-run-hint-arc${link.dashed ? " is-dashed" : ""}`}
                      style={{ "--swatch": link.color }}
                    />
                  )}
                </For>
              </div>
              <div class="first-run-hint-mark-copy">
                <strong>Arcs</strong>
                <span>
                  <For each={LEGEND_LINKS}>
                    {(link, index) => (
                      <>
                        <Show when={index() > 0}> · </Show>
                        <span class="first-run-hint-link-tag">
                          <i
                            class={`first-run-hint-link-swatch${link.dashed ? " is-dashed" : ""}`}
                            style={{ "--swatch": link.color }}
                            aria-hidden="true"
                          />
                          {link.label}
                        </span>
                      </>
                    )}
                  </For>
                  . Thematic arcs are dashed; looser links are segmented. Click an arc for details.
                </span>
              </div>
            </li>

            <li class="first-run-hint-mark">
              <svg
                class="first-run-hint-hex"
                viewBox="0 0 24 24"
                width="22"
                height="22"
                aria-hidden="true"
                style={{ "--swatch": HEX_COLOR }}
              >
                <polygon
                  class="first-run-hint-hex-outer"
                  points="12,1.5 21,6.75 21,17.25 12,22.5 3,17.25 3,6.75"
                />
                <polygon
                  class="first-run-hint-hex-core"
                  points="12,5.5 17.6,8.75 17.6,15.25 12,18.5 6.4,15.25 6.4,8.75"
                />
              </svg>
              <div class="first-run-hint-mark-copy">
                <strong>Hexagons</strong>
                <span>
                  Soft hexagons group nearby stories by dominant category. Larger, brighter hexes
                  hold more stories; click to zoom in.
                </span>
              </div>
            </li>
          </ul>
        </div>

        <div class="first-run-hint-foot">
          <div class="first-run-hint-actions">
            <span
              class="first-run-hint-tour-wrap"
              title={props.tourEligible ? undefined : tourDisabledMessage()}
            >
              <button
                type="button"
                class="chip primary"
                disabled={!props.tourEligible}
                aria-describedby={props.tourEligible ? undefined : "first-run-hint-tour-reason"}
                onClick={() => props.onStartTour()}
              >
                Take the tour
              </button>
            </span>
            <button type="button" class="chip" onClick={() => props.onDismiss(true)}>
              Explore
            </button>
          </div>
          <Show when={!props.tourEligible}>
            <p id="first-run-hint-tour-reason" class="first-run-hint-reason">
              {tourDisabledMessage()}
            </p>
          </Show>
        </div>
      </aside>
    </Show>
  );
}
