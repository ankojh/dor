import { createMemo } from "solid-js";
import type { FollowState } from "./follow";

export type FollowControlProps = {
  state: FollowState;
  onStart: () => void;
  onCancel: () => void;
};

/**
 * Top-bar Follow control: starts/cancels following the next arriving report
 * through the pipeline onto the globe. Disabled with the real backend reason
 * when activity capture is unavailable.
 */
export function FollowControl(props: FollowControlProps) {
  const unavailable = createMemo(() => props.state.phase === "unavailable");
  const active = createMemo(() => props.state.active);

  const tooltip = createMemo(() => {
    if (unavailable()) {
      return props.state.unavailableReason ?? "Activity capture is unavailable.";
    }
    if (active()) {
      return "Stop following the current arrival";
    }
    return "Follow the next arriving report through the pipeline onto the globe";
  });

  return (
    <span class="follow-control" title={tooltip()}>
      <button
        type="button"
        class={`chip${active() ? " primary" : ""}`}
        aria-pressed={active()}
        aria-label={tooltip()}
        disabled={unavailable()}
        onClick={() => {
          if (active()) props.onCancel();
          else props.onStart();
        }}
      >
        {active() ? "Cancel follow" : "Follow next"}
      </button>
    </span>
  );
}
