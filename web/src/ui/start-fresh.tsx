import { Show, createSignal, onCleanup, onMount } from "solid-js";
import { localDateTime } from "../display-time";

export function readSince(search: string): number {
  const value = Number(new URLSearchParams(search).get("since"));
  return Number.isSafeInteger(value) && value > 0 ? value : 0;
}

type StartFreshProps = {
  since?: number;
  onSinceChange?: (next: number) => void;
};

/**
 * Non-destructive view reset: hides older news behind a live time cutoff
 * while preserving every stored story, link and wire item so the user can
 * restore all older news at any time with one click.
 */
export function StartFresh(props: StartFreshProps) {
  const [localSince, setLocalSince] = createSignal(readSince(location.search));
  const activeSince = () => (props.since !== undefined ? props.since : localSince());

  const applyCutoff = (next: number): void => {
    const url = new URL(location.href);
    if (next > 0) url.searchParams.set("since", String(next));
    else url.searchParams.delete("since");
    history.replaceState(history.state, "", url);
    setLocalSince(next);
    if (props.onSinceChange) {
      props.onSinceChange(next);
    } else {
      location.reload();
    }
  };

  return (
    <div class="start-fresh">
      <div class="start-fresh-actions">
        <button
          class="text-btn"
          title="Hide older news and stream only new arrivals from now. Older news stays saved and can be restored anytime."
          onClick={() => applyCutoff(Math.floor(Date.now() / 1000))}
        >
          {activeSince() > 0 ? "Reset to now" : "Start fresh"}
        </button>
        <Show when={activeSince() > 0}>
          <button
            class="chip start-fresh-restore"
            title="Remove the time filter and bring back all older news"
            onClick={() => applyCutoff(0)}
          >
            Show older news
          </button>
        </Show>
      </div>
      <Show when={activeSince() > 0}>
        <p class="feed-state start-fresh-note">
          Fresh since {localDateTime(activeSince() * 1000)} · older news kept
        </p>
      </Show>
    </div>
  );
}

export function HistoryStart() {
  const [resetAt, setResetAt] = createSignal(0);
  onMount(() => {
    const controller = new AbortController();
    let loaded = false;
    const refresh = async (): Promise<void> => {
      try {
        const response = await fetch("/api/ops", {
          credentials: "same-origin",
          cache: "no-store",
          signal: controller.signal,
        });
        if (!response.ok || controller.signal.aborted) return;
        const next = Number(response.headers.get("X-Dor-Reset-At")) || 0;
        if (loaded && next > resetAt()) {
          const url = new URL(location.href);
          url.searchParams.set("since", String(next));
          location.replace(url.href);
          return;
        }
        loaded = true;
        setResetAt(next);
      } catch {
        return;
      }
    };
    void refresh();
    const timer = setInterval(() => void refresh(), 5000);
    onCleanup(() => {
      controller.abort();
      clearInterval(timer);
    });
  });
  return (
    <Show when={resetAt()}>
      <p class="activity-lede">History starts at {localDateTime(resetAt() * 1000)}</p>
    </Show>
  );
}
