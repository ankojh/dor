import { Show, createSignal, onCleanup, onMount } from "solid-js";
import { localDateTime } from "../display-time";

export function readSince(search: string): number {
  const value = Number(new URLSearchParams(search).get("since"));
  return Number.isSafeInteger(value) && value > 0 ? value : 0;
}

type ResetJournal = { id?: string; cutoff?: number; state?: string; error?: string };

export function StartFresh() {
  const [confirming, setConfirming] = createSignal(false);
  const [resetting, setResetting] = createSignal(false);
  const [error, setError] = createSignal("");
  const [since, setSince] = createSignal(readSince(location.search));
  let acknowledged = Math.max(Number(history.state?.dorResetAt) || 0, since());
  let disposed = false;
  let polling = false;
  const controller = new AbortController();

  const observe = (journal: ResetJournal): void => {
    if (!journal.id) return;
    if (journal.state === "failed") {
      setResetting(true);
      setError(journal.error || "Reset failed. Dor must finish the reset before it can start.");
    } else if (journal.state === "pending") {
      setResetting(true);
    } else if (journal.state === "done" && journal.cutoff) {
      setResetting(false);
      if (journal.cutoff <= acknowledged) return;
      acknowledged = journal.cutoff;
      history.replaceState({ ...history.state, dorResetAt: acknowledged }, "");
      if (since() === acknowledged) return;
      const url = new URL(location.href);
      url.searchParams.set("since", String(acknowledged));
      location.replace(url.href);
    }
  };

  const poll = async (): Promise<void> => {
    if (polling || disposed) return;
    polling = true;
    try {
      const response = await fetch("/api/ops", {
        credentials: "same-origin",
        cache: "no-store",
        signal: controller.signal,
      });
      if (response.ok) {
        const body = await response.json();
        if (!disposed) observe(body.news_reset ?? {});
      }
    } catch {
      return;
    } finally {
      polling = false;
    }
  };

  const reset = async (): Promise<void> => {
    if (resetting()) return;
    setError("");
    setResetting(true);
    try {
      const response = await fetch("/ops", {
        credentials: "same-origin",
        cache: "no-store",
        signal: controller.signal,
      });
      if (!response.ok) throw new Error("Could not open the same-origin ops session.");
      const document = new DOMParser().parseFromString(await response.text(), "text/html");
      const token = document.querySelector('meta[name="dor-ops-token"]')?.getAttribute("content");
      if (!token) throw new Error("The ops session did not supply a confirmation token.");
      const action = await fetch("/api/ops/control", {
        method: "POST",
        credentials: "same-origin",
        signal: controller.signal,
        headers: { "Content-Type": "application/json", "X-Dor-Ops-Token": token },
        body: JSON.stringify({ action: "news.reset" }),
      });
      const body = await action.json();
      if (!action.ok) throw new Error(body.error || "Start fresh failed.");
      if (!disposed) {
        setConfirming(false);
        observe(body.news_reset ?? {});
      }
    } catch (failure) {
      if (!disposed) {
        setError(String(failure));
        setResetting(false);
      }
    }
  };

  onMount(() => {
    if (acknowledged > 0) {
      history.replaceState({ ...history.state, dorResetAt: acknowledged }, "");
    }
    void poll();
    const timer = setInterval(() => void poll(), 3000);
    onCleanup(() => {
      disposed = true;
      controller.abort();
      clearInterval(timer);
    });
  });

  return (
    <div class="start-fresh">
      <button class="text-btn" disabled={resetting()} onClick={() => setConfirming(true)}>
        {resetting() ? "Resetting…" : "Start fresh"}
      </button>
      <Show when={confirming()}>
        <div role="alert" class="reset-confirmation">
          <p>
            This permanently deletes all stored news, stories, links and history for everyone. This
            cannot be undone.
          </p>
          <button class="chip" onClick={() => setConfirming(false)} disabled={resetting()}>
            Cancel
          </button>{" "}
          <button class="chip" onClick={() => void reset()} disabled={resetting()}>
            Permanently delete and start fresh
          </button>
        </div>
      </Show>
      <Show when={since()}>
        <p class="feed-state">
          Started fresh at {localDateTime(since() * 1000)}{" "}
          <button
            class="text-btn"
            onClick={() => {
              const url = new URL(location.href);
              url.searchParams.delete("since");
              history.replaceState(history.state, "", url);
              setSince(0);
              location.reload();
            }}
          >
            Clear time filter
          </button>
        </p>
      </Show>
      <Show when={error()}>
        <p role="alert">{error()}</p>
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
