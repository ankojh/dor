import { For, Show, createMemo } from "solid-js";
import type { ActivityOutcome } from "../activity/api";
import {
  processingArticleHref,
  type FollowPhase,
  type FollowStageView,
  type FollowState,
} from "./follow";

export type FollowTickerProps = {
  state: FollowState;
  onCancel: () => void;
  onFollowNext: () => void;
};

function phaseBadge(
  phase: FollowPhase,
  droppedOutcome?: ActivityOutcome,
): { label: string; cls: string } {
  switch (phase) {
    case "waiting":
      return { label: "Waiting", cls: "pill--info" };
    case "tracking":
      return { label: "Following", cls: "pill--info" };
    case "placed":
      return { label: "Placed", cls: "pill--info" };
    case "landed":
      return { label: "On globe", cls: "pill--ok" };
    case "dropped":
      return {
        label: "Dropped",
        cls: droppedOutcome === "terminal_failure" ? "pill--danger" : "pill--muted",
      };
    case "timed_out":
      return { label: "Timed out", cls: "pill--warn" };
    default:
      return { label: "Follow", cls: "pill--muted" };
  }
}

function outcomeBadge(outcome: ActivityOutcome, startOnly = false): { label: string; cls: string } {
  if (startOnly || outcome === "running") {
    return { label: "Running", cls: "pill--info" };
  }
  switch (outcome) {
    case "completed":
      return { label: "Completed", cls: "pill--ok" };
    case "completed_with_fallback":
      return { label: "Fallback", cls: "pill--warn" };
    case "retrying":
      return { label: "Retrying", cls: "pill--warn" };
    case "discarded":
      return { label: "Discarded", cls: "pill--muted" };
    case "terminal_failure":
      return { label: "Failed", cls: "pill--danger" };
    case "interrupted":
      return { label: "Interrupted", cls: "pill--warn" };
    case "skipped":
      return { label: "Skipped", cls: "pill--muted" };
    default:
      return { label: "Unknown", cls: "pill--muted" };
  }
}

function formatDuration(durationMs: number | null): string {
  if (durationMs === null || !Number.isFinite(durationMs)) return "—";
  if (durationMs >= 1000) return `${(durationMs / 1000).toFixed(1)} s`;
  return `${Math.round(durationMs)} ms`;
}

/**
 * Floating stage ticker for Follow-an-arrival mode. Positioned inside the
 * globe stage so it never covers #story-panel on desktop and sits above the
 * bottom sheet on phone viewports.
 */
export function FollowTicker(props: FollowTickerProps) {
  const badge = createMemo(() => phaseBadge(props.state.phase, props.state.dropped?.outcome));
  const revealedStages = createMemo<readonly FollowStageView[]>(() =>
    props.state.stages.slice(0, props.state.revealedStageCount),
  );
  const articleHref = createMemo(() => {
    const id = props.state.article?.queryId;
    return id ? processingArticleHref(id) : null;
  });

  return (
    <Show when={props.state.visible}>
      <aside class="follow-ticker glass" role="region" aria-label="Follow an arrival">
        <div class="follow-ticker-head">
          <div class="follow-ticker-status">
            <span class={`pill ${badge().cls}`}>{badge().label}</span>
            <Show when={props.state.article?.placeName}>
              {(place) => (
                <span class="follow-ticker-place" title={place()}>
                  {place()}
                </span>
              )}
            </Show>
          </div>
          <button
            type="button"
            class="text-btn follow-ticker-dismiss"
            onClick={() => props.onCancel()}
          >
            {props.state.active ? "Cancel" : "Close"}
          </button>
        </div>

        <Show when={props.state.article}>
          {(article) => (
            <div class="follow-ticker-article">
              <Show when={article().sourceName}>
                <span class="follow-ticker-source">{article().sourceName}</span>
              </Show>
              <span class="follow-ticker-title" title={article().title || "Incoming report"}>
                {article().title || "Incoming report"}
              </span>
            </div>
          )}
        </Show>

        <Show when={props.state.phase === "waiting"}>
          <p class="follow-ticker-note" role="status" aria-live="polite">
            Waiting for the next report to reach Normalize…
          </p>
        </Show>

        <Show when={revealedStages().length > 0}>
          <ol class="follow-stages" aria-label="Observed pipeline stages" aria-live="polite">
            <For each={revealedStages()}>
              {(stage) => {
                const status = outcomeBadge(stage.outcome, stage.startOnly);
                return (
                  <li class="follow-stage">
                    <div class="follow-stage-main">
                      <span class="follow-stage-label">{stage.label}</span>
                      <Show when={stage.detail}>
                        <span class="follow-stage-detail" title={stage.detail}>
                          {stage.detail}
                        </span>
                      </Show>
                    </div>
                    <div class="follow-stage-meta">
                      <Show when={stage.attribution}>
                        <span class="follow-stage-attr mono" title={stage.attribution}>
                          {stage.attribution}
                        </span>
                      </Show>
                      <span class={`pill ${status.cls}`}>{status.label}</span>
                      <span class="follow-stage-dur mono">{formatDuration(stage.durationMs)}</span>
                    </div>
                  </li>
                );
              }}
            </For>
          </ol>
        </Show>

        <Show when={props.state.phase === "landed"}>
          <div class="follow-banner follow-banner--landed" role="status" aria-live="polite">
            <span class="follow-banner-copy">
              Fetched → on globe in{" "}
              <strong class="mono">{(props.state.elapsedSeconds ?? 0).toFixed(1)} s</strong>
            </span>
            <Show when={articleHref()}>
              {(href) => (
                <a class="text-btn follow-link" href={href()}>
                  Open in Processing
                </a>
              )}
            </Show>
          </div>
        </Show>

        <Show when={props.state.later.length > 0}>
          <div class="follow-later">
            <span class="cap">Later</span>
            <ul class="follow-later-list" aria-label="Asynchronous follow-up stages">
              <For each={props.state.later}>
                {(item) => {
                  const status = outcomeBadge(item.outcome);
                  return (
                    <li class="follow-stage">
                      <div class="follow-stage-main">
                        <span class="follow-stage-label">{item.label}</span>
                      </div>
                      <div class="follow-stage-meta">
                        <Show when={item.attribution}>
                          <span class="follow-stage-attr mono" title={item.attribution}>
                            {item.attribution}
                          </span>
                        </Show>
                        <span class={`pill ${status.cls}`}>{status.label}</span>
                        <span class="follow-stage-dur mono">{formatDuration(item.durationMs)}</span>
                      </div>
                    </li>
                  );
                }}
              </For>
            </ul>
          </div>
        </Show>

        <Show when={props.state.phase === "dropped" && props.state.dropped}>
          {(dropped) => (
            <div class="follow-banner follow-banner--dropped" role="status" aria-live="polite">
              <div class="follow-banner-text">
                <strong>
                  Stopped at {dropped().stageLabel} · {dropped().outcomeLabel}
                </strong>
                <span class="follow-banner-sub">{dropped().reasonText}</span>
              </div>
              <div class="follow-banner-actions">
                <button type="button" class="chip primary" onClick={() => props.onFollowNext()}>
                  Follow next
                </button>
                <Show when={articleHref()}>
                  {(href) => (
                    <a class="text-btn follow-link" href={href()}>
                      Open in Processing
                    </a>
                  )}
                </Show>
              </div>
            </div>
          )}
        </Show>

        <Show when={props.state.phase === "timed_out"}>
          <div class="follow-banner follow-banner--timeout" role="status" aria-live="polite">
            <div class="follow-banner-text">
              <strong>
                {props.state.timeoutKind === "waiting"
                  ? "No new reports right now"
                  : "Still processing"}
              </strong>
              <span class="follow-banner-sub">
                {props.state.timeoutKind === "waiting"
                  ? "No incoming article reached Normalize within 2 minutes."
                  : "This report has not landed on the globe yet."}
              </span>
            </div>
            <div class="follow-banner-actions">
              <button type="button" class="chip primary" onClick={() => props.onFollowNext()}>
                Follow next
              </button>
              <Show when={props.state.timeoutKind === "tracking" && articleHref()}>
                {(href) => (
                  <a class="text-btn follow-link" href={href()}>
                    Open in Processing
                  </a>
                )}
              </Show>
            </div>
          </div>
        </Show>
      </aside>
    </Show>
  );
}
