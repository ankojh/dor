import { AppHeader } from "../ui/app-header";
import { For, Show, createEffect, createMemo, createSignal, onCleanup, onMount } from "solid-js";
import {
  HistoryHTTPError,
  fetchHistoryPage,
  fetchRevisionDetail,
  type HistoryPage,
  type RelationEvent,
  type Relationship,
  type RevisionDetail,
  type RevisionSummary,
  type SnapshotArticle,
  type SnapshotLocation,
  type TimelineItem,
} from "./api";
import {
  boundedID,
  humanize,
  relationDirectionLabel,
  relationTypeLabel,
  safeInternalPath,
  shortID,
} from "../activity/model";
import { compactTime, localZone, refreshDisplayTimeEnvironment } from "../display-time";
import { SourceLink } from "../ui/source-link";
import { categoryColor, categoryLabel } from "../globe/encoding";

const NEWER_CHECK_MS = 12_000;
const MAX_HISTORY_PAGES = 5;

interface LocationState {
  story: string | null;
  revision: number | null;
  revisionInvalid: string | null;
  back: string | null;
  issue: string | null;
}

function readLocation(): LocationState {
  const params = new URLSearchParams(window.location.search);
  const rawStory = params.get("story");
  const rawRevision = params.get("revision");
  const story = boundedID(rawStory) ? rawStory : null;
  let revision: number | null = null;
  let revisionInvalid: string | null = null;
  const issues: string[] = [];
  if (rawStory && !story) issues.push("The story id in this link is not valid.");
  if (rawRevision) {
    const parsed = Number(rawRevision);
    if (Number.isSafeInteger(parsed) && parsed > 0) revision = parsed;
    else {
      revisionInvalid = rawRevision.slice(0, 40);
      issues.push("The revision in this link is not valid.");
    }
  }
  return {
    story,
    revision,
    revisionInvalid,
    back: safeInternalPath(params.get("back")),
    issue: issues.length ? issues.join(" ") : null,
  };
}

function hexColor(category: number): string {
  const rgb = categoryColor(category);
  return `#${rgb.map((value) => value.toString(16).padStart(2, "0")).join("")}`;
}

const PRECISIONS = ["Country", "Region", "City", "Street", "Point"];
const ROLES = ["Venue", "Origin", "Party", "Affected", "Mentioned"];

function precisionLabel(value: number): string {
  return PRECISIONS[value] ?? "Unknown";
}

function roleLabel(value: number): string {
  return ROLES[value] ?? "Mentioned";
}

function revisionKey(item: TimelineItem): string | null {
  if (item.kind === "revision" && item.revision) return `revision:${item.revision.revision}`;
  if (item.kind === "relation" && item.relation) return `relation:${item.relation.id}`;
  return null;
}

function timelineTime(item: TimelineItem): number {
  const value = item.revision?.recorded_at ?? item.relation?.recorded_at ?? "";
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

function dedupeTimeline(items: TimelineItem[]): TimelineItem[] {
  const seen = new Set<string>();
  const out: TimelineItem[] = [];
  for (const item of items) {
    const key = revisionKey(item);
    if (!key || seen.has(key)) continue;
    seen.add(key);
    out.push(item);
  }
  return out.sort(
    (a, b) =>
      timelineTime(a) - timelineTime(b) || (a.kind === b.kind ? 0 : a.kind === "revision" ? -1 : 1),
  );
}

function revisions(items: TimelineItem[]): RevisionSummary[] {
  return items
    .flatMap((item) => (item.kind === "revision" && item.revision ? [item.revision] : []))
    .sort((a, b) => a.revision - b.revision);
}

function relations(items: TimelineItem[]): RelationEvent[] {
  return items
    .flatMap((item) => (item.kind === "relation" && item.relation ? [item.relation] : []))
    .sort((a, b) => Date.parse(a.recorded_at) - Date.parse(b.recorded_at));
}

function actionLabel(action: string): string {
  switch (action) {
    case "added":
      return "Related story added";
    case "updated":
      return "Related story changed";
    case "removed":
      return "Related story removed";
    case "baseline":
      return "Relationship at capture baseline";
    default:
      return humanize(action || "relationship");
  }
}

function statusLabel(summary: RevisionSummary): string {
  if (summary.baseline) return "First captured state";
  if (summary.kind === "brief") return "Brief revision";
  if (summary.kind === "membership") return "Source membership";
  return `Revision ${summary.revision}`;
}

function placeName(value: string | undefined): string {
  if (!value) return "";
  if (value.startsWith("country:")) {
    try { return new Intl.DisplayNames(undefined, { type: "region" }).of(value.slice(8)) || value; }
    catch { return value.slice(8); }
  }
  return value;
}

function provenance(value: string): string {
  return ({ rule: "set by rules", rules: "set by rules", llm: "AI classified",
    generated: "AI generated", source_snippet: "source excerpt" } as Record<string, string>)[value.toLowerCase()] || humanize(value);
}

// Summaries expose actual captured differences. Never infer across missing or redacted points.
function changeChips(current: RevisionSummary, previous?: RevisionSummary): string[] {
  if (!previous || current.redacted || previous.redacted || current.changes.redacted) return [];
  const chips: string[] = [];
  const count = current.source_count - previous.source_count;
  if (count) chips.push(`${count > 0 ? "+" : "−"}${Math.abs(count)} source${Math.abs(count) === 1 ? "" : "s"}`);
  if (current.title && previous.title && current.title !== previous.title) chips.push("Headline changed");
  if (current.revision === previous.revision + 1 && current.changes.brief_changed) chips.push("Brief rewritten");
  if (current.primary_place && previous.primary_place && current.primary_place !== previous.primary_place)
    chips.push(`Place changed: ${placeName(current.primary_place)}`);
  if (current.category !== previous.category) chips.push("Category changed");
  return chips;
}

function ArticleRow(props: { article: SnapshotArticle; storyID: string }) {
  const processingHref = (): string => {
    const params = new URLSearchParams({ article: props.article.id, story: props.storyID });
    params.set("back", `${window.location.pathname}${window.location.search}`);
    return `/activity?${params.toString()}`;
  };
  return (
    <div class="evolution-source">
      <div class="evolution-source-head">
        <span class="cap">{props.article.source_name || props.article.source_id || "Source"}</span>
        <span class="activity-muted">
          published {compactTime(Date.parse(props.article.published_at))}
        </span>
      </div>
      <p class="evolution-source-title">{props.article.title || "Untitled source article"}</p>
      <div class="evolution-source-actions">
        <SourceLink
          url={props.article.url}
          publisher={props.article.source_name || props.article.source_id || "publisher"}
          title={props.article.title}
          original
        />
        <a class="text-btn" href={processingHref()}>
          How Dor processed this →
        </a>
      </div>
    </div>
  );
}

export function EvolutionPage() {
  const initial = readLocation();
  const [storyID, setStoryID] = createSignal<string | null>(initial.story);
  const [requestedRevision, setRequestedRevision] = createSignal<number | null>(initial.revision);
  const [revisionInvalid, setRevisionInvalid] = createSignal<string | null>(
    initial.revisionInvalid,
  );
  const [back, setBack] = createSignal<string | null>(initial.back);
  const [linkIssue, setLinkIssue] = createSignal<string | null>(initial.issue);

  const [items, setItems] = createSignal<TimelineItem[]>([]);
  const [page, setPage] = createSignal<HistoryPage | null>(null);
  const [historyLoading, setHistoryLoading] = createSignal(true);
  const [historyError, setHistoryError] = createSignal<string | null>(null);
  const [historyStale, setHistoryStale] = createSignal(false);
  const [historyTruncated, setHistoryTruncated] = createSignal(false);
  const [newerAvailable, setNewerAvailable] = createSignal(false);

  const [detail, setDetail] = createSignal<RevisionDetail | null>(null);
  const [detailLoading, setDetailLoading] = createSignal(false);
  const [detailError, setDetailError] = createSignal<string | null>(null);
  const [detailStale, setDetailStale] = createSignal(false);

  let destroyed = false;
  let historyGeneration = 0;
  let historyAbort: AbortController | null = null;
  let detailGeneration = 0;
  let detailAbort: AbortController | null = null;
  let newerAbort: AbortController | null = null;
  let lastHistoryKey = "";
  let lastDetailKey = "";

  const revisionsList = createMemo(() => revisions(items()));
  const relationsList = createMemo(() => relations(items()));
  const latestRevision = createMemo(() => revisionsList()[revisionsList().length - 1] ?? null);
  const selectedRevision = createMemo(() => {
    const requested = requestedRevision();
    if (requested != null) return requested;
    return latestRevision()?.revision ?? null;
  });
  const selectedSummary = createMemo(() => {
    const selected = selectedRevision();
    return selected == null
      ? null
      : (revisionsList().find((revision) => revision.revision === selected) ?? null);
  });
  const requestedMissing = createMemo(() => {
    const requested = requestedRevision();
    if (revisionInvalid()) return true;
    return (
      requested != null &&
      !historyLoading() &&
      !historyError() &&
      !revisionsList().some((revision) => revision.revision === requested)
    );
  });
  const previousSummary = createMemo(() => {
    const selected = selectedSummary();
    if (!selected) return null;
    let previous: RevisionSummary | null = null;
    for (const revision of revisionsList()) {
      if (revision.revision < selected.revision) previous = revision;
    }
    return previous;
  });
  const isHistorical = createMemo(() => requestedRevision() != null);

  const relationChanges = createMemo(() => {
    const selected = selectedSummary();
    if (!selected) return [];
    const previous = previousSummary();
    const from = previous ? Date.parse(previous.recorded_at) : Number.NEGATIVE_INFINITY;
    const to = isHistorical() ? Date.parse(selected.recorded_at) : Number.POSITIVE_INFINITY;
    return relationsList().filter((event) => {
      const when = Date.parse(event.recorded_at);
      return when > from && when <= to;
    });
  });

  // The latest retained story revision can predate relationship events. For
  // Current only, replay the retained relation timeline so a later removal is
  // not hidden by an older story snapshot. Historical selections always use
  // the server's as-of-revision relationships.
  const currentRelationships = createMemo<Relationship[]>(() => {
    const byPair = new Map<string, RelationEvent>();
    for (const event of relationsList()) {
      byPair.set(`${event.story_a}\u0000${event.story_b}`, event);
    }
    const out: Relationship[] = [];
    for (const event of byPair.values()) {
      if (event.action === "removed") continue;
      const relatedID = event.story_a === storyID() ? event.story_b : event.story_a;
      const relatedTitle = event.story_a === storyID() ? event.story_b_title : event.story_a_title;
      out.push({
        story_a: event.story_a,
        story_b: event.story_b,
        related_story_id: relatedID,
        related_title: relatedTitle,
        label_available: !event.labels_partial && Boolean(relatedTitle),
        generation: event.generation,
        type: event.type,
        direction: event.direction,
        confidence: event.confidence,
        strength: event.strength,
        unverified: event.unverified,
        observed_at: event.observed_at,
        recorded_at: event.recorded_at,
        redacted: event.redacted,
      });
    }
    return out.sort((a, b) => Date.parse(b.recorded_at) - Date.parse(a.recorded_at));
  });

  const globeHref = (targetStory?: string | null): string => {
    const destination = targetStory || storyID();
    const backPath = safeInternalPath(back());
    if (backPath) {
      try {
        const url = new URL(backPath, window.location.origin);
        const backStory =
          new URLSearchParams(url.hash.slice(1)).get("story") ?? url.searchParams.get("story");
        if (url.pathname === "/" && (!destination || !backStory || backStory === destination)) {
          return backPath;
        }
      } catch {
        // Fall through to a clean story URL.
      }
    }
    return destination ? `/?story=${encodeURIComponent(destination)}` : "/";
  };

  const processingHref = (): string => {
    const story = storyID();
    const params = new URLSearchParams();
    if (story) params.set("story", story);
    const here = `/evolution?${new URLSearchParams({
      ...(story ? { story } : {}),
      ...(requestedRevision() ? { revision: String(requestedRevision()) } : {}),
      ...(back() ? { back: back()! } : {}),
    }).toString()}`;
    params.set("back", here);
    return `/activity${params.toString() ? `?${params.toString()}` : ""}`;
  };

  const currentHref = (): string => {
    const params = new URLSearchParams();
    if (storyID()) params.set("story", storyID()!);
    if (revisionInvalid()) params.set("revision", revisionInvalid()!);
    else if (requestedRevision()) params.set("revision", String(requestedRevision()));
    if (back()) params.set("back", back()!);
    const search = params.toString();
    return `/evolution${search ? `?${search}` : ""}`;
  };

  const syncURL = (): void => {
    const next = currentHref();
    if (`${window.location.pathname}${window.location.search}` !== next) {
      window.history.replaceState(null, "", next);
    }
  };

  const errorMessage = (error: unknown): string => {
    if (error instanceof HistoryHTTPError) {
      if (error.status === 404) return "This story or revision is no longer retained.";
      if (error.status === 410) return "This history cursor is outside retention.";
      return `Story history returned ${error.status}.`;
    }
    return "Story history is unreachable.";
  };

  const loadHistory = async (showLoading = true): Promise<void> => {
    const story = storyID();
    historyGeneration++;
    historyAbort?.abort();
    const generation = historyGeneration;
    setNewerAvailable(false);
    setHistoryTruncated(false);
    if (!story) {
      setItems([]);
      setPage(null);
      setHistoryError(null);
      setHistoryLoading(false);
      return;
    }
    if (!boundedID(story)) {
      setItems([]);
      setPage(null);
      setHistoryError("This link does not contain a valid story id.");
      setHistoryLoading(false);
      return;
    }
    const controller = new AbortController();
    historyAbort = controller;
    if (showLoading) setHistoryLoading(true);
    setHistoryError(null);
    const collected: TimelineItem[] = [];
    let cursor = "";
    let lastPage: HistoryPage | null = null;
    try {
      for (let count = 0; count < MAX_HISTORY_PAGES; count++) {
        const result = await fetchHistoryPage(story, cursor, controller.signal);
        if (destroyed || generation !== historyGeneration) return;
        lastPage = result;
        if (!result.available) {
          setPage(result);
          setHistoryError(result.reason || "Durable story history is unavailable.");
          setHistoryLoading(false);
          return;
        }
        collected.push(...(result.items ?? []));
        if (!result.has_more || !result.next_cursor) break;
        cursor = result.next_cursor;
        if (count === MAX_HISTORY_PAGES - 1) setHistoryTruncated(true);
      }
      if (destroyed || generation !== historyGeneration) return;
      setPage(lastPage);
      setItems(dedupeTimeline(collected));
      setHistoryError(null);
      setHistoryStale(false);
    } catch (error) {
      if (controller.signal.aborted || destroyed || generation !== historyGeneration) return;
      if (items().length > 0) setHistoryStale(true);
      else setHistoryError(errorMessage(error));
    } finally {
      if (!destroyed && generation === historyGeneration) setHistoryLoading(false);
    }
  };

  const loadDetail = async (revision: number): Promise<void> => {
    const story = storyID();
    detailGeneration++;
    detailAbort?.abort();
    const generation = detailGeneration;
    if (!story) {
      setDetail(null);
      setDetailError(null);
      setDetailLoading(false);
      return;
    }
    const controller = new AbortController();
    detailAbort = controller;
    setDetailLoading(true);
    setDetailError(null);
    setDetailStale(false);
    try {
      const result = await fetchRevisionDetail(story, revision, controller.signal);
      if (destroyed || generation !== detailGeneration) return;
      setDetail(result);
      if (!result.available) {
        setDetailError(result.reason || "This retained revision is unavailable.");
      }
    } catch (error) {
      if (controller.signal.aborted || destroyed || generation !== detailGeneration) return;
      if (error instanceof HistoryHTTPError && error.status === 404) {
        setDetail(null);
      } else if (detail() && detail()?.revision.revision === revision) {
        setDetailStale(true);
      } else {
        setDetail(null);
      }
      setDetailError(errorMessage(error));
    } finally {
      if (!destroyed && generation === detailGeneration) setDetailLoading(false);
    }
  };

  const checkNewer = async (): Promise<void> => {
    const story = storyID();
    if (!story || !isHistorical() || document.hidden) return;
    newerAbort?.abort();
    const controller = new AbortController();
    newerAbort = controller;
    try {
      let cursor = "";
      let newestRevision = 0;
      let newestRecorded = 0;
      for (let count = 0; count < MAX_HISTORY_PAGES; count++) {
        const result = await fetchHistoryPage(story, cursor, controller.signal);
        if (destroyed || controller.signal.aborted || !result.available) return;
        for (const item of result.items ?? []) {
          if (item.kind === "revision" && item.revision) {
            newestRevision = Math.max(newestRevision, item.revision.revision);
          }
          newestRecorded = Math.max(newestRecorded, timelineTime(item));
        }
        if (!result.has_more || !result.next_cursor) break;
        cursor = result.next_cursor;
      }
      const latest = latestRevision();
      const latestTime = latest ? Date.parse(latest.recorded_at) : 0;
      if (
        newestRevision > (latest?.revision ?? 0) ||
        newestRecorded > (Number.isFinite(latestTime) ? latestTime : 0)
      ) {
        setNewerAvailable(true);
      }
    } catch {
      // A failed newer-check keeps the retained historical view unchanged.
    }
  };

  const selectCurrent = (): void => {
    setRequestedRevision(null);
    setRevisionInvalid(null);
    setLinkIssue(null);
    setNewerAvailable(false);
    setDetailError(null);
    setDetailStale(false);
    void loadHistory();
  };

  const selectRevision = (revision: number): void => {
    if (revision === requestedRevision() && !revisionInvalid()) return;
    setRevisionInvalid(null);
    setLinkIssue(null);
    setRequestedRevision(revision);
    setDetail(null);
    setDetailError(null);
    setDetailStale(false);
  };

  const showNewer = (): void => {
    setNewerAvailable(false);
    void loadHistory(false);
  };

  createEffect(() => {
    syncURL();
  });

  createEffect(() => {
    const key = storyID() ?? "";
    if (!lastHistoryKey) {
      lastHistoryKey = key;
      void loadHistory();
      return;
    }
    if (key === lastHistoryKey) return;
    lastHistoryKey = key;
    setRequestedRevision(null);
    setItems([]);
    setDetail(null);
    setDetailError(null);
    setPage(null);
    void loadHistory();
  });

  createEffect(() => {
    const revision = selectedRevision();
    const available = revisionsList().some((item) => item.revision === revision);
    const key = `${storyID() ?? ""}|${revision ?? ""}`;
    if (!available || revision == null) {
      // A deep-linked revision may become available after the timeline loads.
      lastDetailKey = "";
      setDetail(null);
      setDetailError(null);
      setDetailLoading(false);
      return;
    }
    if (key === lastDetailKey) return;
    lastDetailKey = key;
    void loadDetail(revision);
  });

  onMount(() => {
    const previousTitle = document.title;
    document.title = "Story evolution — Dor";
    const onCleanupTitle = () => {
      document.title = previousTitle;
    };
    onCleanup(onCleanupTitle);
    refreshDisplayTimeEnvironment();
    const timer = setInterval(() => {
      void checkNewer();
    }, NEWER_CHECK_MS);
    const onVisibility = () => {
      if (!document.hidden) {
        refreshDisplayTimeEnvironment();
        void checkNewer();
      }
    };
    const onPopState = () => {
      const state = readLocation();
      setStoryID(state.story);
      setRequestedRevision(state.revision);
      setRevisionInvalid(state.revisionInvalid);
      setBack(state.back);
      setLinkIssue(state.issue);
    };
    document.addEventListener("visibilitychange", onVisibility);
    window.addEventListener("popstate", onPopState);
    onCleanup(() => {
      destroyed = true;
      clearInterval(timer);
      historyAbort?.abort();
      detailAbort?.abort();
      newerAbort?.abort();
      document.removeEventListener("visibilitychange", onVisibility);
      window.removeEventListener("popstate", onPopState);
    });
  });

  onCleanup(() => {
    destroyed = true;
    historyAbort?.abort();
    detailAbort?.abort();
    newerAbort?.abort();
  });

  const activeDetail = createMemo(() =>
    detail() && selectedSummary() && detail()!.revision.revision === selectedSummary()!.revision
      ? detail()
      : null,
  );

  const displayedRelationships = createMemo<Relationship[]>(() =>
    isHistorical() ? (activeDetail()?.relationships ?? []) : currentRelationships(),
  );

  return (
    <div class="activity-page evolution-page">
      <AppHeader
        active="evolution"
        globeHref={globeHref()}
        processingHref={processingHref()}
        evolutionHref={currentHref()}
      />

      <main class="activity-shell">
        <section class="activity-intro" aria-labelledby="evolution-title">
          <div>
            <p class="cap">Story evolution</p>
            <h1 id="evolution-title">{latestRevision()?.title || "How this story evolved"}</h1>
            <Show when={latestRevision()}>{(latest) => (
              <div class="evolution-facts evolution-header-facts">
                <span class="pill pill--info" style={`color:${hexColor(latest().category)}`}>{categoryLabel(latest().category)}</span>
                <span>{latest().source_count} sources</span>
                <Show when={latest().primary_place}><span>{placeName(latest().primary_place)}</span></Show>
                <span>{activeDetail()?.snapshot.first_seen ? "First seen" : "First captured"} {compactTime(Date.parse(activeDetail()?.snapshot.first_seen || revisionsList()[0]?.recorded_at || ""))} → updated {compactTime(Date.parse(latest().recorded_at))} · {localZone(Date.parse(latest().recorded_at))}</span>
              </div>
            )}</Show>
            <p class="activity-lede">
              Each point shows what Dor knew at that moment.
            </p>
          </div>
          <Show when={isHistorical()}>
            <button type="button" class="chip primary" onClick={selectCurrent}>
              Return to current
            </button>
          </Show>
        </section>

        <Show when={linkIssue()}>
          {(message) => <div class="activity-notice warn">{message()}</div>}
        </Show>
        <Show when={!storyID()}>
          <div class="activity-empty selection">
            <p class="cap">No story selected</p>
            <h2>Choose a story</h2>
            <p>
              Open Story evolution from a selected story panel, or use a direct
              <code> /evolution?story=&lt;id&gt; </code> link. This page never substitutes a
              different story’s current state.
            </p>
            <a class="chip" href="/">
              Return to the globe
            </a>
          </div>
        </Show>

        <Show when={storyID()}>
          <details class="evolution-recording">
            <summary>How history is recorded</summary>
            <p>History is kept for {page()?.coverage.retention_hours ?? "—"} hours.
              Capture began {compactTime((page()?.coverage.capture_start ?? 0) * 1000)} · {localZone((page()?.coverage.capture_start ?? 0) * 1000)}.
              {page()?.coverage.baseline ? " The first captured state is retained." : " The first captured state may no longer be available."}
              Earlier states are never recreated from today's story or publication dates.</p>
            <p>Recent updates can take time to appear. When loading more history, Dor checks again for up to {page()?.late_recheck_limit ?? 10} updates from the previous {(page()?.overlap_ms ?? 5000) / 1000} seconds.
              Updates recorded later can still be missed, so this list may be incomplete.</p>
            <Show when={page()?.coverage.partial}><p>{page()?.coverage.partial_reason || "Some history is unavailable."}</p></Show>
            <Show when={historyTruncated()}><p>Only the first {MAX_HISTORY_PAGES} pages are loaded. Reload or use a revision link to see other retained points.</p></Show>
          </details>

          <Show when={historyError()}>
            {(message) => (
              <div class="activity-notice warn" role="status">
                <span>{message()}</span>
                <button type="button" class="text-btn" onClick={() => void loadHistory()}>
                  Retry
                </button>
              </div>
            )}
          </Show>
          <Show when={historyStale()}>
            <div class="activity-notice warn">
              History refresh failed; showing the last successful retained timeline.
            </div>
          </Show>
          <Show when={newerAvailable()}>
            <div class="activity-notice">
              <span>Newer updates are available. The selected historical state will not move.</span>
              <button type="button" class="text-btn" onClick={showNewer}>
                Load newer timeline
              </button>
            </div>
          </Show>

          <div class="evolution-layout">
            <aside class="activity-panel evolution-timeline" aria-label="Retained revisions">
              <div class="activity-panel-head">
                <div>
                  <h2>Recorded changes</h2>
                  <p class="activity-muted">
                    Only retained revisions and relationship events appear here.
                  </p>
                </div>
              </div>
              <div class="evolution-points">
                <button
                  type="button"
                  class={`evolution-point ${(!isHistorical() || requestedRevision() === latestRevision()?.revision) ? "selected" : ""}`}
                  aria-pressed={!isHistorical() || requestedRevision() === latestRevision()?.revision}
                  onClick={selectCurrent}
                >
                  <b>Current</b>
                  <span>{compactTime(Date.parse(latestRevision()?.recorded_at || ""))}</span>
                  <div class="evolution-change-chips"><For each={latestRevision() ? changeChips(latestRevision()!, revisionsList().at(-2)) : []}>{(chip) => <span class="pill pill--muted">{chip}</span>}</For></div>
                </button>
                <For each={[...items()].reverse()}>
                  {(item) => {
                    if (item.kind === "revision" && item.revision) {
                      const revision = item.revision;
                      if (revision.revision === latestRevision()?.revision) return null;
                      const previous = revisionsList().filter((point) => point.revision < revision.revision).at(-1);
                      const chips = changeChips(revision, previous);
                      return (
                        <button
                          type="button"
                          class={`evolution-point ${
                            requestedRevision() === revision.revision ? "selected" : ""
                          }`}
                          aria-pressed={requestedRevision() === revision.revision}
                          onClick={() => selectRevision(revision.revision)}
                        >
                          <Show when={chips.includes("Headline changed")}><b>{revision.title}</b></Show>
                          <div class="evolution-change-chips"><For each={chips}>{(chip) => <span class="pill pill--muted">{chip}</span>}</For></div>
                          <span>
                            {statusLabel(revision)} · {compactTime(Date.parse(revision.recorded_at))}
                          </span>
                          <Show when={revision.redacted}>
                            <em>
                              {revision.redaction_reason || "content withheld under current policy"}
                            </em>
                          </Show>
                        </button>
                      );
                    }
                    if (item.kind === "relation" && item.relation) {
                      const event = item.relation;
                      return (
                        <div class="evolution-point relation-point">
                          <span class="cap">{actionLabel(event.action)}</span>
                          <span>
                            {event.story_a_title || shortID(event.story_a)} →{" "}
                            {event.story_b_title || shortID(event.story_b)}
                          </span>
                          <span class="activity-muted">
                            {compactTime(Date.parse(event.recorded_at))}
                          </span>
                          <Show when={event.redacted}>
                            <em>Endpoint label withheld under current policy</em>
                          </Show>
                        </div>
                      );
                    }
                    return null;
                  }}
                </For>
              </div>
              <Show when={items().length === 0 && !historyLoading() && !historyError()}>
                <p class="activity-empty">
                  No retained story history. Capture begins when enabled; earlier knowledge is not
                  reconstructed from publication dates.
                </p>
              </Show>
            </aside>

            <section class="activity-panel evolution-main" aria-label="Selected recorded state">
              <Show when={requestedMissing()}>
                <div class="activity-empty selection">
                  <p class="cap">Revision unavailable</p>
                  <h2>
                    {revisionInvalid()
                      ? "This revision link is not valid"
                      : `Revision ${requestedRevision()} is not retained`}
                  </h2>
                  <p>
                    {revisionInvalid()
                      ? "Use a positive retained revision number."
                      : "It may have expired or been pruned."}{" "}
                    Current story content is not substituted under a historical label.
                  </p>
                  <button type="button" class="chip" onClick={selectCurrent}>
                    Return to current
                  </button>
                </div>
              </Show>

              <Show when={!requestedMissing()}>
                <Show when={historyError() && items().length === 0 && !historyLoading()}>
                  <div class="activity-empty selection">
                    <p class="cap">History unavailable</p>
                    <h2>Retained story history could not be read</h2>
                    <p>{historyError()}</p>
                    <p class="activity-muted">
                      No current story content is substituted. Try again or return to the globe.
                    </p>
                    <a class="chip" href={globeHref()}>
                      Open current story on the globe
                    </a>
                  </div>
                </Show>
                <Show when={(historyLoading() || detailLoading()) && !activeDetail()}>
                  <p class="activity-empty">Loading retained revision…</p>
                </Show>
                <Show when={detailError()}>
                  {(message) => (
                    <div class="activity-notice warn">
                      <span>{message()}</span>
                      <button type="button" class="text-btn" onClick={selectCurrent}>
                        Return to current
                      </button>
                    </div>
                  )}
                </Show>
                <Show when={detailStale()}>
                  <div class="activity-notice warn">
                    Revision refresh failed; showing the last successfully loaded retained state.
                  </div>
                </Show>

                <Show when={activeDetail()}>
                  {(data) => (
                    <div class="evolution-state">
                      <div class="evolution-selection-label">
                        <span class="pill pill--info">{isHistorical() ? `Revision ${data().revision.revision}` : "Current"}</span>
                        <span class="activity-muted">{compactTime(Date.parse(data().revision.recorded_at))}</span>
                      </div>
                      <Show when={data().partial || data().coverage.partial}>
                        <p class="activity-notice warn">{data().partial_reason || data().coverage.partial_reason || "This revision is partial."}</p>
                      </Show>

                      <Show when={data().redacted}>
                        <div class="activity-notice warn">
                          <span>
                            {data().redaction_reason ||
                              "Some retained content is withheld under current source policy."}
                          </span>
                        </div>
                      </Show>
                      <Show when={data().suppressed_articles}>
                        <p class="activity-note">
                          {data().suppressed_articles} captured source{" "}
                          {data().suppressed_articles === 1 ? "article is" : "articles are"}{" "}
                          currently suppressed and omitted from this view. Persisted history was not
                          edited.
                        </p>
                      </Show>

                      <section class="evolution-section">
                        <h3>What changed</h3>
                        <Show
                          when={previousSummary()}
                          fallback={
                            <p class="activity-note">
                              First captured state. No earlier retained revision exists for
                              comparison; earlier publication dates do not prove what Dor knew.
                            </p>
                          }
                        >
                          {(previous) => {
                            const changes = data().revision.revision === previous().revision + 1 &&
                              !data().redacted && !previous().redacted && !data().revision.changes.redacted
                              ? data().revision.changes : {};
                            return (
                              <>
                                <p class="activity-muted">
                                  Compared with revision {previous().revision} recorded{" "}
                                  {compactTime(Date.parse(previous().recorded_at))}.
                                </p>
                                <ul class="evolution-changes">
                                  <Show when={changes.title_changed}>
                                    <li>Story title changed.</li>
                                  </Show>
                                  <Show when={changes.brief_changed}>
                                    <li>Story brief changed.</li>
                                  </Show>
                                  <Show when={changes.category_changed}>
                                    <li>Category changed.</li>
                                  </Show>
                                  <Show when={changes.place_changed}>
                                    <li>Place or place weighting changed.</li>
                                  </Show>
                                  <Show when={changes.source_count_changed}>
                                    <li>Captured source count changed.</li>
                                  </Show>
                                  <Show when={changes.membership_changed}>
                                    <li>Source membership changed.</li>
                                  </Show>
                                  <For each={changes.sources_added ?? []}>
                                    {(article) => (
                                      <li class="evolution-added">+ Source joined: {article.title || shortID(article.id)}</li>
                                    )}
                                  </For>
                                  <For each={changes.sources_removed ?? []}>
                                    {(article) => (
                                      <li class="evolution-removed">
                                        − Source no longer in this revision:{" "}
                                        {article.title || shortID(article.id)}
                                      </li>
                                    )}
                                  </For>
                                  <For each={relationChanges()}>
                                    {(event) => (
                                      <li>
                                        {actionLabel(event.action)} ·{" "}
                                        {event.story_a_title || shortID(event.story_a)} →{" "}
                                        {event.story_b_title || shortID(event.story_b)}
                                        {event.unverified ? " · UNVERIFIED" : ""}
                                      </li>
                                    )}
                                  </For>
                                </ul>
                                <Show when={data().revision.changes.redacted}>
                                  <p class="activity-note">
                                    Some change details are withheld because captured sources are
                                    currently suppressed.
                                  </p>
                                </Show>
                                <Show when={data().revision.changes.truncated}>
                                  <p class="activity-note">
                                    Some source differences could not be included in this comparison.
                                  </p>
                                </Show>
                              </>
                            );
                          }}
                        </Show>
                      </section>

                      <div class="evolution-headline">
                        <span class="cap">
                          {data().snapshot.category_backend
                            ? `Category · ${provenance(data().snapshot.category_backend!)}`
                            : "Category"}
                        </span>
                        <h2>
                          {data().snapshot.title ||
                            (data().redacted ? "Title withheld" : "Untitled story")}
                        </h2>
                        <div class="evolution-facts">
                          <span style={`color:${hexColor(data().snapshot.category)}`}>
                            {data().redacted && !data().snapshot.category_backend
                              ? "Category withheld"
                              : categoryLabel(data().snapshot.category)}
                          </span>
                          <span>{data().snapshot.source_count} captured sources</span>
                          <Show when={placeName(data().snapshot.primary_loc)}>
                            <span>{placeName(data().snapshot.primary_loc)}</span>
                          </Show>
                          <Show
                            when={data().snapshot.place_degraded || data().snapshot.place_fallback}
                          >
                            <span class="approx">≈ APPROX place</span>
                          </Show>
                          <Show when={data().snapshot.articles_truncated}>
                            <span class="approx">source list truncated</span>
                          </Show>
                          <Show when={data().snapshot.locations_truncated}>
                            <span class="approx">place list truncated</span>
                          </Show>
                        </div>
                      </div>

                      <section class="evolution-section">
                        <h3>Brief at this point</h3>
                        <Show
                          when={data().snapshot.brief}
                          fallback={
                            <p class="activity-note">
                              {data().snapshot.brief_source === "suppressed"
                                ? "Brief withheld under current source-suppression policy."
                                : "No brief was recorded at this revision."}
                            </p>
                          }
                        >
                          {(brief) => (
                            <>
                              <p class="evolution-brief">{brief()}</p>
                              <p class="activity-muted">
                                {data().snapshot.brief_source === "generated"
                                  ? "Generated brief"
                                  : data().snapshot.brief_source === "source_snippet"
                                    ? "Source excerpt"
                                    : "Recorded brief"}
                                {data().snapshot.brief_model
                                  ? ` · ${data().snapshot.brief_model}`
                                  : ""}
                              </p>
                            </>
                          )}
                        </Show>
                      </section>

                      <div class="evolution-grid">
                        <section class="evolution-section">
                          <h3>Evidence at this point</h3>
                          <Show
                            when={(data().snapshot.articles ?? []).length > 0}
                            fallback={
                              <p class="activity-note">
                                {data().suppressed_articles
                                  ? "Source membership is withheld under current policy."
                                  : "No source articles were retained in this revision."}
                              </p>
                            }
                          >
                            <div class="evolution-sources">
                              <For each={data().snapshot.articles ?? []}>
                                {(article) => (
                                  <ArticleRow
                                    article={article}
                                    storyID={storyID() ?? data().story_id}
                                  />
                                )}
                              </For>
                            </div>
                          </Show>
                          <p class="activity-note">
                            Published times are source metadata. Story first seen{" "}
                            {compactTime(Date.parse(data().snapshot.first_seen))}; story updated{" "}
                            {compactTime(Date.parse(data().snapshot.updated_at))}; revision
                            recorded {compactTime(Date.parse(data().revision.recorded_at))}.
                          </p>
                        </section>

                        <section class="evolution-section">
                          <h3>Relationships at this point</h3>
                          <Show
                            when={displayedRelationships().length > 0}
                            fallback={
                              <p class="activity-note">
                                No relationship observations were retained at this revision. Absence
                                is not proof that no relationship existed.
                              </p>
                            }
                          >
                            <div class="evolution-relations">
                              <For each={displayedRelationships()}>
                                {(relationship) => (
                                  <div class="evolution-relation">
                                    <div class="activity-async-head">
                                      <span class="cap">
                                        {relationTypeLabel(relationship.type)} ·{" "}
                                        {relationDirectionLabel(relationship.direction)}
                                      </span>
                                      <Show when={relationship.unverified}>
                                        <span class="approx">UNVERIFIED</span>
                                      </Show>
                                    </div>
                                    <p>
                                      {relationship.label_available && relationship.related_title
                                        ? relationship.related_title
                                        : relationship.redacted
                                          ? "Related story label withheld under current policy"
                                          : "Captured related-story label unavailable"}
                                    </p>
                                    <p class="activity-muted">
                                      Recorded strength {relationship.strength.toFixed(2)} · not a
                                      calibrated probability. Generation {relationship.generation}.
                                    </p>
                                    <a
                                      class="text-btn"
                                      href={globeHref(relationship.related_story_id)}
                                    >
                                      Open current related story →
                                    </a>
                                  </div>
                                )}
                              </For>
                            </div>
                          </Show>
                          <Show
                            when={
                              data().relationships_truncated ||
                              (!isHistorical() && historyTruncated())
                            }
                          >
                            <p class="activity-note">
                              Some relationships may be missing because this view reached its history limit.
                            </p>
                          </Show>
                        </section>
                      </div>

                      <Show when={data().snapshot.locations?.length}>
                        <section class="evolution-section">
                          <h3>Places at this point</h3>
                          <div class="evolution-places">
                            <For each={data().snapshot.locations ?? []}>
                              {(place: SnapshotLocation) => (
                                <span class="evolution-place">
                                  <b>{placeName(place.name || place.place_id)}</b>
                                  <span>{roleLabel(place.role)}</span>
                                  <span>{precisionLabel(place.precision)}</span>
                                  <Show when={place.weight !== 1}>
                                    <span class="activity-muted">w {place.weight.toFixed(2)}</span>
                                  </Show>
                                </span>
                              )}
                            </For>
                          </div>
                        </section>
                      </Show>

                      <div class="evolution-navigation">
                        <button
                          type="button"
                          class="chip"
                          disabled={
                            !selectedSummary() ||
                            !revisionsList().some(
                              (revision) => revision.revision < (selectedSummary()?.revision ?? 0),
                            )
                          }
                          onClick={() => {
                            const selected = selectedSummary();
                            if (!selected) return;
                            const previous = [...revisionsList()]
                              .reverse()
                              .find((revision) => revision.revision < selected.revision);
                            if (previous) selectRevision(previous.revision);
                          }}
                        >
                          ← Previous revision
                        </button>
                        <button
                          type="button"
                          class="chip"
                          disabled={
                            !selectedSummary() ||
                            !revisionsList().some(
                              (revision) => revision.revision > (selectedSummary()?.revision ?? 0),
                            )
                          }
                          onClick={() => {
                            const selected = selectedSummary();
                            if (!selected) return;
                            const next = revisionsList().find(
                              (revision) => revision.revision > selected.revision,
                            );
                            if (next) selectRevision(next.revision);
                          }}
                        >
                          Next revision →
                        </button>
                        <Show when={isHistorical()}>
                          <button type="button" class="chip primary" onClick={selectCurrent}>
                            Return to current
                          </button>
                        </Show>
                        <a class="chip" href={processingHref()}>
                          Inspect processing →
                        </a>
                      </div>
                    </div>
                  )}
                </Show>
                <Show
                  when={
                    !historyLoading() &&
                    !detailLoading() &&
                    !historyError() &&
                    !detailError() &&
                    !activeDetail() &&
                    !requestedMissing() &&
                    revisionsList().length === 0
                  }
                >
                  <div class="activity-empty selection">
                    <p class="cap">No retained history</p>
                    <h2>No revision is available for this story</h2>
                    <p>
                      Capture begins when enabled. This page does not substitute current story
                      content or recreate an earlier state from publication dates.
                    </p>
                    <a class="chip" href={globeHref()}>
                      Open current story on the globe
                    </a>
                  </div>
                </Show>
              </Show>
            </section>
          </div>
        </Show>
      </main>
      <footer class="activity-footer">
        Story evolution shows Dor’s recorded knowledge. Source publication times may be earlier than when Dor first saw a story.
      </footer>
    </div>
  );
}
