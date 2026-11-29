import { StatePanel } from "../ui/state-panel";
import { HistoryStart } from "../ui/start-fresh";
import { AppHeader } from "../ui/app-header";
import { For, Show, createEffect, createMemo, createSignal, onCleanup, onMount } from "solid-js";
import {
  ActivityHTTPError,
  fetchActivityPage,
  fetchArticleActivity,
  fetchStoryActivity,
  type ActivityCoverage,
  type ActivityEvent,
  type ActivityPage,
  type ArticleActivity,
  type StoryActivity,
} from "./api";
import {
  ASYNC_STAGES,
  EXPECTED_ARTICLE_STAGES,
  MAX_LIST_EVENTS,
  MAX_PENDING_EVENTS,
  OUTCOME_IDS,
  STAGE_IDS,
  boundedID,
  eventModelLabel,
  groupStages,
  humanSummaryKey,
  mergeEventLists,
  outcomeLabel,
  outcomeView,
  relationDirectionLabel,
  relationTypeLabel,
  reportRows,
  safeInternalPath,
  shortID,
  stageInfo,
  storyArticleChoices,
  summaryEntries,
  type OutcomeView,
  type StageGroup,
  type ReportRow,
} from "./model";
import { compactTime, localTime, refreshDisplayTimeEnvironment } from "../display-time";
import { SourceLink, safeArticleURL } from "../ui/source-link";
import { displaySourceName } from "../live/source-names";

function plainReason(reason?: string): string {
  if (!reason) return "Not recorded";
  if (reason === "location_fallback") return "Used a fallback location";
  return reason.replace(/_/g, " ").replace(/^./, (letter) => letter.toUpperCase());
}

const POLL_MS = 2_000;
const HIDDEN_POLL_MS = 15_000;
const FAILURE_POLL_MAX_MS = 15_000;

type Connection = "loading" | "live" | "reconnecting" | "unavailable";

interface LocationState {
  article: string | null;
  story: string | null;
  stage: string;
  outcome: string;
  query: string;
  back: string | null;
  issue: string | null;
}

function readLocation(): LocationState {
  const params = new URLSearchParams(window.location.search);
  const rawArticle = params.get("article");
  const rawStory = params.get("story");
  const article = boundedID(rawArticle) ? rawArticle : null;
  const story = boundedID(rawStory) ? rawStory : null;
  const issues: string[] = [];
  if (rawArticle && !article) issues.push("The report id in this link is not valid.");
  if (rawStory && !story) issues.push("The story id in this link is not valid.");
  const stage = params.get("stage") ?? "";
  const outcome = params.get("outcome") ?? "";
  return {
    article,
    story,
    stage: STAGE_IDS.includes(stage) ? stage : "",
    outcome: (OUTCOME_IDS as string[]).includes(outcome) ? outcome : "",
    query: (params.get("q") ?? "").slice(0, 80),
    back: safeInternalPath(params.get("back")),
    issue: issues.length ? issues.join(" ") : null,
  };
}

function StatusPill(props: { view: OutcomeView }) {
  return <span class={`pill pill--${props.view.tone === "bad" ? "danger" : props.view.tone}`}>{props.view.label}</span>;
}

function CoverageBox(props: { coverage: ActivityCoverage; serverTime: number }) {
  return (
    <details class="activity-coverage">
      <summary>Capture coverage &amp; limits</summary>
      <div class="activity-coverage-body">
        <Show
          when={props.coverage.available}
          fallback={
            <p class="activity-note">
              {props.coverage.reason ||
                "Durable processing activity is not available for this process."}
            </p>
          }
        >
          <dl>
            <dt>Retained</dt>
            <dd>{props.coverage.retention_hours} hours</dd>
            <dt>Capture start</dt>
            <dd>
              {props.coverage.capture_start
                ? compactTime(props.coverage.capture_start * 1000)
                : "No saved events"}
            </dd>
            <dt>This process</dt>
            <dd>
              {props.coverage.recorder_enabled
                ? "Recording enabled"
                : props.coverage.recorder_reason || "Recording disabled"}
            </dd>
            <dt>Queue</dt>
            <dd>{props.coverage.queue_depth} buffered</dd>
            <dt>Capture health</dt>
            <dd>
              {props.coverage.partial
                ? props.coverage.partial_reason || "Partial coverage"
                : `${props.coverage.dropped} dropped · ${props.coverage.write_errors} write errors`}
            </dd>
            <dt>Server time</dt>
            <dd>{localTime(props.serverTime * 1000)}</dd>
          </dl>
          <p class="activity-note">
            Recorder counters describe this process. Other processes contribute through the same
            durable table. Gaps are explicit; a recent response is not proof that a source pipeline
            is working. Pages advance on a commit-time keyset with a bounded five-second, ten-event
            late-commit recheck, so duplicate ids can repeat but forward progress is guaranteed;
            this is not a claim of lossless delivery for arbitrarily late commits.
          </p>
        </Show>
      </div>
    </details>
  );
}

function StageButton(props: { group: StageGroup; selected: boolean; onSelect: () => void }) {
  const view = () => outcomeView(props.group.latest, props.group.startOnly);
  const compactView = () => ({
    ...view(),
    label: props.group.startOnly
      ? "Started · unconfirmed"
      : props.group.latest.outcome === "completed_with_fallback"
        ? "Done · fallback"
        : view().label,
  });
  return (
    <button
      type="button"
      class={`activity-stage ${props.selected ? "selected" : ""}`}
      aria-pressed={props.selected}
      onClick={props.onSelect}
    >
      <span class="activity-stage-head">
        <span class="activity-stage-title">{props.group.stage === "embed" ? "Semantic vector" : props.group.label}</span>
        <StatusPill view={compactView()} />
      </span>
      <span class="activity-stage-meta">
        {props.group.attempts > 1 ? `${props.group.attempts} attempts` : ""}
      </span>
      <span class="activity-stage-duration">
        {props.group.latest.duration_ms !== undefined ? `${props.group.latest.duration_ms} ms` : "—"}
      </span>
    </button>
  );
}

function EventDetail(props: {
  event: ActivityEvent;
  copied: string | null;
  onCopy: (value: string, label: string) => void;
}) {
  const view = () => outcomeView(props.event);
  return (
    <div class="activity-event">
      <div class="activity-event-head">
        <StatusPill view={view()} />
        <span class="cap">{props.event.kind.replace(/_/g, " ")}</span>
        <span class="activity-muted">{localTime(Date.parse(props.event.occurred_at))}</span>
      </div>
      <dl>
        <Show when={props.event.duration_ms !== undefined}>
          <dt>Measured duration</dt>
          <dd>{props.event.duration_ms} ms</dd>
        </Show>
        <dt>Backend / model</dt>
        <dd>{eventModelLabel(props.event)}</dd>
        <Show when={props.event.reason_code}>
          <dt>Reason</dt>
          <dd>{plainReason(props.event.reason_code)}</dd>
        </Show>
        <Show when={props.event.attempt || props.event.delivery}>
          <dt>Delivery / attempt</dt>
          <dd>
            {props.event.delivery ?? 0} / {props.event.attempt ?? 0}
          </dd>
        </Show>
      </dl>
      <Show when={summaryEntries(props.event).length > 0}>
        <dl class="activity-summary">
          <For each={summaryEntries(props.event)}>
            {([key, value]) => (
              <>
                <dt>{humanSummaryKey(key)}</dt>
                <dd class="mono">{value}</dd>
              </>
            )}
          </For>
        </dl>
      </Show>
      <details class="activity-ids">
        <summary>Identifiers for copying</summary>
        <div class="activity-id-grid">
          <For
            each={[
              ["Stage", props.event.stage],
              ["Reason", props.event.reason_code],
              ["Event", props.event.id],
              ["Message", props.event.input_message_id],
              ["Raw article", props.event.raw_article_id],
              ["Canonical article", props.event.canonical_article_id],
              ["Story", props.event.story_id],
              ["Related story", props.event.related_story_id],
              ["Stream", props.event.stream_domain],
            ].filter((entry): entry is [string, string] => Boolean(entry[1]))}
          >
            {([label, value]) => (
              <div class="activity-id-row">
                <span class="cap">{label}</span>
                <code>{shortID(value)}</code>
                <button
                  type="button"
                  class="text-btn activity-copy"
                  onClick={() => props.onCopy(value, label)}
                >
                  {props.copied === label ? "Copied" : "Copy"}
                </button>
              </div>
            )}
          </For>
        </div>
      </details>
    </div>
  );
}

export function ActivityPage() {
  const initial = readLocation();
  const [selectedArticle, setSelectedArticle] = createSignal<string | null>(initial.article);
  const [selectedStory, setSelectedStory] = createSignal<string | null>(initial.story);
  const [stageFilter, setStageFilter] = createSignal(initial.stage);
  const [outcomeFilter, setOutcomeFilter] = createSignal(initial.outcome);
  const [searchText, setSearchText] = createSignal(initial.query);
  const [query, setQuery] = createSignal(initial.query);
  const [back, setBack] = createSignal<string | null>(initial.back);
  const [linkIssue, setLinkIssue] = createSignal<string | null>(initial.issue);

  const [page, setPage] = createSignal<ActivityPage | null>(null);
  const [listEvents, setListEvents] = createSignal<ActivityEvent[]>([]);
  const [pendingEvents, setPendingEvents] = createSignal<ActivityEvent[]>([]);
  const [cursor, setCursor] = createSignal("");
  const [paused, setPaused] = createSignal(false);
  const [pointerInList, setPointerInList] = createSignal(false);
  const [focusInList, setFocusInList] = createSignal(false);
  const listHeld = () => paused() || pointerInList() || focusInList();
  let autoSelect = !initial.article && !initial.story && !initial.issue;
  const [pendingOverflow, setPendingOverflow] = createSignal(false);
  const [connection, setConnection] = createSignal<Connection>("loading");
  const [notice, setNotice] = createSignal<string | null>(null);
  const [lastSuccessAt, setLastSuccessAt] = createSignal<number | null>(null);
  const [nowMs, setNowMs] = createSignal(Date.now());

  const [articleData, setArticleData] = createSignal<ArticleActivity | null>(null);
  const [articleLoading, setArticleLoading] = createSignal(false);
  const [articleError, setArticleError] = createSignal<string | null>(null);
  const [storyData, setStoryData] = createSignal<StoryActivity | null>(null);
  const [storyLoading, setStoryLoading] = createSignal(false);
  const [storyError, setStoryError] = createSignal<string | null>(null);

  const [selectedStage, setSelectedStage] = createSignal<string | null>(null);
  const [copied, setCopied] = createSignal<string | null>(null);

  let destroyed = false;
  let pollTimer: ReturnType<typeof setTimeout> | null = null;
  let pollAbort: AbortController | null = null;
  let pollGeneration = 0;
  let polling = false;
  let failureCount = 0;
  let articleAbort: AbortController | null = null;
  let articleGeneration = 0;
  let storyAbort: AbortController | null = null;
  let storyGeneration = 0;
  let lastFilterKey = "";
  let lastSelectionKey = "";

  const listRows = createMemo(() => {
    const knownStory = reportRows(storyData()?.events ?? []).find((row) => !row.articleID && row.title !== "Story update");
    return reportRows(listEvents()).map((row) =>
      !row.articleID && row.title === "Story update" && row.storyID === knownStory?.storyID
        ? { ...row, title: knownStory.title } : row,
    );
  });
  const pendingCount = createMemo(() => pendingEvents().length);
  const newReportCount = createMemo(() => {
    const visible = new Set(listRows().map((row) => row.key));
    return reportRows(pendingEvents()).filter((row) => !visible.has(row.key)).length;
  });
  const rowBatches = createMemo(() => {
    const batches: { starting: boolean; relinking: boolean; rows: ReportRow[] }[] = [];
    for (const row of listRows()) {
      const starting = row.title === "Untitled report" && !row.source && !row.latest.source_id && row.startOnly;
      const relinking = !row.articleID && row.latest.stage === "relation";
      const previous = batches[batches.length - 1];
      if ((starting && previous?.starting) || (relinking && previous?.relinking)) previous!.rows.push(row);
      else batches.push({ starting, relinking, rows: [row] });
    }
    return batches;
  });
  const coverage = createMemo(() => page()?.coverage);
  const selectedRow = createMemo(() =>
    listRows().find((row) => row.articleID === selectedArticle()),
  );

  const articleEvents = createMemo(() => articleData()?.events ?? []);
  const articleGroups = createMemo(() => groupStages(articleEvents()));
  const storyEvents = createMemo(() => storyData()?.events ?? []);
  const storyGroups = createMemo(() => groupStages(storyEvents()));
  const storyChoices = createMemo(() => storyArticleChoices(storyEvents()));
  const activeGroups = createMemo(() => (selectedArticle() ? articleGroups() : storyGroups()));
  const selectedGroup = createMemo(() => {
    const stage = selectedStage();
    return activeGroups().find((group) => group.stage === stage) ?? null;
  });

  const selectedArticleTitle = createMemo(() => {
    const direct = articleData()?.title;
    if (direct) return direct;
    const fromEvent = [...articleEvents()].reverse().find((event) => event.title)?.title;
    if (fromEvent) return fromEvent;
    return selectedRow()?.title || "Untitled report";
  });
  const selectedArticleURL = createMemo(
    () =>
      articleData()?.url ||
      selectedRow()?.url ||
      [...articleEvents()].reverse().find((event) => event.url)?.url ||
      "",
  );
  const selectedArticleSource = createMemo(
    () =>
      articleData()?.source_name ||
      articleData()?.source_id ||
      selectedRow()?.source ||
      [...articleEvents()].reverse().find((event) => event.source_name)?.source_name ||
      "",
  );
  const selectedStoryID = createMemo(() => {
    const direct = selectedStory();
    if (direct) return direct;
    return articleData()?.story_id || selectedRow()?.storyID || "";
  });

  const asyncEvents = createMemo(() => {
    const seen = new Set<string>();
    const out: ActivityEvent[] = [];
    for (const event of [...storyEvents(), ...articleEvents()]) {
      if (!ASYNC_STAGES.has(event.stage) || seen.has(event.id)) continue;
      seen.add(event.id);
      out.push(event);
    }
    return out.sort((a, b) => Date.parse(a.occurred_at) - Date.parse(b.occurred_at));
  });

  const connectionText = createMemo(() => {
    if (connection() === "loading") return "Connecting";
    if (connection() === "unavailable") return "Activity unavailable";
    if (connection() === "reconnecting") return "Reconnecting · keeping the last useful data";
    if (coverage()?.partial) return "Live · partial capture";
    if (paused()) return "Paused";
    if (listRows().length === 0) return "Live · no recent reports";
    return "Live";
  });

  const freshnessText = createMemo(() => {
    const at = lastSuccessAt();
    if (!at) return "No successful server update yet";
    const age = Math.max(0, Math.round((nowMs() - at) / 1000));
    const when = localTime(at, nowMs());
    return `Last server update ${when} · ${age}s ago`;
  });

  const listCapReached = createMemo(() => listEvents().length >= MAX_LIST_EVENTS);
  const pendingCapReached = createMemo(() => pendingEvents().length >= MAX_PENDING_EVENTS);

  createEffect(() => {
    if (pendingEvents().length >= MAX_PENDING_EVENTS) setPendingOverflow(true);
  });

  const evolutionHref = (storyId: string | null): string => {
    const params = new URLSearchParams();
    if (storyId) params.set("story", storyId);
    params.set("back", `${window.location.pathname}${window.location.search}`);
    return `/evolution?${params.toString()}`;
  };

  const globeHref = (storyId?: string | null): string => {
    const destinationStory = storyId || selectedStoryID() || selectedStory();
    const backPath = safeInternalPath(back());
    if (backPath) {
      try {
        const url = new URL(backPath, window.location.origin);
        const backStory =
          new URLSearchParams(url.hash.slice(1)).get("story") ?? url.searchParams.get("story");
        if (
          url.pathname === "/" &&
          (!destinationStory || !backStory || backStory === destinationStory)
        ) {
          return backPath;
        }
      } catch {
        // Fall through to a clean story URL.
      }
    }
    return destinationStory ? `/?story=${encodeURIComponent(destinationStory)}` : "/";
  };

  const currentHref = (): string => {
    const params = new URLSearchParams();
    if (selectedArticle()) params.set("article", selectedArticle()!);
    if (selectedStory()) params.set("story", selectedStory()!);
    if (stageFilter()) params.set("stage", stageFilter());
    if (outcomeFilter()) params.set("outcome", outcomeFilter());
    if (query()) params.set("q", query());
    if (back()) params.set("back", back()!);
    const search = params.toString();
    return `/activity${search ? `?${search}` : ""}`;
  };

  const syncURL = (): void => {
    const next = currentHref();
    if (`${window.location.pathname}${window.location.search}` !== next) {
      window.history.replaceState(null, "", next);
    }
  };

  const apiMessage = (err: unknown): string => {
    if (err instanceof ActivityHTTPError) {
      if (err.status === 400) return "This request is not valid for the activity API.";
      if (err.status === 410) return "This cursor is outside the retained activity window.";
      return `The activity API returned ${err.status}.`;
    }
    return "The activity API is unreachable.";
  };

  const schedulePoll = (delay: number): void => {
    if (destroyed) return;
    if (pollTimer !== null) clearTimeout(pollTimer);
    pollTimer = setTimeout(() => {
      pollTimer = null;
      void runPoll(false);
    }, delay);
  };

  const resetFeed = (): void => {
    pollGeneration++;
    pollAbort?.abort();
    if (pollTimer !== null) {
      clearTimeout(pollTimer);
      pollTimer = null;
    }
    setListEvents([]);
    setPendingEvents([]);
    setPendingOverflow(false);
    setCursor("");
    setNotice(null);
    failureCount = 0;
    void runPoll(true);
  };

  const runPoll = async (reset: boolean): Promise<void> => {
    if (destroyed) return;
    if (polling && !reset) {
      schedulePoll(POLL_MS);
      return;
    }
    polling = true;
    if (reset) {
      pollGeneration++;
      pollAbort?.abort();
      setListEvents([]);
      setPendingEvents([]);
      setPendingOverflow(false);
      setCursor("");
      setPage(null);
      setConnection("loading");
    }
    const generation = pollGeneration;
    const currentCursor = reset ? "" : cursor();
    const controller = new AbortController();
    pollAbort = controller;
    let delay = document.hidden ? HIDDEN_POLL_MS : POLL_MS;
    try {
      const result = await fetchActivityPage(
        {
          tail: !currentCursor,
          cursor: currentCursor || undefined,
          stage: stageFilter() || undefined,
          outcome: outcomeFilter() || undefined,
          q: query() || undefined,
          limit: 50,
        },
        controller.signal,
      );
      if (destroyed || generation !== pollGeneration) return;
      setPage(result);
      setLastSuccessAt(Date.now());
      if (!result.available) {
        setConnection("unavailable");
        setNotice(result.reason || "Processing activity is unavailable.");
        delay = 10_000;
        return;
      }
      failureCount = 0;
      if (listHeld()) {
        setPendingEvents((previous) =>
          mergeEventLists(previous, result.events ?? [], MAX_PENDING_EVENTS),
        );
      } else {
        setListEvents((previous) =>
          mergeEventLists(previous, result.events ?? [], MAX_LIST_EVENTS),
        );
      }
      if (result.next_cursor) setCursor(result.next_cursor);
      setConnection("live");
      setNotice(null);
    } catch (err) {
      if (controller.signal.aborted || destroyed || generation !== pollGeneration) return;
      if (err instanceof ActivityHTTPError && err.status === 410) {
        setNotice("The previous cursor expired. Reset to the newest retained activity.");
        pollGeneration++;
        void runPoll(true);
        return;
      }
      failureCount++;
      setConnection(lastSuccessAt() === null ? "unavailable" : "reconnecting");
      setNotice(apiMessage(err));
      delay = Math.min(POLL_MS * 2 ** Math.min(failureCount, 3), FAILURE_POLL_MAX_MS);
    } finally {
      if (!destroyed && generation === pollGeneration) {
        polling = false;
        schedulePoll(delay);
      }
    }
  };

  const loadArticle = async (id: string | null): Promise<void> => {
    articleGeneration++;
    articleAbort?.abort();
    const generation = articleGeneration;
    if (!id) {
      setArticleData(null);
      setArticleError(null);
      setArticleLoading(false);
      return;
    }
    if (!boundedID(id)) {
      setArticleData(null);
      setArticleLoading(false);
      setArticleError("This link does not contain a valid report id.");
      return;
    }
    const controller = new AbortController();
    articleAbort = controller;
    setArticleLoading(true);
    setArticleError(null);
    try {
      const result = await fetchArticleActivity(id, controller.signal);
      if (destroyed || generation !== articleGeneration) return;
      setArticleData(result);
      if (result.story_id && !selectedStory()) setSelectedStory(result.story_id);
    } catch (err) {
      if (controller.signal.aborted || destroyed || generation !== articleGeneration) return;
      setArticleData(null);
      setArticleError(apiMessage(err));
    } finally {
      if (!destroyed && generation === articleGeneration) setArticleLoading(false);
    }
  };

  const loadStory = async (id: string | null): Promise<void> => {
    storyGeneration++;
    storyAbort?.abort();
    const generation = storyGeneration;
    if (!id) {
      setStoryData(null);
      setStoryError(null);
      setStoryLoading(false);
      return;
    }
    if (!boundedID(id)) {
      setStoryData(null);
      setStoryLoading(false);
      setStoryError("This link does not contain a valid story id.");
      return;
    }
    const controller = new AbortController();
    storyAbort = controller;
    setStoryLoading(true);
    setStoryError(null);
    try {
      const result = await fetchStoryActivity(id, controller.signal);
      if (destroyed || generation !== storyGeneration) return;
      setStoryData(result);
    } catch (err) {
      if (controller.signal.aborted || destroyed || generation !== storyGeneration) return;
      setStoryData(null);
      setStoryError(apiMessage(err));
    } finally {
      if (!destroyed && generation === storyGeneration) setStoryLoading(false);
    }
  };

  const copyValue = (value: string, label: string): void => {
    void navigator.clipboard
      ?.writeText(value)
      .then(() => {
        setCopied(label);
        setTimeout(() => setCopied(null), 1_500);
      })
      .catch(() => {
        setCopied("unavailable");
      });
  };

  const selectReport = (articleID: string, storyID?: string): void => {
    setSelectedArticle(articleID || null);
    if (storyID) setSelectedStory(storyID);
    setLinkIssue(null);
  };

  const showNew = (resume = false): void => {
    const overflowed = pendingOverflow();
    if (pendingCount() > 0) {
      setListEvents((previous) => mergeEventLists(previous, pendingEvents(), MAX_LIST_EVENTS));
      setPendingEvents([]);
    }
    if (overflowed) {
      setNotice(
        "The paused buffer reached its bound. Oldest unseen events may have been dropped; use the filters or a direct report link to inspect retained work.",
      );
    }
    setPendingOverflow(false);
    if (resume) setPaused(false);
  };

  const togglePause = (): void => {
    if (paused()) {
      showNew(true);
    } else {
      setPaused(true);
    }
  };

  createEffect(() => {
    if (!listHeld() && pendingEvents().length > 0) showNew();
  });

  createEffect(() => {
    if (!autoSelect || selectedArticle() || selectedStory()) return;
    const newest = listRows().find((row) => row.articleID && row.title !== "Untitled report");
    if (newest) {
      autoSelect = false;
      selectReport(newest.articleID, newest.storyID);
    }
  });

  createEffect(() => {
    syncURL();
  });

  createEffect(() => {
    const text = searchText();
    const timer = setTimeout(() => setQuery(text.trim()), 300);
    onCleanup(() => clearTimeout(timer));
  });

  createEffect(() => {
    const key = `${stageFilter()}|${outcomeFilter()}|${query()}`;
    if (!lastFilterKey) {
      lastFilterKey = key;
      return;
    }
    if (key === lastFilterKey) return;
    lastFilterKey = key;
    resetFeed();
  });

  createEffect(() => {
    const key = `${selectedArticle() ?? ""}|${selectedStory() ?? ""}`;
    if (!lastSelectionKey) {
      lastSelectionKey = key;
      void loadArticle(selectedArticle());
      void loadStory(selectedStory());
      return;
    }
    if (key === lastSelectionKey) return;
    lastSelectionKey = key;
    void loadArticle(selectedArticle());
    void loadStory(selectedStory());
  });

  createEffect(() => {
    const groups = activeGroups();
    const current = selectedStage();
    if (current && groups.some((group) => group.stage === current)) return;
    setSelectedStage(groups[0]?.stage ?? null);
  });

  onMount(() => {
    const previousTitle = document.title;
    document.title = "How Dor processes reports — Dor";
    onCleanup(() => {
      document.title = previousTitle;
    });
    refreshDisplayTimeEnvironment();
    void runPoll(true);
    const clock = setInterval(() => setNowMs(Date.now()), 1_000);
    const onVisibility = () => {
      if (document.hidden) return;
      refreshDisplayTimeEnvironment();
      if (pollTimer !== null) clearTimeout(pollTimer);
      pollTimer = null;
      void runPoll(false);
    };
    const onPopState = () => {
      const state = readLocation();
      autoSelect = false;
      setSelectedArticle(state.article);
      setSelectedStory(state.story);
      setStageFilter(state.stage);
      setOutcomeFilter(state.outcome);
      setSearchText(state.query);
      setQuery(state.query);
      setBack(state.back);
      setLinkIssue(state.issue);
    };
    document.addEventListener("visibilitychange", onVisibility);
    window.addEventListener("popstate", onPopState);
    onCleanup(() => {
      destroyed = true;
      clearInterval(clock);
      if (pollTimer !== null) clearTimeout(pollTimer);
      pollAbort?.abort();
      articleAbort?.abort();
      storyAbort?.abort();
      document.removeEventListener("visibilitychange", onVisibility);
      window.removeEventListener("popstate", onPopState);
    });
  });

  onCleanup(() => {
    destroyed = true;
    if (pollTimer !== null) clearTimeout(pollTimer);
    pollAbort?.abort();
    articleAbort?.abort();
    storyAbort?.abort();
  });

  const branchGroups = createMemo(() =>
    articleGroups().filter((group) => ["classify", "plot", "embed"].includes(group.stage)),
  );
  const primaryGroups = createMemo(() =>
    articleGroups().filter(
      (group) => !ASYNC_STAGES.has(group.stage) && !branchGroups().includes(group),
    ),
  );
  const notObserved = createMemo(() =>
    EXPECTED_ARTICLE_STAGES.filter(
      (stage) => !articleGroups().some((group) => group.stage === stage),
    ),
  );

  const selectStage = (stage: string): void => {
    setSelectedStage(stage);
  };

  const renderReport = (row: ReportRow) => {
    const view = () => outcomeView(row.latest, row.startOnly);
    return (
      <button
        type="button"
        class={`activity-report ${
          row.articleID
            ? row.articleID === selectedArticle()
              ? "selected"
              : ""
            : row.storyID === selectedStory()
              ? "selected"
              : ""
        }`}
        aria-pressed={
          row.articleID
            ? row.articleID === selectedArticle()
            : row.storyID === selectedStory()
        }
        onClick={() => selectReport(row.articleID, row.storyID)}
      >
        <span class="activity-report-head">
          <Show when={row.source}><span class="activity-source-name">{displaySourceName(row.source)}</span></Show>
          <span class="activity-muted">
            {localTime(Date.parse(row.latest.occurred_at), nowMs())}
          </span>
        </span>
        <span class="activity-report-title">{row.title}</span>
        <span class="activity-report-meta">
          <StatusPill view={view()} />
          <span>{stageInfo(row.latest.stage).label}</span>
          <span class="activity-muted">
            {row.stageCount} {row.stageCount === 1 ? "stage" : "stages"}
          </span>
        </span>
      </button>
    );
  };

  return (
    <div class="activity-page">
      <AppHeader
        active="processing"
        status={connection() === "live" ? (coverage()?.partial ? "warn" : "ok") : connection() === "unavailable" ? "danger" : "warn"}
        statusLabel={connectionText()}
        globeHref={globeHref()}
        processingHref={currentHref()}
        evolutionHref={evolutionHref(selectedStoryID() || selectedStory())}
      />

      <main class="activity-shell">
        <section class="activity-intro" aria-labelledby="activity-title">
          <div>
            <h1 id="activity-title">Processing</h1>
            <HistoryStart />
            <p class="activity-lede">What Dor did with each report, as it happened.</p>
          </div>
          <div class="activity-controls">
            <Show when={listRows().length > 0}><span aria-live="polite" class={`pill pill--${connection() === "live" ? (paused() || coverage()?.partial ? "warn" : "ok") : connection() === "unavailable" ? "danger" : "warn"}`}>{connectionText()}</span></Show>
            <button type="button" class="chip" onClick={togglePause}>
              {paused() ? "Resume list" : "Pause list"}
            </button>
          </div>
        </section>

        <details class="activity-about">
          <summary>About this page</summary>
          <p>Only recorded work appears here. Progress is never simulated. Capture starts when enabled;
            earlier work and optional stages may be missing. A report, a grouped story and an attempt
            are different records. A recent response does not prove a source is working.</p>
          <p>Completion means a handler recorded a result, not that a browser received it or a later
            write succeeded. Viewing this page never generates, retries or restarts work and makes no model calls.</p>
          <p class="activity-muted">{freshnessText()}</p>
          <Show when={coverage()}>
            {(value) => <CoverageBox coverage={value()} serverTime={page()?.server_time ?? Math.floor(Date.now() / 1000)} />}
          </Show>
        </details>

        <Show when={listRows().length > 0 ? notice() : null}>
          {(message) => (
            <div class="activity-notice" role="status">
              <Show when={connection() !== "live"} fallback={<><span>{message()}</span><button type="button" class="text-btn" onClick={() => setNotice(null)}>Dismiss</button></>}>
                <StatePanel kind="error" title="Refresh interrupted" message="Dor couldn’t refresh this right now; the last reports remain visible." detail={message()} action="Retry" onAction={() => void runPoll(false)} />
              </Show>
            </div>
          )}
        </Show>
        <Show when={linkIssue()}>
          {(message) => <div class="activity-notice warn">{message()}</div>}
        </Show>
        <Show when={paused()}>
          <div class="activity-paused-note">
            List held while paused. Backend processing continues; up to {MAX_PENDING_EVENTS} new
            recorded events are buffered without moving this list.
            <Show when={pendingCapReached()}>
              {" "}
              The buffer is full; older unseen events may have been dropped.
            </Show>
          </div>
        </Show>
        <Show when={listCapReached()}>
          <p class="activity-note">
            Showing the most recent {MAX_LIST_EVENTS} recorded events. Older buffered events were
            dropped; use a report link or filters to inspect retained work.
          </p>
        </Show>

        <Show when={listRows().length > 0 || (connection() === "live" && page()?.available)} fallback={
          <StatePanel kind={connection() === "loading" ? "loading" : "offline"}
            title={connection() === "loading" ? "Connecting to Dor" : "Processing unavailable"}
            message={connection() === "loading" ? "Dor is loading recorded reports." : "Dor couldn’t load this right now."}
            detail={notice() || page()?.reason} action="Retry" onAction={() => void runPoll(true)} />
        }>
        <div class="activity-layout" id="report-list">
          <aside class="activity-panel activity-list" aria-label="Recent processing activity"
            onPointerEnter={() => setPointerInList(true)}
            onPointerLeave={() => setPointerInList(false)}
            onFocusIn={() => setFocusInList(true)}
            onFocusOut={(event) => {
              if (!event.currentTarget.contains(event.relatedTarget as Node | null)) setFocusInList(false);
            }}
          >
            <div class="activity-panel-head">
              <div>
                <h2>Recent activity</h2>
                <p class="activity-muted">Recorded reports, newest first.</p>
              </div>
              <Show when={paused()}>
                <span class="cap">held {pendingCount()}</span>
              </Show>
            </div>
            <div class="activity-updates">
              <Show when={pendingCount() > 0}>
                <button type="button" class="pill pill--info activity-new" onClick={() => showNew(paused())}>
                  {newReportCount() > 0 ? `${newReportCount()} new reports ↑` : "Updated activity ↑"}
                </button>
              </Show>
            </div>
            <div class="activity-filters">
              <label class="activity-field">
                <span class="cap">Report search</span>
                <input
                  type="search"
                  value={searchText()}
                  maxLength={80}
                  placeholder="Headline or source"
                  aria-label="Search captured reports by headline or source"
                  onInput={(event) => setSearchText(event.currentTarget.value)}
                />
              </label>
              <div class="activity-filter-row">
                <label class="activity-field">
                  <span class="cap">Stage</span>
                  <select
                    value={stageFilter()}
                    aria-label="Filter by processing stage"
                    onChange={(event) => setStageFilter(event.currentTarget.value)}
                  >
                    <option value="">All stages</option>
                    <For each={STAGE_IDS}>
                      {(id) => <option value={id}>{stageInfo(id).label}</option>}
                    </For>
                  </select>
                </label>
                <label class="activity-field">
                  <span class="cap">Outcome</span>
                  <select
                    value={outcomeFilter()}
                    aria-label="Filter by outcome"
                    onChange={(event) => setOutcomeFilter(event.currentTarget.value)}
                  >
                    <option value="">All outcomes</option>
                    <For each={OUTCOME_IDS}>
                      {(id) => <option value={id}>{outcomeLabel(id)}</option>}
                    </For>
                  </select>
                </label>
              </div>
            </div>

            <Show
              when={connection() !== "loading" || listEvents().length > 0}
              fallback={<p class="activity-empty">Loading captured activity…</p>}
            >
              <Show
                when={listRows().length > 0}
                fallback={
                  <StatePanel kind="empty" title="No matching reports" message="No saved reports match the current time window and filters." detail={coverage()?.capture_start ? `Capture began ${compactTime(coverage()!.capture_start! * 1000)}. Quiet periods stay quiet; capture does not invent work.` : "Only recorded work appears here; capture does not invent work."} />
                }
              >
                <For each={rowBatches()}>
                  {(batch) => (
                    <Show when={batch.starting || batch.relinking} fallback={renderReport(batch.rows[0]!)}>
                      <details class="activity-starting">
                        <summary>{batch.relinking
                          ? `${batch.rows.length} ${batch.rows.length === 1 ? "story" : "stories"} · related-story work · ${compactTime(Date.parse(batch.rows[0]!.latest.occurred_at))}`
                          : `${batch.rows.length} ${batch.rows.length === 1 ? "report" : "reports"} starting…`}</summary>
                        <For each={batch.rows}>{renderReport}</For>
                      </details>
                    </Show>
                  )}
                </For>
              </Show>
            </Show>
          </aside>

          <section
            class="activity-panel activity-investigation"
            aria-label="Selected report stages"
          >
            <a class="chip activity-back-list" href="#report-list">↑ Back to list</a>
            <Show
              when={selectedArticle() || selectedStory()}
              fallback={
                <StatePanel kind="empty" title="Choose a report" message="Select a report from Recent activity to inspect its recorded processing." detail="A source article, a grouped story and a processing attempt are different records; this page shows captured attempts for one report." />
              }
            >
              <Show
                when={selectedArticle()}
                fallback={
                  <Show
                    when={selectedStory()}
                    fallback={<p class="activity-empty">This selection is not valid.</p>}
                  >
                    <div class="activity-panel-head">
                      <div>
                        <p class="cap">Selected story</p>
                        <h2>{listRows().find((row) => !row.articleID && row.storyID === selectedStory())?.title || "Story update"}</h2>
                        <p class="activity-muted">
                          Story-level recorded events. Choose a source report to inspect its processing
                          sequence.
                        </p>
                      </div>
                      <div class="activity-report-actions">
                        <a class="chip" href={globeHref(selectedStory())}>
                          Open on globe
                        </a>
                        <a class="chip" href={evolutionHref(selectedStory())}>
                          Story evolution →
                        </a>
                      </div>
                    </div>
                    <Show when={storyLoading()}>
                      <StatePanel kind="loading" title="Loading story" message="Dor is loading its recorded work." />
                    </Show>
                    <Show when={connection() === "live" ? storyError() : null}>
                      {(message) => <StatePanel kind="error" title="Report details unavailable" message="Dor couldn’t load this right now." detail={message()} action="Retry" onAction={() => { void loadArticle(selectedArticle()); void loadStory(selectedStory()); }} />}
                    </Show>
                    <Show when={!storyLoading() && storyData() && !storyData()!.available}>
                      <StatePanel kind="offline" title="Story details unavailable" message="Dor couldn’t load this right now." detail={storyData()?.reason} action="Retry" onAction={() => void loadStory(selectedStory())} />
                    </Show>
                    <Show
                      when={
                        !storyLoading() &&
                        storyData()?.available &&
                        storyGroups().length === 0 &&
                        storyChoices().length === 0
                      }
                    >
                      <div class="activity-empty">
                        <p class="cap">No captured story work</p>
                        <p>
                          No processing events were saved for this story. It may predate
                          capture, fall outside the retained window, or have no recorded story-level
                          work. This is not evidence that processing failed.
                        </p>
                      </div>
                    </Show>
                    <Show when={storyChoices().length > 0}>
                      <div class="activity-source-choice">
                        <span class="cap">Choose a source report</span>
                        <For each={storyChoices()}>
                          {(choice) => (
                            <button
                              type="button"
                              class="activity-source-button"
                              onClick={() => selectReport(choice.id, selectedStory() ?? undefined)}
                            >
                              <span>{choice.title || "Untitled report"}</span>
                              <span class="activity-muted">
                                {choice.source ? displaySourceName(choice.source) : "Source not recorded"}
                              </span>
                            </button>
                          )}
                        </For>
                      </div>
                    </Show>
                    <Show when={storyData()?.truncated}>
                      <p class="activity-note">
                        Story activity reached the response limit. Only the returned recorded events
                        are shown.
                      </p>
                    </Show>
                    <Show when={storyGroups().length > 0}>
                      <div class="activity-flow">
                        <For each={storyGroups()}>
                          {(group) => (
                            <StageButton
                              group={group}
                              selected={group.stage === selectedStage()}
                              onSelect={() => selectStage(group.stage)}
                            />
                          )}
                        </For>
                      </div>
                    </Show>
                  </Show>
                }
              >
                <div class="activity-report-view">
                  <div class="activity-panel-head">
                    <div>
                      <p class="cap">Selected report</p>
                      <h2>{selectedArticleTitle()}</h2>
                      <p class="activity-muted">
                        {selectedArticleSource() ? displaySourceName(selectedArticleSource()) : "Source not recorded"} · observed processing,
                        not publication time
                      </p>
                    </div>
                    <div class="activity-report-actions">
                      <a class="chip" href={globeHref(selectedStoryID())}>
                        Open on globe
                      </a>
                      <Show when={selectedStoryID()}>
                        {(storyId) => (
                          <a class="chip" href={evolutionHref(storyId())}>
                            Story evolution →
                          </a>
                        )}
                      </Show>
                    </div>
                  </div>

                  <p class="activity-source-line">
                    <SourceLink
                      url={selectedArticleURL()}
                      publisher={selectedArticleSource() ? displaySourceName(selectedArticleSource()) : "publisher"}
                      title={selectedArticleTitle()}
                      original
                    />
                  </p>
                  <Show when={articleLoading()}>
                    <StatePanel kind="loading" title="Loading report" message="Dor is loading its recorded stages." />
                  </Show>
                  <Show when={connection() === "live" ? articleError() : null}>
                    {(message) => <StatePanel kind="error" title="Report details unavailable" message="Dor couldn’t load this right now." detail={message()} action="Retry" onAction={() => { void loadArticle(selectedArticle()); void loadStory(selectedStory()); }} />}
                  </Show>
                  <Show when={articleData() && !articleData()!.available}>
                    <StatePanel kind="offline" title="Report details unavailable" message="Dor couldn’t load this right now." detail={articleData()?.reason} action="Retry" onAction={() => void loadArticle(selectedArticle())} />
                  </Show>
                  <Show when={articleData()?.truncated}>
                    <p class="activity-note">
                      This report has more retained events than the detail limit. The returned
                      events are limited; older attempts may be omitted.
                    </p>
                  </Show>

                  <Show when={!articleLoading() && articleData()?.available}>
                    <Show
                      when={articleGroups().length > 0}
                      fallback={
                        <div class="activity-empty">
                          <p class="cap">No captured stages</p>
                          <h3>Nothing was retained for this report yet.</h3>
                          <p>
                            It may predate capture, fall outside the retained window, or never have
                            reached a consumer. This is not evidence that processing failed.
                          </p>
                          <Show when={coverage()?.capture_start}>
                            <p class="activity-muted">
                              Retained activity begins{" "}
                              {compactTime((coverage()!.capture_start ?? 0) * 1000)}.
                            </p>
                          </Show>
                        </div>
                      }
                    >
                      <div class="activity-flow">
                        <Show when={articleGroups().find((group) => group.stage === "normalize")}>
                          {(group) => (
                            <StageButton
                              group={group()}
                              selected={group().stage === selectedStage()}
                              onSelect={() => selectStage(group().stage)}
                            />
                          )}
                        </Show>
                        <Show when={branchGroups().length > 0}>
                          <p class="activity-branch-label">Parallel enrichment</p>
                          <div class="activity-branch">
                            <For each={branchGroups()}>
                              {(group) => (
                                <StageButton
                                  group={group}
                                  selected={group.stage === selectedStage()}
                                  onSelect={() => selectStage(group.stage)}
                                />
                              )}
                            </For>
                          </div>
                        </Show>
                        <For each={primaryGroups().filter((group) => group.stage !== "normalize")}>
                          {(group) => (
                            <StageButton
                              group={group}
                              selected={group.stage === selectedStage()}
                              onSelect={() => selectStage(group.stage)}
                            />
                          )}
                        </For>
                        <Show when={notObserved().length > 0}>
                          <div class="activity-not-observed">
                            <span class="cap">Not observed</span>
                            <p>
                              {notObserved()
                                .map((stage) => stageInfo(stage).label)
                                .join(", ")}
                              . No event was recorded for these stages; they may be disabled, not
                              applicable, or missing from this capture. Not observed is not queued
                              or failed.
                            </p>
                          </div>
                        </Show>
                      </div>
                    </Show>
                  </Show>

                  <Show when={asyncEvents().length > 0}>
                    <section class="activity-async" aria-labelledby="async-title">
                      <div class="activity-panel-head">
                        <div>
                          <h3 id="async-title">Optional story work</h3>
                          <p class="activity-muted">
                            Relationship and brief work is asynchronous. Absence is not failure.
                          </p>
                        </div>
                      </div>
                      <For each={asyncEvents()}>
                        {(event) => {
                          const summary = () => event.summary ?? {};
                          const unverified = () => summary().unverified === true;
                          return (
                            <div class="activity-async-row">
                              <div class="activity-async-head">
                                <StatusPill view={outcomeView(event)} />
                                <span class="cap">
                                  {event.stage === "relation"
                                    ? event.reason_code === "link_removed"
                                      ? "Link removed"
                                      : "Link observed"
                                    : event.reason_code === "brief_fallback"
                                      ? "Brief fallback"
                                      : "Brief observed"}
                                </span>
                                <span class="activity-muted">
                                  {localTime(Date.parse(event.occurred_at), nowMs())}
                                </span>
                              </div>
                              <Show when={event.stage === "relation"}>
                                <dl>
                                  <dt>Relationship</dt>
                                  <dd>
                                    {relationTypeLabel(summary().type)} ·{" "}
                                    {relationDirectionLabel(summary().direction)}
                                  </dd>
                                  <dt>Endpoints</dt>
                                  <dd class="mono">
                                    {shortID(event.story_id) || "—"} →{" "}
                                    {shortID(event.related_story_id) || "—"}
                                  </dd>
                                  <Show when={summary().strength !== undefined}>
                                    <dt>Recorded strength</dt>
                                    <dd>{String(summary().strength)}</dd>
                                  </Show>
                                  <Show when={unverified()}>
                                    <dt>Status</dt>
                                    <dd class="approx">UNVERIFIED similarity-only link</dd>
                                  </Show>
                                </dl>
                              </Show>
                              <Show when={event.stage === "editor"}>
                                <dl>
                                  <dt>Brief</dt>
                                  <dd>
                                    {summary().available === false
                                      ? "Not available"
                                      : summary().provenance
                                        ? String(summary().provenance)
                                        : "Observed result"}
                                  </dd>
                                  <dt>Backend / model</dt>
                                  <dd>{eventModelLabel(event)}</dd>
                                  <Show when={summary().source_count !== undefined}>
                                    <dt>Sources in brief</dt>
                                    <dd>{String(summary().source_count)}</dd>
                                  </Show>
                                  <Show when={event.title}>
                                    <dt>Story title</dt>
                                    <dd>{event.title}</dd>
                                  </Show>
                                </dl>
                              </Show>
                              <details class="activity-ids">
                                <summary>Observed event detail</summary>
                                <EventDetail event={event} copied={copied()} onCopy={copyValue} />
                              </details>
                            </div>
                          );
                        }}
                      </For>
                    </section>
                  </Show>
                </div>
              </Show>
            </Show>
          </section>

          <aside class="activity-panel activity-evidence" aria-label="Stage evidence">
            <a class="chip activity-back-list" href="#report-list">↑ Back to list</a>
            <Show
              when={selectedGroup()}
              fallback={
                <div class="activity-empty">
                  <p class="cap">Evidence</p>
                  <p>
                    Select a stage in the stage sequence to inspect its measured duration,
                    source and recorded results.
                  </p>
                </div>
              }
            >
              {(group) => {
                const view = () => outcomeView(group().latest, group().startOnly);
                return (
                  <div class="activity-evidence-body">
                    <div class="activity-panel-head">
                      <div>
                        <p class="cap">Selected stage</p>
                        <h2>{group().label}</h2>
                        <p class="activity-muted">{group().job}</p>
                      </div>
                      <StatusPill view={view()} />
                    </div>
                    <p class="activity-evidence-detail">{view().detail}</p>
                    <dl>
                      <dt>Observed</dt>
                      <dd>{compactTime(Date.parse(group().latest.occurred_at))}</dd>
                      <dt>Attempts</dt>
                      <dd>
                        {group().attempts || (group().latest.kind === "stage_observed" ? "—" : 1)}
                      </dd>
                      <dt>Latest reason</dt>
                      <dd>{plainReason(group().latest.reason_code)}</dd>
                    </dl>
                    <Show
                      when={safeArticleURL(
                        group().latest.url ||
                          (selectedArticle() ? selectedArticleURL() : undefined),
                      )}
                    >
                      {(url) => (
                        <p class="activity-source-line">
                          <SourceLink
                            url={url()}
                            publisher={
                              displaySourceName(group().latest.source_name || selectedArticleSource() || "publisher")
                            }
                            title={group().latest.title || selectedArticleTitle()}
                            original
                          />
                        </p>
                      )}
                    </Show>
                    <EventDetail event={group().latest} copied={copied()} onCopy={copyValue} />
                    <Show when={group().events.length > 1}>
                      <details class="activity-attempts">
                        <summary>
                          All {group().events.length} observed events for this stage
                        </summary>
                        <For each={[...group().events].reverse()}>
                          {(event) => (
                            <EventDetail event={event} copied={copied()} onCopy={copyValue} />
                          )}
                        </For>
                      </details>
                    </Show>
                    <Show when={selectedStoryID()}>
                      <a class="chip" href={globeHref(selectedStoryID())}>
                        Open the story on the globe
                      </a>
                    </Show>
                  </div>
                );
              }}
            </Show>
          </aside>
        </div>
        </Show>
      </main>

    </div>
  );
}
