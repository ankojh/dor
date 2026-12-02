import {
  ActivityHTTPError,
  fetchActivityPage,
  fetchArticleActivity,
  type ActivityCoverage,
  type ActivityEvent,
  type ActivityOutcome,
  type ActivityPage,
  type ArticleActivity,
  type StoryActivity,
} from "../activity/api";
import {
  ASYNC_STAGES,
  EXPECTED_ARTICLE_STAGES,
  compareEvents,
  groupStages,
  outcomeLabel,
  stageInfo,
  type StageGroup,
} from "../activity/model";
import type { CameraOwner } from "./camera-owner";

export const FOLLOW_POLL_MS = 750;
export const FOLLOW_LATER_POLL_MS = 1500;
export const FOLLOW_WAIT_TIMEOUT_MS = 120_000;
export const FOLLOW_TRACK_TIMEOUT_MS = 90_000;
export const FOLLOW_STAGE_DWELL_MS = 400;
export const FOLLOW_LATER_WINDOW_MS = 30_000;
export const FOLLOW_LATER_CLOCK_SLACK_MS = 3_000;
const FOLLOW_LATER_SINCE_SLACK_MS = 5_000;
export const FOLLOW_PLACED_ZOOM = 4.6;
export const FOLLOW_PLACED_FLY_MS = 1800;

const PERMANENT_UNAVAILABLE_RE = /disabled|not configured/i;

const PIPELINE_STAGES = new Set<string>([
  ...EXPECTED_ARTICLE_STAGES,
  "publisher-enrich",
  "publisher-story",
]);

const TERMINAL_DROP_OUTCOMES = new Set<ActivityOutcome>([
  "discarded",
  "terminal_failure",
  "skipped",
]);

const COMPLETED_OUTCOMES = new Set<ActivityOutcome>(["completed", "completed_with_fallback"]);

export type FollowPhase =
  "idle" | "waiting" | "tracking" | "placed" | "landed" | "dropped" | "timed_out" | "unavailable";

export type FollowTimeoutKind = "waiting" | "tracking";

export type FollowLandedBy = "wire" | "publisher";

export type FollowCoordinates = {
  readonly lat: number;
  readonly lon: number;
};

export type FollowArticleRef = {
  /** Query id for /api/activity/articles/{id}: canonical_article_id, or raw_article_id fallback. */
  readonly queryId: string;
  readonly canonicalId: string;
  readonly rawId: string;
  readonly title: string;
  readonly sourceName: string;
  readonly url: string;
  readonly storyId: string | null;
  readonly placeName: string | null;
  readonly coordinates: FollowCoordinates | null;
};

export type FollowStageView = {
  readonly stage: string;
  readonly label: string;
  readonly order: number;
  readonly outcome: ActivityOutcome;
  readonly startOnly: boolean;
  readonly durationMs: number | null;
  readonly backend: string;
  readonly model: string;
  /** Honest attribution ("backend · model", "fallback", etc., or "" if unrecorded). */
  readonly attribution: string;
  readonly reasonCode: string;
  readonly detail: string;
  readonly occurredAt: string;
};

export type FollowLaterEvent = {
  readonly id: string;
  readonly stage: string;
  readonly label: string;
  readonly outcome: ActivityOutcome;
  readonly durationMs: number | null;
  readonly attribution: string;
  readonly reasonCode: string;
  readonly occurredAt: string;
};

export type FollowDroppedInfo = {
  readonly stage: string;
  readonly stageLabel: string;
  readonly outcome: ActivityOutcome;
  readonly outcomeLabel: string;
  readonly reasonCode: string;
  readonly reasonText: string;
};

export type FollowState = {
  readonly phase: FollowPhase;
  /** True while actively polling / following (waiting, tracking, placed, or landed Later window). */
  readonly active: boolean;
  /** True while the ticker card is shown (active, dropped, or timed_out). */
  readonly visible: boolean;
  readonly waitStartedAtMs: number | null;
  readonly waitSinceIso: string | null;
  readonly waitCursor: string | null;
  readonly lockedAtMs: number | null;
  readonly originAtMs: number | null;
  readonly landedAtMs: number | null;
  readonly landedBy: FollowLandedBy | null;
  readonly elapsedSeconds: number | null;
  readonly article: FollowArticleRef | null;
  /** Observed pipeline stages in canonical order from activity/model.ts. */
  readonly stages: readonly FollowStageView[];
  /** Number of pipeline stages currently revealed under the 400 ms dwell pacing. */
  readonly revealedStageCount: number;
  readonly lastRevealAtMs: number | null;
  /** Async relation / editor events arriving after landing within the 30 s Later window. */
  readonly later: readonly FollowLaterEvent[];
  readonly dropped: FollowDroppedInfo | null;
  readonly timeoutKind: FollowTimeoutKind | null;
  readonly unavailableReason: string | null;
  readonly wireLandedStoryId: string | null;
  readonly publisherCompleted: boolean;
  readonly placedFlyTriggered: boolean;
  /** True once at least one activity poll in this session succeeded. */
  readonly hasSucceededOnce: boolean;
  /** Article-scoped pipeline events only (never story-level history). */
  readonly events: readonly ActivityEvent[];
  /** Story-scoped async events (relation / editor) kept separate from article identity and landing. */
  readonly storyEvents: readonly ActivityEvent[];
};

export type FollowEffect =
  | {
      readonly type: "fly_to_place";
      readonly lat: number;
      readonly lon: number;
      readonly place: string | null;
    }
  | { readonly type: "focus_story"; readonly storyId: string };

export type FollowTransition = {
  readonly state: FollowState;
  readonly effects: readonly FollowEffect[];
};

export type FollowTimingConfig = {
  readonly pollMs?: number;
  readonly laterPollMs?: number;
  readonly waitTimeoutMs?: number;
  readonly trackTimeoutMs?: number;
  readonly stageDwellMs?: number;
  readonly laterWindowMs?: number;
};

export type FollowAction =
  | { readonly type: "start"; readonly nowMs: number }
  | { readonly type: "cancel" }
  | { readonly type: "unavailable"; readonly reason: string }
  | {
      readonly type: "waiting_page";
      readonly page: ActivityPage;
      readonly nowMs: number;
      readonly hasSucceededOnce?: boolean;
      readonly globeKnowsStory?: (storyId: string) => boolean;
    }
  | {
      readonly type: "article_activity";
      readonly activity: ArticleActivity;
      readonly nowMs: number;
      readonly hasSucceededOnce?: boolean;
      readonly globeKnowsStory?: (storyId: string) => boolean;
    }
  | {
      readonly type: "story_activity";
      readonly activity: StoryActivity | ActivityPage;
      readonly nowMs: number;
      readonly hasSucceededOnce?: boolean;
      readonly globeKnowsStory?: (storyId: string) => boolean;
    }
  | {
      readonly type: "wire_row";
      readonly articleId: string;
      readonly storyId: string;
      readonly nowMs: number;
      readonly globeKnowsStory?: boolean;
    }
  | { readonly type: "globe_story_known"; readonly storyId: string; readonly nowMs: number }
  | { readonly type: "tick"; readonly nowMs: number };

export const INITIAL_FOLLOW_STATE: FollowState = {
  phase: "idle",
  active: false,
  visible: false,
  waitStartedAtMs: null,
  waitSinceIso: null,
  waitCursor: null,
  lockedAtMs: null,
  originAtMs: null,
  landedAtMs: null,
  landedBy: null,
  elapsedSeconds: null,
  article: null,
  stages: [],
  revealedStageCount: 0,
  lastRevealAtMs: null,
  later: [],
  dropped: null,
  timeoutKind: null,
  unavailableReason: null,
  wireLandedStoryId: null,
  publisherCompleted: false,
  placedFlyTriggered: false,
  hasSucceededOnce: false,
  events: [],
  storyEvents: [],
};

/** Processing page wording for reason codes (mirrors ActivityPage.tsx plainReason). */
export function plainReason(reason?: string): string {
  if (!reason) return "Not recorded";
  if (reason === "location_fallback") return "Used a fallback location";
  return reason.replace(/_/g, " ").replace(/^./, (letter) => letter.toUpperCase());
}

/** Build link to the Processing page for a followed article. */
export function processingArticleHref(articleId: string): string {
  return `/activity?article=${encodeURIComponent(articleId)}`;
}

type AvailabilityCheck =
  | { readonly status: "ok" }
  | { readonly status: "transient" }
  | { readonly status: "unavailable"; readonly reason: string };

function classifyAvailability(
  available: boolean,
  reason: string | undefined,
  coverage: ActivityCoverage | undefined,
  hasSucceededOnce: boolean,
): AvailabilityCheck {
  if (coverage && !coverage.recorder_enabled) {
    const recReason = coverage.recorder_reason?.trim() ?? "";
    // A gateway-only process sets "this process does not run pipeline agents"
    // while other agent processes still write to the shared durable table.
    // Explicit disable/unconfigured reasons indicate capture is off.
    if (PERMANENT_UNAVAILABLE_RE.test(recReason)) {
      return { status: "unavailable", reason: recReason };
    }
  }
  if (!available) {
    const text =
      reason?.trim() ||
      coverage?.reason?.trim() ||
      "Activity capture is unavailable for this gateway.";
    // Only disable Follow permanently when capture is explicitly unconfigured/disabled,
    // or before any activity query has succeeded. Mid-follow storage timeouts are transient.
    if (PERMANENT_UNAVAILABLE_RE.test(text) || !hasSucceededOnce) {
      return { status: "unavailable", reason: text };
    }
    return { status: "transient" };
  }
  return { status: "ok" };
}

/**
 * Determine whether an activity API response reports capture disabled or storage unavailable.
 * Returns null when capture is usable.
 */
export function unavailableReasonFromCoverage(
  available: boolean,
  reason: string | undefined,
  coverage: ActivityCoverage | undefined,
): string | null {
  const result = classifyAvailability(available, reason, coverage, false);
  return result.status === "unavailable" ? result.reason : null;
}

/**
 * Honest backend/model attribution for one stage.
 * Never invents a model name; marks completed_with_fallback as "fallback".
 */
export function formatStageAttribution(
  backend: string,
  model: string,
  outcome: ActivityOutcome,
): string {
  const b = backend.trim();
  const m = model.trim();
  const base = b && m ? `${b} · ${m}` : m || b;
  if (outcome === "completed_with_fallback") {
    return base ? `${base} · fallback` : "fallback";
  }
  return base;
}

/** Extract validated coordinates from a plot event summary, or null when absent/invalid. */
export function extractPlotCoordinates(
  summary: Record<string, unknown> | undefined,
): FollowCoordinates | null {
  if (!summary) return null;
  const lat = typeof summary.lat === "number" ? summary.lat : Number.NaN;
  const lon =
    typeof summary.lon === "number"
      ? summary.lon
      : typeof summary.lng === "number"
        ? summary.lng
        : Number.NaN;
  if (
    !Number.isFinite(lat) ||
    !Number.isFinite(lon) ||
    lat < -90 ||
    lat > 90 ||
    lon < -180 ||
    lon > 180 ||
    (lat === 0 && lon === 0)
  ) {
    return null;
  }
  return { lat, lon };
}

function mergeEvents(
  existing: readonly ActivityEvent[],
  incoming: readonly ActivityEvent[],
): ActivityEvent[] {
  if (incoming.length === 0) return [...existing];
  const byId = new Map<string, ActivityEvent>();
  for (const event of existing) byId.set(event.id, event);
  for (const event of incoming) byId.set(event.id, event);
  return [...byId.values()].sort(compareEvents);
}

function parseEventMs(occurredAt: string | undefined): number | null {
  if (!occurredAt) return null;
  const parsed = Date.parse(occurredAt);
  return Number.isFinite(parsed) ? parsed : null;
}

function earliestOriginMs(events: readonly ActivityEvent[]): number | null {
  let earliest: number | null = null;
  for (const event of events) {
    if (ASYNC_STAGES.has(event.stage)) continue;
    const at = parseEventMs(event.occurred_at);
    if (at === null) continue;
    const adjusted =
      event.kind === "attempt_finished" &&
      typeof event.duration_ms === "number" &&
      event.duration_ms >= 0
        ? at - event.duration_ms
        : at;
    if (earliest === null || adjusted < earliest) earliest = adjusted;
  }
  return earliest;
}

function stageDetail(stage: string, summary: Record<string, unknown>): string {
  if (stage === "plot") {
    const place = typeof summary.place === "string" ? summary.place.trim() : "";
    if (place) return place;
  }
  if (stage === "classify") {
    const category = typeof summary.category === "string" ? summary.category.trim() : "";
    if (category) return category;
  }
  if (stage === "cluster") {
    const join = typeof summary.join === "string" ? summary.join.trim() : "";
    if (join) return join.replace(/^JOIN_KIND_/i, "").toLowerCase();
  }
  return "";
}

function buildStageView(group: StageGroup): FollowStageView {
  let durationMs: number | null = null;
  let backend = "";
  let model = "";
  let reasonCode = "";
  let outcome: ActivityOutcome = group.latest.outcome;
  let hasTerminalOrFinished = false;
  const mergedSummary: Record<string, unknown> = {};

  for (const event of group.events) {
    if (typeof event.duration_ms === "number" && Number.isFinite(event.duration_ms)) {
      durationMs = event.duration_ms;
    }
    if (event.backend?.trim()) backend = event.backend.trim();
    if (event.model?.trim()) model = event.model.trim();
    if (event.reason_code?.trim()) reasonCode = event.reason_code.trim();
    if (event.summary) {
      Object.assign(mergedSummary, event.summary);
    }
    if (event.kind !== "attempt_started") {
      outcome = event.outcome;
      hasTerminalOrFinished = true;
    }
  }

  const startOnly = group.startOnly && !hasTerminalOrFinished;
  return {
    stage: group.stage,
    label: group.label,
    order: group.order,
    outcome,
    startOnly,
    durationMs,
    backend,
    model,
    attribution: formatStageAttribution(backend, model, outcome),
    reasonCode,
    detail: stageDetail(group.stage, mergedSummary),
    occurredAt: group.latest.occurred_at,
  };
}

function buildPipelineStages(events: readonly ActivityEvent[]): FollowStageView[] {
  const pipelineEvents = events.filter((event) => PIPELINE_STAGES.has(event.stage));
  return groupStages(pipelineEvents).map(buildStageView);
}

function buildLaterEvents(
  storyEvents: readonly ActivityEvent[],
  landedAtMs: number | null,
  laterWindowMs: number,
): FollowLaterEvent[] {
  if (landedAtMs === null) return [];
  const windowStartMs = landedAtMs - FOLLOW_LATER_CLOCK_SLACK_MS;
  const windowEndMs = landedAtMs + laterWindowMs;
  const out: FollowLaterEvent[] = [];
  for (const event of [...storyEvents].sort(compareEvents)) {
    if (!ASYNC_STAGES.has(event.stage)) continue;
    if (event.kind === "attempt_started") continue;
    const at = parseEventMs(event.occurred_at);
    if (at === null || at < windowStartMs || at > windowEndMs) continue;
    const info = stageInfo(event.stage);
    out.push({
      id: event.id,
      stage: event.stage,
      label: info.label,
      outcome: event.outcome,
      durationMs:
        typeof event.duration_ms === "number" && Number.isFinite(event.duration_ms)
          ? event.duration_ms
          : null,
      attribution: formatStageAttribution(event.backend ?? "", event.model ?? "", event.outcome),
      reasonCode: event.reason_code?.trim() ?? "",
      occurredAt: event.occurred_at,
    });
  }
  return out;
}

function extractArticleUpdates(
  previous: FollowArticleRef,
  articleEvents: readonly ActivityEvent[],
  meta?: {
    title?: string;
    source_name?: string;
    source_id?: string;
    url?: string;
    story_id?: string;
  },
): FollowArticleRef {
  let canonicalId = previous.canonicalId;
  let rawId = previous.rawId;
  let title = previous.title;
  let sourceName = previous.sourceName;
  let url = previous.url;
  let storyId = previous.storyId;
  let placeName = previous.placeName;
  let coordinates = previous.coordinates;

  if (meta?.title?.trim()) title = meta.title.trim();
  if (meta?.source_name?.trim()) sourceName = meta.source_name.trim();
  else if (!sourceName && meta?.source_id?.trim()) sourceName = meta.source_id.trim();
  if (meta?.url?.trim()) url = meta.url.trim();
  if (canonicalId && meta?.story_id?.trim()) storyId = meta.story_id.trim();

  for (const event of articleEvents) {
    const eventCanonical = event.canonical_article_id?.trim() ?? "";
    const eventRaw = event.raw_article_id?.trim() ?? "";
    if (!canonicalId && eventCanonical && (!rawId || eventRaw === rawId)) {
      canonicalId = eventCanonical;
    }
    if (!rawId && eventRaw && (!canonicalId || eventCanonical === canonicalId)) {
      rawId = eventRaw;
    }
    const matchesCanonical = canonicalId !== "" && eventCanonical === canonicalId;
    const matchesArticle =
      matchesCanonical || (canonicalId === "" && rawId !== "" && eventRaw === rawId);
    if (!matchesArticle) continue;

    if (event.title?.trim() && (!title || matchesCanonical)) {
      title = event.title.trim();
    }
    if (event.source_name?.trim()) {
      sourceName = event.source_name.trim();
    } else if (!sourceName && event.source_id?.trim()) {
      sourceName = event.source_id.trim();
    }
    if (event.url?.trim() && !url) {
      url = event.url.trim();
    }
    // Only take storyId from events whose canonical_article_id equals the followed article.
    if (matchesCanonical && event.story_id?.trim()) {
      storyId = event.story_id.trim();
    }
    if (event.stage === "plot" && event.summary) {
      if (typeof event.summary.place === "string" && event.summary.place.trim()) {
        placeName = event.summary.place.trim();
      }
      const coords = extractPlotCoordinates(event.summary);
      if (coords) coordinates = coords;
    }
  }

  return {
    queryId: canonicalId || previous.queryId || rawId,
    canonicalId,
    rawId,
    title,
    sourceName,
    url,
    storyId,
    placeName,
    coordinates,
  };
}

function findDroppedStage(stages: readonly FollowStageView[]): FollowDroppedInfo | null {
  for (const stage of stages) {
    if (stage.startOnly) continue;
    if (!TERMINAL_DROP_OUTCOMES.has(stage.outcome)) continue;
    return {
      stage: stage.stage,
      stageLabel: stage.label,
      outcome: stage.outcome,
      outcomeLabel: outcomeLabel(stage.outcome),
      reasonCode: stage.reasonCode,
      reasonText: plainReason(stage.reasonCode || undefined),
    };
  }
  return null;
}

function findClusterFinishedAtMs(
  events: readonly ActivityEvent[],
  canonicalId: string,
): number | null {
  if (!canonicalId) return null;
  let finishedAt: number | null = null;
  for (const event of events) {
    if (event.canonical_article_id?.trim() !== canonicalId) continue;
    if (event.stage !== "cluster") continue;
    if (event.kind === "attempt_started") continue;
    if (!COMPLETED_OUTCOMES.has(event.outcome)) continue;
    const at = parseEventMs(event.occurred_at);
    if (at !== null && (finishedAt === null || at > finishedAt)) {
      finishedAt = at;
    }
  }
  return finishedAt;
}

function findPublisherCompletion(
  events: readonly ActivityEvent[],
  canonicalId: string,
  fallbackStoryId: string | null,
): { completed: boolean; storyId: string | null } {
  let completed = false;
  let storyId = fallbackStoryId;
  const clusterFinishedAtMs = findClusterFinishedAtMs(events, canonicalId);
  for (const event of events) {
    if (event.stage !== "publisher-enrich" && event.stage !== "publisher-story") continue;
    if (event.kind === "attempt_started") continue;
    if (!COMPLETED_OUTCOMES.has(event.outcome)) continue;
    if (event.stage === "publisher-enrich") {
      // Only article-scoped publisher-enrich on article.placed (not pre-cluster article.clean).
      if (!canonicalId || event.canonical_article_id?.trim() !== canonicalId) continue;
      if (event.input_subject === "article.clean") continue;
      completed = true;
      if (event.story_id?.trim()) storyId = event.story_id.trim();
      continue;
    }
    // publisher-story: count only if occurred_at is at or after this article's cluster finish.
    if (clusterFinishedAtMs === null) continue;
    const eventMs = parseEventMs(event.occurred_at);
    if (eventMs === null || eventMs < clusterFinishedAtMs) continue;
    if (storyId && event.story_id?.trim() && event.story_id.trim() !== storyId) continue;
    completed = true;
    if (canonicalId && event.canonical_article_id?.trim() === canonicalId && event.story_id?.trim()) {
      storyId = event.story_id.trim();
    }
  }
  return { completed, storyId };
}

function computeElapsedSeconds(
  originAtMs: number | null,
  lockedAtMs: number | null,
  landedAtMs: number,
): number {
  let deltaMs: number;
  if (originAtMs !== null && originAtMs <= landedAtMs && landedAtMs - originAtMs < 3_600_000) {
    deltaMs = landedAtMs - originAtMs;
  } else if (lockedAtMs !== null) {
    deltaMs = Math.max(0, landedAtMs - lockedAtMs);
  } else {
    deltaMs = 0;
  }
  return Math.round((deltaMs / 1000) * 10) / 10;
}

function enterLanded(
  state: FollowState,
  storyId: string,
  landedBy: FollowLandedBy,
  nowMs: number,
  laterWindowMs: number,
): FollowTransition {
  const article = state.article ? { ...state.article, storyId } : null;
  const elapsedSeconds = computeElapsedSeconds(state.originAtMs, state.lockedAtMs, nowMs);
  const later = buildLaterEvents(state.storyEvents, nowMs, laterWindowMs);
  const next: FollowState = {
    ...state,
    phase: "landed",
    active: true,
    visible: true,
    article,
    landedAtMs: nowMs,
    landedBy,
    elapsedSeconds,
    revealedStageCount: state.stages.length,
    lastRevealAtMs: nowMs,
    later,
    dropped: null,
    timeoutKind: null,
  };
  return {
    state: next,
    effects: [{ type: "focus_story", storyId }],
  };
}

function evaluatePlaced(state: FollowState): FollowTransition {
  if (state.phase !== "tracking" || state.placedFlyTriggered || !state.article?.coordinates) {
    return { state, effects: [] };
  }
  const revealed = state.stages.slice(0, state.revealedStageCount);
  const plotStage = revealed.find((stage) => stage.stage === "plot");
  if (!plotStage || plotStage.startOnly || !COMPLETED_OUTCOMES.has(plotStage.outcome)) {
    return { state, effects: [] };
  }
  const { lat, lon } = state.article.coordinates;
  return {
    state: {
      ...state,
      phase: "placed",
      placedFlyTriggered: true,
    },
    effects: [{ type: "fly_to_place", lat, lon, place: state.article.placeName }],
  };
}

function pickWaitingEvent(events: readonly ActivityEvent[]): ActivityEvent | null {
  const normalizeEvents = events.filter((event) => event.stage === "normalize");
  if (normalizeEvents.length === 0) return null;
  // Prefer the first normalize event carrying canonical_article_id.
  const withCanonical = normalizeEvents.find((event) =>
    Boolean(event.canonical_article_id?.trim()),
  );
  if (withCanonical) return withCanonical;
  // Malformed articles dropped before canonicalization carry only raw_article_id on finish.
  const terminalRaw = normalizeEvents.find(
    (event) =>
      event.kind !== "attempt_started" &&
      TERMINAL_DROP_OUTCOMES.has(event.outcome) &&
      Boolean(event.raw_article_id?.trim()),
  );
  return terminalRaw ?? null;
}

function advanceStageReveal(
  currentCount: number,
  totalStages: number,
  lastRevealAtMs: number | null,
  nowMs: number,
  dwellMs: number,
): { count: number; lastRevealAtMs: number | null } {
  if (totalStages === 0) return { count: 0, lastRevealAtMs };
  if (currentCount === 0) return { count: 1, lastRevealAtMs: nowMs };
  if (currentCount >= totalStages) return { count: totalStages, lastRevealAtMs };
  if (lastRevealAtMs === null || nowMs - lastRevealAtMs >= dwellMs) {
    return { count: currentCount + 1, lastRevealAtMs: nowMs };
  }
  return { count: currentCount, lastRevealAtMs };
}

function evaluateMergedActivity(
  state: FollowState,
  articleEvents: readonly ActivityEvent[],
  storyEvents: readonly ActivityEvent[],
  article: FollowArticleRef,
  nowMs: number,
  dwellMs: number,
  laterWindowMs: number,
  globeKnowsStory?: (storyId: string) => boolean,
): FollowTransition {
  const stages = buildPipelineStages(articleEvents);
  const later = buildLaterEvents(storyEvents, state.landedAtMs, laterWindowMs);
  const originAtMs = earliestOriginMs(articleEvents) ?? state.originAtMs;

  if (state.phase === "landed") {
    return {
      state: {
        ...state,
        article,
        originAtMs,
        stages,
        revealedStageCount: stages.length,
        later,
        events: articleEvents,
        storyEvents,
      },
      effects: [],
    };
  }

  // Only tracking / placed evaluate drop, landing, dwell reveal, and placed transitions.
  const dropped = findDroppedStage(stages);
  if (dropped) {
    return {
      state: {
        ...state,
        phase: "dropped",
        active: false,
        visible: true,
        article,
        originAtMs,
        stages,
        revealedStageCount: stages.length,
        lastRevealAtMs: nowMs,
        later,
        dropped,
        events: articleEvents,
        storyEvents,
      },
      effects: [],
    };
  }

  const pub = findPublisherCompletion(articleEvents, article.canonicalId, article.storyId);
  const resolvedStoryId = pub.storyId ?? article.storyId;
  const updatedArticle: FollowArticleRef =
    resolvedStoryId && resolvedStoryId !== article.storyId
      ? { ...article, storyId: resolvedStoryId }
      : article;
  const publisherCompleted = state.publisherCompleted || pub.completed;

  const revealed = advanceStageReveal(
    state.revealedStageCount,
    stages.length,
    state.lastRevealAtMs,
    nowMs,
    dwellMs,
  );

  const nextBase: FollowState = {
    ...state,
    article: updatedArticle,
    originAtMs,
    stages,
    revealedStageCount: revealed.count,
    lastRevealAtMs: revealed.lastRevealAtMs,
    later,
    publisherCompleted,
    events: articleEvents,
    storyEvents,
  };

  if (nextBase.wireLandedStoryId && globeKnowsStory?.(nextBase.wireLandedStoryId)) {
    return enterLanded(nextBase, nextBase.wireLandedStoryId, "wire", nowMs, laterWindowMs);
  }
  if (publisherCompleted && resolvedStoryId && globeKnowsStory?.(resolvedStoryId)) {
    return enterLanded(nextBase, resolvedStoryId, "publisher", nowMs, laterWindowMs);
  }

  return evaluatePlaced(nextBase);
}

/**
 * Pure reducer for Follow-an-arrival state transitions.
 * All time values are passed explicitly via actions (`nowMs`) for deterministic testing.
 */
export function reduceFollow(
  state: FollowState,
  action: FollowAction,
  timing?: FollowTimingConfig,
): FollowTransition {
  const waitTimeoutMs = timing?.waitTimeoutMs ?? FOLLOW_WAIT_TIMEOUT_MS;
  const trackTimeoutMs = timing?.trackTimeoutMs ?? FOLLOW_TRACK_TIMEOUT_MS;
  const stageDwellMs = timing?.stageDwellMs ?? FOLLOW_STAGE_DWELL_MS;
  const laterWindowMs = timing?.laterWindowMs ?? FOLLOW_LATER_WINDOW_MS;

  switch (action.type) {
    case "unavailable": {
      const reason = action.reason.trim() || "Activity capture is unavailable.";
      return {
        state: {
          ...INITIAL_FOLLOW_STATE,
          phase: "unavailable",
          active: false,
          visible: false,
          unavailableReason: reason,
        },
        effects: [],
      };
    }

    case "cancel": {
      if (state.phase === "unavailable") {
        return { state, effects: [] };
      }
      return { state: INITIAL_FOLLOW_STATE, effects: [] };
    }

    case "start": {
      if (state.phase === "unavailable") {
        return { state, effects: [] };
      }
      return {
        state: {
          ...INITIAL_FOLLOW_STATE,
          phase: "waiting",
          active: true,
          visible: true,
          waitStartedAtMs: action.nowMs,
          waitSinceIso: new Date(action.nowMs).toISOString(),
          hasSucceededOnce: state.hasSucceededOnce,
        },
        effects: [],
      };
    }

    case "waiting_page": {
      const availability = classifyAvailability(
        action.page.available,
        action.page.reason,
        action.page.coverage,
        Boolean(action.hasSucceededOnce || state.hasSucceededOnce),
      );
      if (availability.status === "unavailable") {
        return reduceFollow(state, { type: "unavailable", reason: availability.reason }, timing);
      }
      if (availability.status === "transient") {
        return { state, effects: [] };
      }
      const nextState = state.hasSucceededOnce ? state : { ...state, hasSucceededOnce: true };
      if (nextState.phase !== "waiting") {
        return { state: nextState, effects: [] };
      }

      const events = action.page.events ?? [];
      const picked = pickWaitingEvent(events);
      if (!picked) {
        const nextCursor =
          action.page.has_more && action.page.next_cursor
            ? action.page.next_cursor
            : nextState.waitCursor;
        return {
          state:
            nextCursor === nextState.waitCursor ? nextState : { ...nextState, waitCursor: nextCursor },
          effects: [],
        };
      }

      const canonicalId = picked.canonical_article_id?.trim() ?? "";
      const rawId = picked.raw_article_id?.trim() ?? "";
      const matching = events.filter(
        (event) =>
          (canonicalId && event.canonical_article_id === canonicalId) ||
          (rawId && event.raw_article_id === rawId),
      );
      const initialArticle = extractArticleUpdates(
        {
          queryId: canonicalId || rawId,
          canonicalId,
          rawId,
          title: picked.title?.trim() ?? "",
          sourceName: picked.source_name?.trim() || picked.source_id?.trim() || "",
          url: picked.url?.trim() ?? "",
          storyId: canonicalId ? picked.story_id?.trim() || null : null,
          placeName: null,
          coordinates: null,
        },
        matching,
      );

      const trackingState: FollowState = {
        ...nextState,
        phase: "tracking",
        active: true,
        visible: true,
        lockedAtMs: action.nowMs,
        originAtMs: earliestOriginMs(matching) ?? action.nowMs,
        article: initialArticle,
        stages: [],
        revealedStageCount: 0,
        lastRevealAtMs: null,
        later: [],
        dropped: null,
        timeoutKind: null,
        wireLandedStoryId: null,
        publisherCompleted: false,
        placedFlyTriggered: false,
        events: [],
        storyEvents: [],
      };

      return evaluateMergedActivity(
        trackingState,
        mergeEvents([], matching),
        [],
        initialArticle,
        action.nowMs,
        stageDwellMs,
        laterWindowMs,
        action.globeKnowsStory,
      );
    }

    case "article_activity": {
      const availability = classifyAvailability(
        action.activity.available,
        action.activity.reason,
        action.activity.coverage,
        Boolean(action.hasSucceededOnce || state.hasSucceededOnce),
      );
      if (availability.status === "unavailable") {
        return reduceFollow(state, { type: "unavailable", reason: availability.reason }, timing);
      }
      if (availability.status === "transient") {
        return { state, effects: [] };
      }
      const nextState = state.hasSucceededOnce ? state : { ...state, hasSucceededOnce: true };
      if (
        !nextState.article ||
        (nextState.phase !== "tracking" &&
          nextState.phase !== "placed" &&
          nextState.phase !== "landed")
      ) {
        return { state: nextState, effects: [] };
      }

      const incoming = action.activity.events ?? [];
      const incomingArticle = incoming.filter((event) => !ASYNC_STAGES.has(event.stage));
      const incomingAsync = incoming.filter((event) => ASYNC_STAGES.has(event.stage));
      const mergedArticleEvents = mergeEvents(nextState.events, incomingArticle);
      const mergedStoryEvents = mergeEvents(nextState.storyEvents, incomingAsync);
      const article = extractArticleUpdates(nextState.article, mergedArticleEvents, {
        title: action.activity.title,
        source_name: action.activity.source_name,
        source_id: action.activity.source_id,
        url: action.activity.url,
        story_id: action.activity.story_id,
      });

      return evaluateMergedActivity(
        nextState,
        mergedArticleEvents,
        mergedStoryEvents,
        article,
        action.nowMs,
        stageDwellMs,
        laterWindowMs,
        action.globeKnowsStory,
      );
    }

    case "story_activity": {
      const availability = classifyAvailability(
        action.activity.available,
        action.activity.reason,
        action.activity.coverage,
        Boolean(action.hasSucceededOnce || state.hasSucceededOnce),
      );
      if (availability.status === "unavailable") {
        return reduceFollow(state, { type: "unavailable", reason: availability.reason }, timing);
      }
      if (availability.status === "transient") {
        return { state, effects: [] };
      }
      const nextState = state.hasSucceededOnce ? state : { ...state, hasSucceededOnce: true };
      if (
        !nextState.article ||
        (nextState.phase !== "tracking" &&
          nextState.phase !== "placed" &&
          nextState.phase !== "landed")
      ) {
        return { state: nextState, effects: [] };
      }
      const canonicalId = nextState.article.canonicalId;
      const incoming = action.activity.events ?? [];
      // Story-poll events stay separated: async relation/editor events feed Later only,
      // publisher-story is excluded so historical story publishes never trigger landing,
      // and only events matching canonical_article_id enter article-scoped state.
      const articleScoped = canonicalId
        ? incoming.filter(
            (event) =>
              !ASYNC_STAGES.has(event.stage) &&
              event.stage !== "publisher-story" &&
              event.canonical_article_id?.trim() === canonicalId,
          )
        : [];
      const asyncStoryEvents = incoming.filter((event) => ASYNC_STAGES.has(event.stage));
      const mergedArticleEvents = mergeEvents(nextState.events, articleScoped);
      const mergedStoryEvents = mergeEvents(nextState.storyEvents, asyncStoryEvents);
      const article = extractArticleUpdates(nextState.article, mergedArticleEvents);
      return evaluateMergedActivity(
        nextState,
        mergedArticleEvents,
        mergedStoryEvents,
        article,
        action.nowMs,
        stageDwellMs,
        laterWindowMs,
        action.globeKnowsStory,
      );
    }

    case "wire_row": {
      if (
        (state.phase !== "tracking" && state.phase !== "placed") ||
        !state.article ||
        !state.article.canonicalId ||
        action.articleId !== state.article.canonicalId
      ) {
        return { state, effects: [] };
      }
      const storyId = action.storyId.trim() || state.article.storyId || "";
      if (!storyId) {
        // Initial article.clean wire row carries no story_id yet; wait for placed update.
        return { state, effects: [] };
      }
      const updated: FollowState = {
        ...state,
        article: { ...state.article, storyId },
        wireLandedStoryId: storyId,
      };
      if (action.globeKnowsStory === false) {
        return { state: updated, effects: [] };
      }
      return enterLanded(updated, storyId, "wire", action.nowMs, laterWindowMs);
    }

    case "globe_story_known": {
      if (state.phase !== "tracking" && state.phase !== "placed") {
        return { state, effects: [] };
      }
      const targetStoryId = action.storyId.trim();
      if (!targetStoryId || state.article?.storyId !== targetStoryId) {
        return { state, effects: [] };
      }
      if (state.wireLandedStoryId === targetStoryId) {
        return enterLanded(state, targetStoryId, "wire", action.nowMs, laterWindowMs);
      }
      if (state.publisherCompleted) {
        return enterLanded(state, targetStoryId, "publisher", action.nowMs, laterWindowMs);
      }
      return { state, effects: [] };
    }

    case "tick": {
      if (state.phase === "waiting") {
        if (
          state.waitStartedAtMs !== null &&
          action.nowMs - state.waitStartedAtMs >= waitTimeoutMs
        ) {
          return {
            state: {
              ...state,
              phase: "timed_out",
              active: false,
              visible: true,
              timeoutKind: "waiting",
            },
            effects: [],
          };
        }
        return { state, effects: [] };
      }

      if (state.phase === "tracking" || state.phase === "placed") {
        const revealed = advanceStageReveal(
          state.revealedStageCount,
          state.stages.length,
          state.lastRevealAtMs,
          action.nowMs,
          stageDwellMs,
        );
        const afterReveal = evaluatePlaced({
          ...state,
          revealedStageCount: revealed.count,
          lastRevealAtMs: revealed.lastRevealAtMs,
        });

        if (
          afterReveal.state.lockedAtMs !== null &&
          action.nowMs - afterReveal.state.lockedAtMs >= trackTimeoutMs
        ) {
          return {
            state: {
              ...afterReveal.state,
              phase: "timed_out",
              active: false,
              visible: true,
              timeoutKind: "tracking",
            },
            effects: afterReveal.effects,
          };
        }
        return afterReveal;
      }

      if (state.phase === "landed") {
        if (state.landedAtMs !== null && action.nowMs - state.landedAtMs >= laterWindowMs) {
          return { state: INITIAL_FOLLOW_STATE, effects: [] };
        }
        return { state, effects: [] };
      }

      return { state, effects: [] };
    }
  }
}

export type FollowTimers = {
  setTimeout(callback: () => void, ms: number): ReturnType<typeof setTimeout>;
  clearTimeout(id: ReturnType<typeof setTimeout>): void;
  now(): number;
};

export type FollowFetcher = {
  fetchPage(
    params: {
      tail?: boolean;
      cursor?: string;
      since?: string;
      stage?: string;
      story?: string;
      limit?: number;
    },
    signal: AbortSignal,
  ): Promise<ActivityPage>;
  fetchArticle(id: string, signal: AbortSignal): Promise<ArticleActivity>;
  fetchStory?(id: string, signal: AbortSignal): Promise<StoryActivity>;
};

export type FollowActions = {
  flyToCoordinates(
    coords: FollowCoordinates,
    options: { durationMs: number; instant: boolean },
  ): void;
  focusStory(storyId: string, options: { instant: boolean }): boolean;
  hasStory(storyId: string): boolean;
  findWireStoryId?(articleId: string): string | null;
  cancelCamera(): void;
  prefersReducedMotion(): boolean;
};

export type FollowControllerOptions = {
  actions: FollowActions;
  cameraOwner: CameraOwner;
  onStateChange?: (state: FollowState) => void;
  fetcher?: FollowFetcher;
  timers?: FollowTimers;
  timing?: FollowTimingConfig;
};

export type FollowController = {
  getState(): FollowState;
  probeAvailability(): Promise<void>;
  startFollow(): boolean;
  cancelFollow(): void;
  onWireRow(row: { articleId: string; storyId: string }): void;
  onGlobeUpdate(): void;
  setVisible(visible: boolean): void;
  dispose(): void;
};

const DEFAULT_TIMERS: FollowTimers = {
  setTimeout: (callback, ms) => globalThis.setTimeout(callback, ms),
  clearTimeout: (id) => globalThis.clearTimeout(id),
  now: () => Date.now(),
};

const DEFAULT_FETCHER: FollowFetcher = {
  fetchPage: (params, signal) => fetchActivityPage(params, signal),
  fetchArticle: (id, signal) => fetchArticleActivity(id, signal),
};

function formatRequestError(err: unknown): string {
  if (err instanceof ActivityHTTPError) {
    return `Activity API unavailable (HTTP ${err.status}).`;
  }
  return "Activity API is unreachable.";
}

/**
 * Stateful follow-arrival controller: owns single-in-flight AbortController polling,
 * visibility pause/resume, dwell & timeout timers, and shared camera ownership.
 */
export function createFollowController(options: FollowControllerOptions): FollowController {
  const { actions, cameraOwner, onStateChange } = options;
  const fetcher = options.fetcher ?? DEFAULT_FETCHER;
  const timers = options.timers ?? DEFAULT_TIMERS;
  const pollMs = options.timing?.pollMs ?? FOLLOW_POLL_MS;
  const laterPollMs = options.timing?.laterPollMs ?? FOLLOW_LATER_POLL_MS;
  const waitTimeoutMs = options.timing?.waitTimeoutMs ?? FOLLOW_WAIT_TIMEOUT_MS;
  const trackTimeoutMs = options.timing?.trackTimeoutMs ?? FOLLOW_TRACK_TIMEOUT_MS;
  const stageDwellMs = options.timing?.stageDwellMs ?? FOLLOW_STAGE_DWELL_MS;
  const laterWindowMs = options.timing?.laterWindowMs ?? FOLLOW_LATER_WINDOW_MS;

  let state: FollowState = INITIAL_FOLLOW_STATE;
  let pollTimer: ReturnType<typeof setTimeout> | null = null;
  let dwellTimer: ReturnType<typeof setTimeout> | null = null;
  let deadlineTimer: ReturnType<typeof setTimeout> | null = null;
  let inFlight: AbortController | null = null;
  let probeAbort: AbortController | null = null;
  let releaseOwner: (() => void) | null = null;
  let generation = 0;
  let visible = typeof document === "undefined" ? true : !document.hidden;
  let hasSucceededOnce = false;
  let disposed = false;

  const clearPollTimer = (): void => {
    if (pollTimer !== null) {
      timers.clearTimeout(pollTimer);
      pollTimer = null;
    }
  };

  const clearDwellTimer = (): void => {
    if (dwellTimer !== null) {
      timers.clearTimeout(dwellTimer);
      dwellTimer = null;
    }
  };

  const clearDeadlineTimer = (): void => {
    if (deadlineTimer !== null) {
      timers.clearTimeout(deadlineTimer);
      deadlineTimer = null;
    }
  };

  const stopPolling = (): void => {
    clearPollTimer();
    if (inFlight) {
      inFlight.abort();
      inFlight = null;
    }
  };

  const clearAllTimersAndRequests = (): void => {
    stopPolling();
    clearDwellTimer();
    clearDeadlineTimer();
  };

  const releaseOwnership = (): void => {
    const release = releaseOwner;
    releaseOwner = null;
    release?.();
  };

  const runEffects = (effects: readonly FollowEffect[]): void => {
    const instant = actions.prefersReducedMotion();
    for (const effect of effects) {
      if (effect.type === "fly_to_place") {
        actions.flyToCoordinates(
          { lat: effect.lat, lon: effect.lon },
          { durationMs: FOLLOW_PLACED_FLY_MS, instant },
        );
      } else if (effect.type === "focus_story") {
        actions.focusStory(effect.storyId, { instant });
      }
    }
  };

  const syncTimers = (): void => {
    clearDwellTimer();
    clearDeadlineTimer();
    if (disposed || !state.active) {
      stopPolling();
      releaseOwnership();
      return;
    }

    const now = timers.now();
    if (
      (state.phase === "tracking" || state.phase === "placed") &&
      state.revealedStageCount < state.stages.length &&
      state.lastRevealAtMs !== null
    ) {
      const delay = Math.max(0, state.lastRevealAtMs + stageDwellMs - now);
      const expectedGen = generation;
      dwellTimer = timers.setTimeout(() => {
        dwellTimer = null;
        if (disposed || generation !== expectedGen) return;
        dispatch({ type: "tick", nowMs: timers.now() });
      }, delay);
    }

    let deadlineMs: number | null = null;
    if (state.phase === "waiting" && state.waitStartedAtMs !== null) {
      deadlineMs = state.waitStartedAtMs + waitTimeoutMs;
    } else if (
      (state.phase === "tracking" || state.phase === "placed") &&
      state.lockedAtMs !== null
    ) {
      deadlineMs = state.lockedAtMs + trackTimeoutMs;
    } else if (state.phase === "landed" && state.landedAtMs !== null) {
      deadlineMs = state.landedAtMs + laterWindowMs;
    }

    if (deadlineMs !== null) {
      const delay = Math.max(0, deadlineMs - now);
      const expectedGen = generation;
      deadlineTimer = timers.setTimeout(() => {
        deadlineTimer = null;
        if (disposed || generation !== expectedGen) return;
        dispatch({ type: "tick", nowMs: timers.now() });
      }, delay);
    }
  };

  const dispatch = (action: FollowAction): void => {
    if (disposed) return;
    const prevPhase = state.phase;
    const prevCanonical = state.article?.canonicalId ?? "";
    const transition = reduceFollow(state, action, options.timing);
    state = transition.state;
    onStateChange?.(state);
    runEffects(transition.effects);
    syncTimers();

    // If we just locked onto an article whose placed wire row is already present, land immediately.
    if (
      prevPhase === "waiting" &&
      (state.phase === "tracking" || state.phase === "placed") &&
      state.article?.canonicalId &&
      state.article.canonicalId !== prevCanonical
    ) {
      const existingStoryId = actions.findWireStoryId?.(state.article.canonicalId) ?? null;
      if (existingStoryId) {
        dispatch({
          type: "wire_row",
          articleId: state.article.canonicalId,
          storyId: existingStoryId,
          nowMs: timers.now(),
          globeKnowsStory: actions.hasStory(existingStoryId),
        });
      }
    }
  };

  const scheduleNextPoll = (delay: number): void => {
    clearPollTimer();
    if (disposed || !state.active || !visible) return;
    const expectedGen = generation;
    pollTimer = timers.setTimeout(
      () => {
        pollTimer = null;
        if (disposed || generation !== expectedGen || !state.active || !visible) return;
        void runPoll(expectedGen);
      },
      Math.max(0, delay),
    );
  };

  const recordSuccessIfUsable = (
    available: boolean,
    reason: string | undefined,
    coverage: ActivityCoverage | undefined,
  ): void => {
    if (classifyAvailability(available, reason, coverage, false).status === "ok") {
      hasSucceededOnce = true;
    }
  };

  const runPoll = async (expectedGen: number): Promise<void> => {
    if (disposed || generation !== expectedGen || !state.active || !visible) return;
    if (inFlight !== null) return;

    const controller = new AbortController();
    inFlight = controller;
    const phase = state.phase;

    try {
      if (phase === "waiting") {
        const page = await fetcher.fetchPage(
          {
            since: state.waitSinceIso ?? undefined,
            cursor: state.waitCursor ?? undefined,
            stage: "normalize",
            limit: 50,
          },
          controller.signal,
        );
        if (disposed || generation !== expectedGen || controller.signal.aborted) return;
        const priorSuccess = hasSucceededOnce;
        recordSuccessIfUsable(page.available, page.reason, page.coverage);
        dispatch({
          type: "waiting_page",
          page,
          nowMs: timers.now(),
          hasSucceededOnce: priorSuccess,
          globeKnowsStory: (id) => actions.hasStory(id),
        });
      } else if ((phase === "tracking" || phase === "placed") && state.article) {
        const activity = await fetcher.fetchArticle(state.article.queryId, controller.signal);
        if (disposed || generation !== expectedGen || controller.signal.aborted) return;
        const priorSuccess = hasSucceededOnce;
        recordSuccessIfUsable(activity.available, activity.reason, activity.coverage);
        dispatch({
          type: "article_activity",
          activity,
          nowMs: timers.now(),
          hasSucceededOnce: priorSuccess,
          globeKnowsStory: (id) => actions.hasStory(id),
        });
      } else if (phase === "landed" && state.article) {
        if (state.article.storyId) {
          // Poll GET /api/activity with `story` and `since` (landedAt - 5 s) so busy
          // stories are not truncated by /api/activity/stories/{id}'s oldest-500 cap.
          const sinceIso =
            state.landedAtMs !== null
              ? new Date(state.landedAtMs - FOLLOW_LATER_SINCE_SLACK_MS).toISOString()
              : undefined;
          const page = await fetcher.fetchPage(
            {
              story: state.article.storyId,
              since: sinceIso,
              tail: true,
              limit: 200,
            },
            controller.signal,
          );
          if (disposed || generation !== expectedGen || controller.signal.aborted) return;
          const priorSuccess = hasSucceededOnce;
          recordSuccessIfUsable(page.available, page.reason, page.coverage);
          dispatch({
            type: "story_activity",
            activity: page,
            nowMs: timers.now(),
            hasSucceededOnce: priorSuccess,
            globeKnowsStory: (id) => actions.hasStory(id),
          });
        } else {
          const activity = await fetcher.fetchArticle(state.article.queryId, controller.signal);
          if (disposed || generation !== expectedGen || controller.signal.aborted) return;
          const priorSuccess = hasSucceededOnce;
          recordSuccessIfUsable(activity.available, activity.reason, activity.coverage);
          dispatch({
            type: "article_activity",
            activity,
            nowMs: timers.now(),
            hasSucceededOnce: priorSuccess,
            globeKnowsStory: (id) => actions.hasStory(id),
          });
        }
      }
    } catch (err) {
      if (disposed || generation !== expectedGen || controller.signal.aborted) return;
      if (!hasSucceededOnce) {
        dispatch({ type: "unavailable", reason: formatRequestError(err) });
        return;
      }
    } finally {
      if (inFlight === controller) {
        inFlight = null;
      }
      if (!disposed && generation === expectedGen && state.active && visible) {
        scheduleNextPoll(state.phase === "landed" ? laterPollMs : pollMs);
      }
    }
  };

  const probeAvailability = async (): Promise<void> => {
    if (disposed || state.phase === "unavailable" || state.active) return;
    probeAbort?.abort();
    const controller = new AbortController();
    probeAbort = controller;
    try {
      const page = await fetcher.fetchPage({ limit: 1 }, controller.signal);
      if (disposed || controller.signal.aborted) return;
      const availability = classifyAvailability(
        page.available,
        page.reason,
        page.coverage,
        hasSucceededOnce,
      );
      if (availability.status === "unavailable") {
        dispatch({ type: "unavailable", reason: availability.reason });
      } else if (availability.status === "ok") {
        hasSucceededOnce = true;
      }
    } catch (err) {
      if (disposed || controller.signal.aborted) return;
      dispatch({ type: "unavailable", reason: formatRequestError(err) });
    } finally {
      if (probeAbort === controller) probeAbort = null;
    }
  };

  const cancelInternal = (cancelCamera: boolean): void => {
    generation += 1;
    clearAllTimersAndRequests();
    if (cancelCamera) {
      actions.cancelCamera();
    }
    releaseOwnership();
    dispatch({ type: "cancel" });
  };

  const startFollow = (): boolean => {
    if (disposed || state.phase === "unavailable") return false;
    generation += 1;
    const activeGen = generation;
    probeAbort?.abort();
    probeAbort = null;
    clearAllTimersAndRequests();

    releaseOwner = cameraOwner.claim("follow", () => {
      if (generation !== activeGen) return;
      cancelInternal(false);
    });

    dispatch({ type: "start", nowMs: timers.now() });
    if (visible && state.active) {
      void runPoll(activeGen);
    }
    return true;
  };

  const cancelFollow = (): void => {
    if (disposed) return;
    cancelInternal(state.phase === "placed");
  };

  const onWireRow = (row: { articleId: string; storyId: string }): void => {
    if (disposed || (state.phase !== "tracking" && state.phase !== "placed")) return;
    const storyId = row.storyId.trim();
    dispatch({
      type: "wire_row",
      articleId: row.articleId,
      storyId,
      nowMs: timers.now(),
      globeKnowsStory: storyId ? actions.hasStory(storyId) : false,
    });
  };

  const onGlobeUpdate = (): void => {
    if (disposed || (state.phase !== "tracking" && state.phase !== "placed")) return;
    const storyId = state.article?.storyId;
    if (!storyId || !actions.hasStory(storyId)) return;
    dispatch({ type: "globe_story_known", storyId, nowMs: timers.now() });
  };

  const setVisible = (nextVisible: boolean): void => {
    if (disposed || visible === nextVisible) return;
    visible = nextVisible;
    if (!visible) {
      stopPolling();
      return;
    }
    if (state.active) {
      dispatch({ type: "tick", nowMs: timers.now() });
      if (state.active && inFlight === null) {
        void runPoll(generation);
      }
    }
  };

  const dispose = (): void => {
    if (disposed) return;
    disposed = true;
    generation += 1;
    probeAbort?.abort();
    probeAbort = null;
    clearAllTimersAndRequests();
    releaseOwnership();
  };

  return {
    getState: () => state,
    probeAvailability,
    startFollow,
    cancelFollow,
    onWireRow,
    onGlobeUpdate,
    setVisible,
    dispose,
  };
}
