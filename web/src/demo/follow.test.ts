import { describe, expect, it, vi } from "vitest";
import type {
  ActivityCoverage,
  ActivityEvent,
  ActivityOutcome,
  ActivityPage,
  ArticleActivity,
  StoryActivity,
} from "../activity/api";
import { createCameraOwner } from "./camera-owner";
import {
  FOLLOW_LATER_WINDOW_MS,
  FOLLOW_POLL_MS,
  FOLLOW_STAGE_DWELL_MS,
  FOLLOW_TRACK_TIMEOUT_MS,
  FOLLOW_WAIT_TIMEOUT_MS,
  INITIAL_FOLLOW_STATE,
  createFollowController,
  extractPlotCoordinates,
  formatStageAttribution,
  processingArticleHref,
  reduceFollow,
  unavailableReasonFromCoverage,
  type FollowFetcher,
  type FollowTimers,
} from "./follow";

const OK_COVERAGE: ActivityCoverage = {
  available: true,
  retention_hours: 168,
  recorder_enabled: true,
  recorder_reason: "",
  queue_depth: 0,
  dropped: 0,
  write_errors: 0,
  partial: false,
};

function makeEvent(overrides: Partial<ActivityEvent> = {}): ActivityEvent {
  return {
    id: overrides.id ?? "evt-1",
    schema_version: 1,
    instance_id: "inst-1",
    stage: overrides.stage ?? "normalize",
    kind: overrides.kind ?? "attempt_finished",
    outcome: overrides.outcome ?? "completed",
    occurred_at: overrides.occurred_at ?? "2026-06-01T12:00:01.000Z",
    canonical_article_id: "art-1",
    title: "Port strike halts container traffic",
    source_name: "Reuters",
    duration_ms: 42,
    ...overrides,
  };
}

function makePage(events: ActivityEvent[], overrides: Partial<ActivityPage> = {}): ActivityPage {
  return {
    available: true,
    server_time: 1_780_315_200,
    events,
    has_more: false,
    overlap_ms: 5000,
    late_recheck_limit: 50,
    coverage: OK_COVERAGE,
    ...overrides,
  };
}

function makeArticleActivity(
  events: ActivityEvent[],
  overrides: Partial<ArticleActivity> = {},
): ArticleActivity {
  return {
    available: true,
    server_time: 1_780_315_200,
    article_id: "art-1",
    aliases: [],
    title: "Port strike halts container traffic",
    source_name: "Reuters",
    events,
    truncated: false,
    coverage: OK_COVERAGE,
    ...overrides,
  };
}

function makeStoryActivity(
  events: ActivityEvent[],
  overrides: Partial<StoryActivity> = {},
): StoryActivity {
  return {
    available: true,
    server_time: 1_780_315_200,
    story_id: "story-1",
    events,
    truncated: false,
    coverage: OK_COVERAGE,
    ...overrides,
  };
}

describe("follow reducer", () => {
  const t0 = Date.parse("2026-06-01T12:00:00.000Z");

  it("locks onto the first normalize event with canonical_article_id and ignores non-normalize events", () => {
    const waiting = reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state;
    expect(waiting.phase).toBe("waiting");
    expect(waiting.active).toBe(true);
    expect(waiting.visible).toBe(true);
    expect(waiting.waitSinceIso).toBe("2026-06-01T12:00:00.000Z");

    const ignored = reduceFollow(waiting, {
      type: "waiting_page",
      nowMs: t0 + 750,
      page: makePage([
        makeEvent({ id: "e-other", stage: "classify" }),
        makeEvent({
          id: "e-start-only",
          stage: "normalize",
          kind: "attempt_started",
          outcome: "running",
          canonical_article_id: "",
          raw_article_id: "raw-1",
        }),
      ]),
    });
    expect(ignored.state.phase).toBe("waiting");
    expect(ignored.state.article).toBeNull();

    const locked = reduceFollow(ignored.state, {
      type: "waiting_page",
      nowMs: t0 + 1500,
      page: makePage([
        makeEvent({
          id: "e-norm",
          stage: "normalize",
          occurred_at: "2026-06-01T12:00:01.000Z",
          duration_ms: 50,
          canonical_article_id: "art-1",
        }),
      ]),
    });
    expect(locked.state.phase).toBe("tracking");
    expect(locked.state.article?.canonicalId).toBe("art-1");
    expect(locked.state.article?.queryId).toBe("art-1");
    expect(locked.state.stages).toHaveLength(1);
    expect(locked.state.stages[0]?.stage).toBe("normalize");
    expect(locked.state.revealedStageCount).toBe(1);
    expect(locked.effects).toEqual([]);
  });

  it("paces multiple newly arrived stages by 400 ms dwell and handles plot with and without coordinates", () => {
    let state = reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state;
    state = reduceFollow(state, {
      type: "waiting_page",
      nowMs: t0 + 1000,
      page: makePage([
        makeEvent({
          id: "e-norm",
          stage: "normalize",
          occurred_at: "2026-06-01T12:00:01.000Z",
        }),
      ]),
    }).state;

    // Poll returns classify + plot (without coordinates, matching real Go plot.go) + embed.
    const poll1 = reduceFollow(state, {
      type: "article_activity",
      nowMs: t0 + 1750,
      activity: makeArticleActivity([
        makeEvent({ id: "e-norm", stage: "normalize", occurred_at: "2026-06-01T12:00:01.000Z" }),
        makeEvent({
          id: "e-cls",
          stage: "classify",
          occurred_at: "2026-06-01T12:00:01.200Z",
          backend: "ollama",
          model: "qwen2.5:7b",
          summary: { category: "Economy" },
        }),
        makeEvent({
          id: "e-plot",
          stage: "plot",
          occurred_at: "2026-06-01T12:00:01.400Z",
          outcome: "completed_with_fallback",
          reason_code: "location_fallback",
          summary: { place: "Rotterdam", precision: "CITY", fallback: true },
        }),
        makeEvent({ id: "e-emb", stage: "embed", occurred_at: "2026-06-01T12:00:01.600Z" }),
      ]),
    });

    // Only stage 2 is revealed immediately (750 ms >= 400 ms since first reveal).
    expect(poll1.state.stages.map((s) => s.stage)).toEqual([
      "normalize",
      "classify",
      "plot",
      "embed",
    ]);
    expect(poll1.state.revealedStageCount).toBe(2);
    expect(poll1.state.article?.placeName).toBe("Rotterdam");
    expect(poll1.state.article?.coordinates).toBeNull();
    expect(poll1.state.phase).toBe("tracking");
    expect(poll1.effects).toEqual([]);

    // Too soon (200 ms < 400 ms): still 2 stages revealed.
    const tooSoon = reduceFollow(poll1.state, { type: "tick", nowMs: t0 + 1950 });
    expect(tooSoon.state.revealedStageCount).toBe(2);

    // At +400 ms: reveals plot, still no camera flight because plot had no coordinates.
    const step3 = reduceFollow(tooSoon.state, {
      type: "tick",
      nowMs: t0 + 1750 + FOLLOW_STAGE_DWELL_MS,
    });
    expect(step3.state.revealedStageCount).toBe(3);
    expect(step3.state.phase).toBe("tracking");
    expect(step3.effects).toEqual([]);

    // Now test the defensive coordinate path: if plot summary carries lat/lon, emit fly_to_place once.
    const withCoords = reduceFollow(
      reduceFollow(reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state, {
        type: "waiting_page",
        nowMs: t0 + 500,
        page: makePage([makeEvent({ id: "e-norm-2", stage: "normalize" })]),
      }).state,
      {
        type: "article_activity",
        nowMs: t0 + 1000,
        activity: makeArticleActivity([
          makeEvent({ id: "e-norm-2", stage: "normalize" }),
          makeEvent({
            id: "e-plot-2",
            stage: "plot",
            occurred_at: "2026-06-01T12:00:01.500Z",
            summary: { place: "Rotterdam", lat: 51.92, lon: 4.48 },
          }),
        ]),
      },
    );
    expect(withCoords.state.phase).toBe("placed");
    expect(withCoords.effects).toEqual([
      { type: "fly_to_place", lat: 51.92, lon: 4.48, place: "Rotterdam" },
    ]);
  });

  it("lands via wire row once storyId is populated and known to globe, collects Later events, and collapses after 30 s", () => {
    let state = reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state;
    state = reduceFollow(state, {
      type: "waiting_page",
      nowMs: t0 + 1000,
      page: makePage([
        makeEvent({
          id: "e-norm",
          stage: "normalize",
          occurred_at: "2026-06-01T12:00:00.500Z",
          duration_ms: 100,
        }),
      ]),
    }).state;

    // Unrelated wire row ignored.
    const otherRow = reduceFollow(state, {
      type: "wire_row",
      articleId: "other-art",
      storyId: "story-9",
      nowMs: t0 + 2000,
      globeKnowsStory: true,
    });
    expect(otherRow.state.phase).toBe("tracking");

    // Pre-cluster article.clean wire row has empty storyId: must not land yet.
    const cleanRow = reduceFollow(state, {
      type: "wire_row",
      articleId: "art-1",
      storyId: "",
      nowMs: t0 + 2100,
      globeKnowsStory: false,
    });
    expect(cleanRow.state.phase).toBe("tracking");

    // Placed wire row arrives before globe has received the story patch.
    const placedBeforeGlobe = reduceFollow(cleanRow.state, {
      type: "wire_row",
      articleId: "art-1",
      storyId: "story-1",
      nowMs: t0 + 2500,
      globeKnowsStory: false,
    });
    expect(placedBeforeGlobe.state.phase).toBe("tracking");
    expect(placedBeforeGlobe.state.wireLandedStoryId).toBe("story-1");
    expect(placedBeforeGlobe.effects).toEqual([]);

    // Globe receives the story patch -> lands immediately and focuses story.
    const landed = reduceFollow(placedBeforeGlobe.state, {
      type: "globe_story_known",
      storyId: "story-1",
      nowMs: t0 + 3400,
    });
    expect(landed.state.phase).toBe("landed");
    expect(landed.state.landedBy).toBe("wire");
    expect(landed.state.elapsedSeconds).toBe(3);
    expect(landed.effects).toEqual([{ type: "focus_story", storyId: "story-1" }]);

    // Story activity during the 30 s window adds only post-landing relation/editor events under Later
    // and filters out both historical events and pre-landing session events from other articles.
    const withLater = reduceFollow(landed.state, {
      type: "story_activity",
      nowMs: t0 + 5000,
      activity: makeStoryActivity([
        makeEvent({
          id: "e-old-rel",
          stage: "relation",
          canonical_article_id: "",
          story_id: "story-1",
          occurred_at: "2026-06-01T11:00:00.000Z",
          duration_ms: 300,
        }),
        makeEvent({
          id: "e-pre-land-ed",
          stage: "editor",
          canonical_article_id: "",
          story_id: "story-1",
          occurred_at: "2026-06-01T12:00:00.200Z",
          duration_ms: 250,
        }),
        makeEvent({
          id: "e-new-rel",
          stage: "relation",
          canonical_article_id: "",
          story_id: "story-1",
          occurred_at: "2026-06-01T12:00:04.000Z",
          duration_ms: 410,
          backend: "llm",
          model: "gpt-4o-mini",
        }),
        makeEvent({
          id: "e-new-ed",
          stage: "editor",
          canonical_article_id: "",
          story_id: "story-1",
          occurred_at: "2026-06-01T12:00:04.500Z",
          duration_ms: 620,
        }),
        makeEvent({
          id: "e-after-window-rel",
          stage: "relation",
          canonical_article_id: "",
          story_id: "story-1",
          occurred_at: "2026-06-01T12:00:35.000Z",
          duration_ms: 300,
        }),
      ]),
    });
    expect(withLater.state.later.map((e) => e.id)).toEqual(["e-new-rel", "e-new-ed"]);
    expect(withLater.state.later[0]?.attribution).toBe("llm · gpt-4o-mini");

    // Before 30 s: stays visible.
    const midWindow = reduceFollow(withLater.state, {
      type: "tick",
      nowMs: t0 + 3400 + FOLLOW_LATER_WINDOW_MS - 1,
    });
    expect(midWindow.state.phase).toBe("landed");

    // At 30 s: collapses cleanly back to idle.
    const collapsed = reduceFollow(midWindow.state, {
      type: "tick",
      nowMs: t0 + 3400 + FOLLOW_LATER_WINDOW_MS,
    });
    expect(collapsed.state).toEqual(INITIAL_FOLLOW_STATE);
  });

  it("ignores old publisher-story and neighbour relation events on a pre-existing story without landing or swapping storyId", () => {
    let state = reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state;
    state = reduceFollow(state, {
      type: "waiting_page",
      nowMs: t0 + 1000,
      page: makePage([
        makeEvent({
          id: "e-norm",
          stage: "normalize",
          occurred_at: "2026-06-01T12:00:01.000Z",
          canonical_article_id: "art-1",
        }),
      ]),
    }).state;

    // Article clusters into a pre-existing story "story-B".
    state = reduceFollow(state, {
      type: "article_activity",
      nowMs: t0 + 1600,
      globeKnowsStory: () => true,
      activity: makeArticleActivity(
        [
          makeEvent({
            id: "e-norm",
            stage: "normalize",
            occurred_at: "2026-06-01T12:00:01.000Z",
            canonical_article_id: "art-1",
          }),
          makeEvent({
            id: "e-cluster",
            stage: "cluster",
            occurred_at: "2026-06-01T12:00:01.500Z",
            canonical_article_id: "art-1",
            story_id: "story-B",
          }),
        ],
        { story_id: "story-B" },
      ),
    }).state;
    expect(state.phase).toBe("tracking");
    expect(state.article?.storyId).toBe("story-B");

    // Story poll returns historical publisher-story events and a relation event where
    // StoryID="story-A" (neighbour) and RelatedStoryID="story-B".
    const afterStoryPoll = reduceFollow(state, {
      type: "story_activity",
      nowMs: t0 + 2000,
      globeKnowsStory: () => true,
      activity: makeStoryActivity(
        [
          makeEvent({
            id: "e-old-pub-story",
            stage: "publisher-story",
            canonical_article_id: "",
            story_id: "story-B",
            occurred_at: "2026-06-01T11:30:00.000Z",
          }),
          makeEvent({
            id: "e-recent-pub-story",
            stage: "publisher-story",
            canonical_article_id: "",
            story_id: "story-B",
            occurred_at: "2026-06-01T12:00:01.800Z",
          }),
          makeEvent({
            id: "e-neighbour-rel",
            stage: "relation",
            canonical_article_id: "",
            story_id: "story-A",
            related_story_id: "story-B",
            occurred_at: "2026-06-01T12:00:01.900Z",
          }),
          makeEvent({
            id: "e-other-article-cluster",
            stage: "cluster",
            canonical_article_id: "art-other",
            story_id: "story-C",
            occurred_at: "2026-06-01T11:50:00.000Z",
          }),
        ],
        { story_id: "story-B" },
      ),
    });

    expect(afterStoryPoll.state.phase).toBe("tracking");
    expect(afterStoryPoll.state.publisherCompleted).toBe(false);
    expect(afterStoryPoll.state.article?.storyId).toBe("story-B");
    expect(afterStoryPoll.state.later).toEqual([]);
    expect(afterStoryPoll.effects).toEqual([]);
  });

  it("lands via publisher stage when publisher-enrich completes post-cluster (ignoring article.clean)", () => {
    let state = reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state;
    state = reduceFollow(state, {
      type: "waiting_page",
      nowMs: t0 + 500,
      page: makePage([makeEvent({ id: "e-norm", stage: "normalize" })]),
    }).state;

    // Pre-cluster publisher-enrich on article.clean must not land.
    const cleanPub = reduceFollow(state, {
      type: "article_activity",
      nowMs: t0 + 1200,
      globeKnowsStory: () => true,
      activity: makeArticleActivity([
        makeEvent({ id: "e-norm", stage: "normalize" }),
        makeEvent({
          id: "e-pub-clean",
          stage: "publisher-enrich",
          input_subject: "article.clean",
          story_id: "",
        }),
      ]),
    });
    expect(cleanPub.state.phase).toBe("tracking");

    // Post-cluster publisher-enrich on article.placed lands when globe knows story.
    const placedPub = reduceFollow(cleanPub.state, {
      type: "article_activity",
      nowMs: t0 + 2000,
      globeKnowsStory: (id) => id === "story-2",
      activity: makeArticleActivity(
        [
          makeEvent({ id: "e-norm", stage: "normalize" }),
          makeEvent({
            id: "e-pub-placed",
            stage: "publisher-enrich",
            input_subject: "article.placed",
            story_id: "story-2",
          }),
        ],
        { story_id: "story-2" },
      ),
    });
    expect(placedPub.state.phase).toBe("landed");
    expect(placedPub.state.landedBy).toBe("publisher");
    expect(placedPub.effects).toEqual([{ type: "focus_story", storyId: "story-2" }]);
  });

  it.each<[ActivityOutcome, string, string]>([
    ["discarded", "duplicate", "Duplicate"],
    ["terminal_failure", "invalid_payload", "Invalid payload"],
    ["skipped", "", "Not recorded"],
  ])(
    "moves to Dropped on terminal outcome %s and allows Follow next recovery",
    (outcome, code, expectedReason) => {
      let state = reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state;
      state = reduceFollow(state, {
        type: "waiting_page",
        nowMs: t0 + 500,
        page: makePage([makeEvent({ id: "e-norm", stage: "normalize" })]),
      }).state;

      const dropped = reduceFollow(state, {
        type: "article_activity",
        nowMs: t0 + 1200,
        activity: makeArticleActivity([
          makeEvent({ id: "e-norm", stage: "normalize" }),
          makeEvent({
            id: "e-drop",
            stage: "classify",
            outcome,
            reason_code: code || undefined,
          }),
        ]),
      });

      expect(dropped.state.phase).toBe("dropped");
      expect(dropped.state.active).toBe(false);
      expect(dropped.state.visible).toBe(true);
      expect(dropped.state.dropped?.stage).toBe("classify");
      expect(dropped.state.dropped?.reasonText).toBe(expectedReason);

      const restarted = reduceFollow(dropped.state, { type: "start", nowMs: t0 + 5000 });
      expect(restarted.state.phase).toBe("waiting");
      expect(restarted.state.active).toBe(true);
      expect(restarted.state.dropped).toBeNull();
    },
  );

  it("times out waiting after 120 s and tracking after 90 s", () => {
    const waiting = reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state;
    const waitTimedOut = reduceFollow(waiting, {
      type: "tick",
      nowMs: t0 + FOLLOW_WAIT_TIMEOUT_MS,
    }).state;
    expect(waitTimedOut.phase).toBe("timed_out");
    expect(waitTimedOut.timeoutKind).toBe("waiting");
    expect(waitTimedOut.active).toBe(false);
    expect(waitTimedOut.visible).toBe(true);

    const tracking = reduceFollow(waiting, {
      type: "waiting_page",
      nowMs: t0 + 1000,
      page: makePage([makeEvent({ id: "e-norm", stage: "normalize" })]),
    }).state;
    const trackTimedOut = reduceFollow(tracking, {
      type: "tick",
      nowMs: t0 + 1000 + FOLLOW_TRACK_TIMEOUT_MS,
    }).state;
    expect(trackTimedOut.phase).toBe("timed_out");
    expect(trackTimedOut.timeoutKind).toBe("tracking");
    expect(trackTimedOut.active).toBe(false);
    expect(trackTimedOut.visible).toBe(true);
  });

  it("handles unavailable capture states without false-disabling split gateway processes", () => {
    expect(
      unavailableReasonFromCoverage(false, "durable activity storage is not configured", undefined),
    ).toBe("durable activity storage is not configured");

    expect(
      unavailableReasonFromCoverage(true, undefined, {
        ...OK_COVERAGE,
        recorder_enabled: false,
        recorder_reason: "activity capture is disabled (DOR_ACTIVITY_ENABLED=false)",
      }),
    ).toBe("activity capture is disabled (DOR_ACTIVITY_ENABLED=false)");

    expect(
      unavailableReasonFromCoverage(true, undefined, {
        ...OK_COVERAGE,
        recorder_enabled: false,
        recorder_reason: "this process does not run pipeline agents",
      }),
    ).toBeNull();

    const waiting = reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state;
    const unavail = reduceFollow(waiting, {
      type: "waiting_page",
      nowMs: t0 + 500,
      page: makePage([], {
        available: true,
        coverage: {
          ...OK_COVERAGE,
          recorder_enabled: false,
          recorder_reason: "activity capture is disabled (DOR_ACTIVITY_ENABLED=false)",
        },
      }),
    }).state;
    expect(unavail.phase).toBe("unavailable");
    expect(unavail.visible).toBe(false);
    expect(unavail.unavailableReason).toContain("DOR_ACTIVITY_ENABLED=false");
  });

  it("does not disable Follow on a mid-follow transient available:false timeout", () => {
    let state = reduceFollow(INITIAL_FOLLOW_STATE, { type: "start", nowMs: t0 }).state;
    state = reduceFollow(state, {
      type: "waiting_page",
      nowMs: t0 + 500,
      page: makePage([makeEvent({ id: "e-norm", stage: "normalize" })]),
    }).state;
    expect(state.phase).toBe("tracking");
    expect(state.hasSucceededOnce).toBe(true);

    // Transient 3 s query timeout returns HTTP 200 with available:false and "activity storage is unavailable".
    const afterBlip = reduceFollow(state, {
      type: "article_activity",
      nowMs: t0 + 1250,
      activity: makeArticleActivity([], {
        available: false,
        reason: "activity storage is unavailable",
        coverage: {
          ...OK_COVERAGE,
          available: false,
          reason: "activity storage is unavailable",
        },
      }),
    });
    expect(afterBlip.state.phase).toBe("tracking");
    expect(afterBlip.state.active).toBe(true);
    expect(afterBlip.state.unavailableReason).toBeNull();
    expect(afterBlip.state.stages).toHaveLength(1);

    // Explicit unconfigured/disabled still transitions to unavailable even after prior success.
    const permanent = reduceFollow(afterBlip.state, {
      type: "article_activity",
      nowMs: t0 + 2000,
      activity: makeArticleActivity([], {
        available: false,
        reason: "durable activity storage is not configured for this gateway",
      }),
    });
    expect(permanent.state.phase).toBe("unavailable");
  });

  it("formats honest stage attribution, validates coordinates, and builds Processing href", () => {
    expect(formatStageAttribution("", "", "completed")).toBe("");
    expect(formatStageAttribution("ollama", "qwen2.5:7b", "completed")).toBe("ollama · qwen2.5:7b");
    expect(formatStageAttribution("", "", "completed_with_fallback")).toBe("fallback");
    expect(formatStageAttribution("heuristic", "", "completed_with_fallback")).toBe(
      "heuristic · fallback",
    );

    expect(extractPlotCoordinates({ place: "Berlin" })).toBeNull();
    expect(extractPlotCoordinates({ lat: 0, lon: 0 })).toBeNull();
    expect(extractPlotCoordinates({ lat: 95, lon: 10 })).toBeNull();
    expect(extractPlotCoordinates({ lat: 52.52, lon: 13.4 })).toEqual({ lat: 52.52, lon: 13.4 });

    expect(processingArticleHref("abc/123")).toBe("/activity?article=abc%2F123");
  });
});

describe("createFollowController", () => {
  function createFakeTimers(startMs: number): {
    timers: FollowTimers;
    advance(ms: number): void;
    pendingCount(): number;
  } {
    let nowMs = startMs;
    let nextId = 1;
    const queue = new Map<number, { at: number; fn: () => void }>();
    return {
      timers: {
        now: () => nowMs,
        setTimeout: (fn, ms) => {
          const id = nextId++;
          queue.set(id, { at: nowMs + Math.max(0, ms), fn });
          return id as unknown as ReturnType<typeof setTimeout>;
        },
        clearTimeout: (id) => {
          queue.delete(id as unknown as number);
        },
      },
      advance: (ms) => {
        const target = nowMs + ms;
        while (true) {
          let earliestId: number | null = null;
          let earliestAt = Infinity;
          for (const [id, entry] of queue) {
            if (entry.at <= target && entry.at < earliestAt) {
              earliestAt = entry.at;
              earliestId = id;
            }
          }
          if (earliestId === null) break;
          const entry = queue.get(earliestId)!;
          queue.delete(earliestId);
          nowMs = entry.at;
          entry.fn();
        }
        nowMs = target;
      },
      pendingCount: () => queue.size,
    };
  }

  it("coordinates mutual exclusion via cameraOwner, pauses polling while hidden, and honors reduced motion", async () => {
    const fake = createFakeTimers(Date.parse("2026-06-01T12:00:00.000Z"));
    const cameraOwner = createCameraOwner();
    const tourCancelled = vi.fn();
    cameraOwner.claim("tour", tourCancelled);

    const pending: {
      signal: AbortSignal | null;
      resolve: ((page: ActivityPage) => void) | null;
    } = { signal: null, resolve: null };
    const fetchPage = vi.fn((_params, signal: AbortSignal) => {
      pending.signal = signal;
      return new Promise<ActivityPage>((resolve, reject) => {
        pending.resolve = resolve;
        signal.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError")));
      });
    });
    const fetcher: FollowFetcher = {
      fetchPage,
      fetchArticle: vi.fn(async () => makeArticleActivity([])),
      fetchStory: vi.fn(async () => makeStoryActivity([])),
    };

    const focusStory = vi.fn(() => true);
    const controller = createFollowController({
      cameraOwner,
      fetcher,
      timers: fake.timers,
      actions: {
        flyToCoordinates: vi.fn(),
        focusStory,
        hasStory: () => true,
        cancelCamera: vi.fn(),
        prefersReducedMotion: () => true,
      },
    });

    // Starting follow cancels the running tour.
    expect(controller.startFollow()).toBe(true);
    expect(tourCancelled).toHaveBeenCalledTimes(1);
    expect(controller.getState().phase).toBe("waiting");
    expect(fetchPage).toHaveBeenCalledTimes(1);

    // Hiding the tab aborts in-flight poll and stops polling; showing resumes.
    controller.setVisible(false);
    expect(pending.signal?.aborted).toBe(true);
    controller.setVisible(true);
    expect(fetchPage).toHaveBeenCalledTimes(2);

    // Lock onto article and land via wire row -> passes instant: true for reduced motion.
    pending.resolve?.(makePage([makeEvent({ id: "e-norm", stage: "normalize" })]));
    await Promise.resolve();
    await Promise.resolve();
    expect(controller.getState().phase).toBe("tracking");

    controller.onWireRow({ articleId: "art-1", storyId: "story-1" });
    expect(controller.getState().phase).toBe("landed");
    expect(focusStory).toHaveBeenCalledWith("story-1", { instant: true });

    // Starting a tour cancels follow cleanly (stops polling & clears timers).
    cameraOwner.claim("tour", vi.fn());
    expect(controller.getState().phase).toBe("idle");
    expect(fake.pendingCount()).toBe(0);

    controller.dispose();
  });

  it("keeps polling across a mid-follow available:false storage timeout", async () => {
    const fake = createFakeTimers(Date.parse("2026-06-01T12:00:00.000Z"));
    const cameraOwner = createCameraOwner();
    const fetchPage = vi.fn(async () =>
      makePage([makeEvent({ id: "e-norm", stage: "normalize" })]),
    );
    const fetchArticle = vi
      .fn()
      .mockResolvedValueOnce(
        makeArticleActivity([], {
          available: false,
          reason: "activity storage is unavailable",
          coverage: {
            ...OK_COVERAGE,
            available: false,
            reason: "activity storage is unavailable",
          },
        }),
      )
      .mockResolvedValueOnce(
        makeArticleActivity([
          makeEvent({ id: "e-norm", stage: "normalize" }),
          makeEvent({ id: "e-cls", stage: "classify", occurred_at: "2026-06-01T12:00:02.000Z" }),
        ]),
      );

    const controller = createFollowController({
      cameraOwner,
      fetcher: {
        fetchPage,
        fetchArticle,
        fetchStory: vi.fn(async () => makeStoryActivity([])),
      },
      timers: fake.timers,
      actions: {
        flyToCoordinates: vi.fn(),
        focusStory: vi.fn(() => true),
        hasStory: () => true,
        cancelCamera: vi.fn(),
        prefersReducedMotion: () => false,
      },
    });

    expect(controller.startFollow()).toBe(true);
    await Promise.resolve();
    await Promise.resolve();
    expect(controller.getState().phase).toBe("tracking");

    // First article poll returns transient available:false -> stays tracking and schedules next poll.
    fake.advance(FOLLOW_POLL_MS);
    await Promise.resolve();
    await Promise.resolve();
    expect(fetchArticle).toHaveBeenCalledTimes(1);
    expect(controller.getState().phase).toBe("tracking");
    expect(controller.getState().active).toBe(true);

    // Next article poll succeeds and updates stages.
    fake.advance(FOLLOW_POLL_MS);
    await Promise.resolve();
    await Promise.resolve();
    expect(fetchArticle).toHaveBeenCalledTimes(2);
    expect(controller.getState().phase).toBe("tracking");
    expect(controller.getState().stages.map((s) => s.stage)).toEqual(["normalize", "classify"]);

    controller.dispose();
  });
});
