import type { ActivityEvent, ActivityOutcome } from "./api";

export const MAX_LIST_EVENTS = 400;
export const MAX_PENDING_EVENTS = 200;

export const ASYNC_STAGES = new Set(["relation", "editor"]);
export const EXPECTED_ARTICLE_STAGES = ["normalize", "classify", "plot", "embed", "cluster"];

const STAGES: Record<string, { label: string; job: string; order: number }> = {
  normalize: {
    label: "Normalize",
    job: "Clean the publisher report and assign its canonical article identity.",
    order: 10,
  },
  classify: {
    label: "Classify topic",
    job: "Decide the report category from rules, source hints or a model path.",
    order: 20,
  },
  plot: {
    label: "Resolve place",
    job: "Resolve a location and the precision Dor can defend.",
    order: 21,
  },
  embed: {
    label: "Build semantic vector",
    job: "Create the vector representation used to group similar coverage.",
    order: 22,
  },
  cluster: {
    label: "Group coverage",
    job: "Assign the report to a new or existing story.",
    order: 30,
  },
  "publisher-enrich": {
    label: "Publish enrichment",
    job: "Write the enriched report to the shared story view.",
    order: 40,
  },
  "publisher-story": {
    label: "Publish story",
    job: "Write grouped story changes to the shared view.",
    order: 41,
  },
  "publisher-alert": {
    label: "Publish alert",
    job: "Evaluate the story against saved alert rules.",
    order: 42,
  },
  "matcher-articles": {
    label: "Match article",
    job: "Run the optional article match path.",
    order: 50,
  },
  "matcher-stories": {
    label: "Match story",
    job: "Run the optional story match path.",
    order: 51,
  },
  relation: {
    label: "Link related stories",
    job: "Asynchronous relationship judgment. This is optional work, not a required step for every report.",
    order: 60,
  },
  editor: {
    label: "Write story brief",
    job: "Asynchronous story brief generation. It appears only when the editor observed a result.",
    order: 61,
  },
  notifier: {
    label: "Notify",
    job: "Deliver a matched alert notification.",
    order: 70,
  },
  echo: {
    label: "Echo probe",
    job: "Test consumer used to verify message flow.",
    order: 80,
  },
};

export const STAGE_IDS = Object.keys(STAGES);

export const OUTCOME_IDS: ActivityOutcome[] = [
  "running",
  "completed",
  "completed_with_fallback",
  "retrying",
  "discarded",
  "terminal_failure",
  "interrupted",
  "skipped",
  "unknown",
];

export function stageInfo(stage: string): { label: string; job: string; order: number } {
  return (
    STAGES[stage] ?? {
      label: humanize(stage || "unknown stage"),
      job: "Observed pipeline stage.",
      order: 900,
    }
  );
}

export function humanize(value: string): string {
  const spaced = value.replace(/[_-]+/g, " ").trim();
  if (!spaced) return "Unknown";
  return spaced.charAt(0).toUpperCase() + spaced.slice(1);
}

export function humanSummaryKey(key: string): string {
  return humanize(key);
}

export function shortID(value: string | undefined): string {
  if (!value) return "";
  return value.length > 18 ? `${value.slice(0, 10)}…${value.slice(-6)}` : value;
}

export function boundedID(value: string | null | undefined): boolean {
  if (!value) return false;
  if (value.length > 200 || value.trim() !== value) return false;
  for (let index = 0; index < value.length; index++) {
    const code = value.charCodeAt(index);
    const char = value[index];
    if (code <= 0x20 || code === 0x7f || char === "/" || char === "\\") return false;
  }
  return true;
}

export function safeInternalPath(value: string | null | undefined): string | null {
  const raw = value?.trim();
  if (!raw || !raw.startsWith("/") || raw.startsWith("//")) return null;
  for (let index = 0; index < raw.length; index++) {
    const code = raw.charCodeAt(index);
    if (code < 0x20 || code === 0x7f || raw[index] === "\\") return null;
  }
  try {
    const parsed = new URL(raw, window.location.origin);
    if (parsed.origin !== window.location.origin) return null;
    return `${parsed.pathname}${parsed.search}${parsed.hash}`;
  } catch {
    return null;
  }
}

export type Tone = "ok" | "warn" | "bad" | "muted" | "info";

export interface OutcomeView {
  label: string;
  detail: string;
  tone: Tone;
}

const OUTCOMES: Record<ActivityOutcome, OutcomeView> = {
  running: {
    label: "Observed running",
    detail: "A start was recorded and no terminal observation is available.",
    tone: "info",
  },
  completed: {
    label: "Completed",
    detail: "The executed path returned a completed result.",
    tone: "ok",
  },
  completed_with_fallback: {
    label: "Completed with fallback",
    detail: "The stage finished, but the executed path used a fallback or degraded result.",
    tone: "warn",
  },
  retrying: {
    label: "Retrying",
    detail: "The handler reported a retryable failure. A later attempt may exist.",
    tone: "warn",
  },
  discarded: {
    label: "Discarded / deduplicated",
    detail: "The report was intentionally not forwarded. This is not a crash.",
    tone: "muted",
  },
  terminal_failure: {
    label: "Terminal failure",
    detail: "The handler reported a terminal failure for this observation.",
    tone: "bad",
  },
  interrupted: {
    label: "Interrupted",
    detail: "The attempt was interrupted before a normal completion was observed.",
    tone: "warn",
  },
  skipped: {
    label: "Skipped",
    detail: "The executed path explicitly skipped this work.",
    tone: "muted",
  },
  unknown: {
    label: "Unknown",
    detail: "No definitive outcome was recorded.",
    tone: "muted",
  },
};

export function outcomeLabel(outcome: ActivityOutcome): string {
  return OUTCOMES[outcome]?.label ?? "Unknown";
}

export function outcomeView(event: ActivityEvent | undefined, startOnly = false): OutcomeView {
  if (startOnly) {
    return {
      label: "Started · completion not captured",
      detail:
        "A start event was recorded without a finish event. This is unknown, not proof of success or failure. Elapsed time is not used as a liveness signal.",
      tone: "muted",
    };
  }
  return event ? (OUTCOMES[event.outcome] ?? OUTCOMES.unknown) : OUTCOMES.unknown;
}

export interface StageGroup {
  stage: string;
  label: string;
  job: string;
  order: number;
  events: ActivityEvent[];
  latest: ActivityEvent;
  startOnly: boolean;
  attempts: number;
}

function eventTime(event: ActivityEvent): number {
  const parsed = Date.parse(event.occurred_at);
  return Number.isFinite(parsed) ? parsed : 0;
}

export function compareEvents(a: ActivityEvent, b: ActivityEvent): number {
  const time = eventTime(a) - eventTime(b);
  if (time !== 0) return time;
  return a.id.localeCompare(b.id);
}

function attemptKey(event: ActivityEvent): string {
  return [event.stage, event.input_message_id ?? "", event.delivery ?? 0, event.attempt ?? 0].join(
    "|",
  );
}

export function groupStages(events: ActivityEvent[]): StageGroup[] {
  const sorted = [...events].sort(compareEvents);
  const groups = new Map<string, ActivityEvent[]>();
  for (const event of sorted) {
    const key = event.stage || "unknown";
    const list = groups.get(key);
    if (list) list.push(event);
    else groups.set(key, [event]);
  }
  const out: StageGroup[] = [];
  for (const [stage, list] of groups) {
    const latest = list[list.length - 1]!;
    const finishKeys = new Set(
      list.filter((event) => event.kind === "attempt_finished").map(attemptKey),
    );
    const startOnly = latest.kind === "attempt_started" && !finishKeys.has(attemptKey(latest));
    const attempts = new Set(
      list.filter((event) => event.kind === "attempt_started").map(attemptKey),
    ).size;
    const info = stageInfo(stage);
    out.push({
      stage,
      label: info.label,
      job: info.job,
      order: info.order,
      events: list,
      latest,
      startOnly,
      attempts,
    });
  }
  return out.sort((a, b) => a.order - b.order || a.stage.localeCompare(b.stage));
}

export function latestGroups(events: ActivityEvent[]): StageGroup[] {
  return groupStages(events).sort((a, b) => compareEvents(b.latest, a.latest) || a.order - b.order);
}

export interface ReportRow {
  key: string;
  articleID: string;
  storyID: string;
  title: string;
  source: string;
  url: string;
  latest: ActivityEvent;
  startOnly: boolean;
  eventCount: number;
  stageCount: number;
}

export function reportRows(events: ActivityEvent[]): ReportRow[] {
  const grouped = new Map<
    string,
    { articleID: string; storyID: string; events: ActivityEvent[] }
  >();
  for (const event of events) {
    const articleID = event.canonical_article_id || event.raw_article_id || "";
    const storyID = event.story_id || event.related_story_id || "";
    if (!articleID && !storyID) continue;
    // Story-level relationship/editor observations do not belong to one
    // article. Keep them selectable as story work rather than inventing an
    // article identity for them.
    const key = articleID ? `article:${articleID}` : `story:${storyID}`;
    const group = grouped.get(key);
    if (group) {
      group.events.push(event);
      if (!group.storyID && storyID) group.storyID = storyID;
    } else {
      grouped.set(key, { articleID, storyID, events: [event] });
    }
  }
  const rows: ReportRow[] = [];
  for (const [key, group] of grouped) {
    const list = group.events;
    const stages = groupStages(list);
    const latestGroup = [...stages].sort(
      (a, b) => compareEvents(b.latest, a.latest) || a.order - b.order,
    )[0];
    if (!latestGroup) continue;
    let title = "";
    let source = "";
    let url = "";
    for (const event of [...list].sort((a, b) => compareEvents(b, a))) {
      if (!title && event.title) title = event.title;
      if (!title && !group.articleID) {
        const headline = event.summary?.story_title || event.summary?.title;
        if (typeof headline === "string") title = headline;
      }
      if (!source && event.source_name) source = event.source_name;
      if (!url && event.url) url = event.url;
    }
    rows.push({
      key,
      articleID: group.articleID,
      storyID: group.storyID,
      title:
        title || (group.articleID ? "Untitled report" : "Story update"),
      source: source && !/^story[-_ ]level observation$/i.test(source) ? source : "",
      url,
      latest: latestGroup.latest,
      startOnly: latestGroup.startOnly,
      eventCount: list.length,
      stageCount: stages.length,
    });
  }
  return rows.sort((a, b) => compareEvents(b.latest, a.latest));
}

export interface StoryArticleChoice {
  id: string;
  title: string;
  source: string;
  url: string;
  latest: ActivityEvent;
}

export function storyArticleChoices(events: ActivityEvent[]): StoryArticleChoice[] {
  const byID = new Map<string, StoryArticleChoice>();
  for (const event of [...events].sort(compareEvents)) {
    const id = event.canonical_article_id || event.raw_article_id;
    if (!id) continue;
    const previous = byID.get(id);
    byID.set(id, {
      id,
      title: event.title || previous?.title || "",
      source: event.source_name || previous?.source || "",
      url: event.url || previous?.url || "",
      latest: event,
    });
  }
  return [...byID.values()].sort((a, b) => compareEvents(b.latest, a.latest));
}

export function mergeEventLists(
  previous: ActivityEvent[],
  incoming: ActivityEvent[],
  cap: number,
): ActivityEvent[] {
  if (incoming.length === 0) return previous;
  const byID = new Map<string, ActivityEvent>();
  for (const event of previous) byID.set(event.id, event);
  for (const event of incoming) byID.set(event.id, event);
  const merged = [...byID.values()].sort(compareEvents);
  return merged.length > cap ? merged.slice(merged.length - cap) : merged;
}

export function summaryEntries(event: ActivityEvent): Array<[string, string]> {
  const out: Array<[string, string]> = [];
  for (const [key, value] of Object.entries(event.summary ?? {})) {
    if (value === null || value === undefined) continue;
    if (typeof value === "string") out.push([key, value]);
    else if (typeof value === "number" || typeof value === "boolean")
      out.push([key, String(value)]);
  }
  return out.sort((a, b) => a[0].localeCompare(b[0]));
}

export function relationTypeLabel(value: unknown): string {
  if (typeof value !== "string" || !value) return "Relationship type not recorded";
  return humanize(value.replace(/^LINK_TYPE_/i, "").toLowerCase());
}

export function relationDirectionLabel(value: unknown): string {
  if (typeof value !== "string" || !value) return "Direction not recorded";
  const normalized = value.replace(/^DIRECTION_/i, "");
  if (normalized === "A_TO_B") return "A → B";
  if (normalized === "B_TO_A") return "B → A";
  return "Direction unclear";
}

export function eventModelLabel(event: ActivityEvent): string {
  const backend = event.backend?.trim();
  const model = event.model?.trim();
  if (backend && model) return `${backend} · ${model}`;
  if (model) return model;
  if (backend) return backend;
  if (event.outcome === "completed_with_fallback") return "fallback result";
  return "attribution not recorded";
}

export function stageStatusLabel(group: StageGroup): string {
  return outcomeView(group.latest, group.startOnly).label;
}
