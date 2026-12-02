/** Typed read-only client for the durable processing-activity API. */
const API_BASE = (import.meta.env.VITE_API_URL || "").replace(/\/$/, "");

export type ActivityOutcome =
  | "running"
  | "completed"
  | "completed_with_fallback"
  | "retrying"
  | "discarded"
  | "terminal_failure"
  | "interrupted"
  | "skipped"
  | "unknown";

export type ActivityKind = "attempt_started" | "attempt_finished" | "stage_observed";

export interface ActivityEvent {
  id: string;
  schema_version: number;
  instance_id: string;
  stage: string;
  kind: ActivityKind;
  outcome: ActivityOutcome;
  occurred_at: string;
  input_message_id?: string;
  input_subject?: string;
  stream_domain?: string;
  stream_sequence?: number;
  delivery?: number;
  attempt?: number;
  raw_article_id?: string;
  canonical_article_id?: string;
  story_id?: string;
  related_story_id?: string;
  pair_generation?: number;
  duration_ms?: number;
  source_id?: string;
  source_name?: string;
  title?: string;
  url?: string;
  backend?: string;
  model?: string;
  reason_code?: string;
  summary?: Record<string, unknown>;
}

export interface ActivityCoverage {
  available: boolean;
  reason?: string;
  capture_start?: number;
  retention_hours: number;
  recorder_enabled: boolean;
  recorder_reason?: string;
  queue_depth: number;
  dropped: number;
  write_errors: number;
  partial: boolean;
  partial_reason?: string;
}

export interface ActivityPage {
  available: boolean;
  reason?: string;
  server_time: number;
  events: ActivityEvent[];
  next_cursor?: string;
  has_more: boolean;
  overlap_ms: number;
  late_recheck_limit: number;
  cursor_expired?: boolean;
  coverage: ActivityCoverage;
}

export interface ArticleActivity {
  available: boolean;
  reason?: string;
  server_time: number;
  article_id: string;
  aliases: string[];
  title?: string;
  url?: string;
  source_id?: string;
  source_name?: string;
  story_id?: string;
  events: ActivityEvent[];
  truncated: boolean;
  coverage: ActivityCoverage;
}

export interface StoryActivity {
  available: boolean;
  reason?: string;
  server_time: number;
  story_id: string;
  events: ActivityEvent[];
  truncated: boolean;
  coverage: ActivityCoverage;
}

export class ActivityHTTPError extends Error {
  readonly status: number;
  readonly payload: unknown;

  constructor(status: number, payload: unknown) {
    super(`activity request failed (${status})`);
    this.name = "ActivityHTTPError";
    this.status = status;
    this.payload = payload;
  }
}

function queryString(params: Record<string, string | number | undefined>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === "") continue;
    search.set(key, String(value));
  }
  const encoded = search.toString();
  return encoded ? `?${encoded}` : "";
}

async function readJSON<T>(path: string, signal: AbortSignal): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    credentials: "include",
    cache: "no-store",
    signal,
  });
  const payload = (await response.json().catch(() => ({}))) as T;
  if (!response.ok) throw new ActivityHTTPError(response.status, payload);
  return payload;
}

export async function fetchActivityPage(
  params: {
    tail?: boolean;
    cursor?: string;
    since?: string;
    stage?: string;
    outcome?: string;
    story?: string;
    q?: string;
    limit?: number;
  },
  signal: AbortSignal,
): Promise<ActivityPage> {
  return readJSON<ActivityPage>(
    `/api/activity${queryString({
      tail: params.tail ? 1 : undefined,
      cursor: params.cursor,
      since: params.since,
      stage: params.stage,
      outcome: params.outcome,
      story: params.story,
      q: params.q,
      limit: params.limit,
    })}`,
    signal,
  );
}

export async function fetchArticleActivity(
  id: string,
  signal: AbortSignal,
): Promise<ArticleActivity> {
  return readJSON<ArticleActivity>(
    `/api/activity/articles/${encodeURIComponent(id)}?limit=500`,
    signal,
  );
}

export async function fetchStoryActivity(id: string, signal: AbortSignal): Promise<StoryActivity> {
  return readJSON<StoryActivity>(
    `/api/activity/stories/${encodeURIComponent(id)}?limit=500`,
    signal,
  );
}
