/** Typed read-only client for retained story history. */
const API_BASE = (import.meta.env.VITE_API_URL || "").replace(/\/$/, "");

export interface SnapshotArticle {
  id: string;
  source_id?: string;
  source_name?: string;
  title: string;
  url?: string;
  published_at: string;
  lang?: string;
}

export interface SnapshotLocation {
  place_id: string;
  name: string;
  lat: number;
  lon: number;
  precision: number;
  role: number;
  weight: number;
  country?: string;
}

export interface Changes {
  title_changed?: boolean;
  brief_changed?: boolean;
  category_changed?: boolean;
  place_changed?: boolean;
  source_count_changed?: boolean;
  membership_changed?: boolean;
  sources_added?: SnapshotArticle[];
  sources_removed?: SnapshotArticle[];
  truncated?: boolean;
  redacted?: boolean;
}

export interface RevisionSummary {
  id: string;
  revision: number;
  kind: string;
  baseline: boolean;
  recorded_at: string;
  observed_at?: string;
  title: string;
  title_source?: string;
  brief_source?: string;
  brief_model?: string;
  category: number;
  category_backend?: string;
  source_count: number;
  primary_place?: string;
  changes: Changes;
  redacted?: boolean;
  redaction_reason?: string;
}

export interface RelationEvent {
  id: string;
  action: string;
  story_a: string;
  story_b: string;
  story_a_title?: string;
  story_b_title?: string;
  labels_partial?: boolean;
  generation: number;
  type: number;
  direction: number;
  confidence: number;
  strength: number;
  unverified: boolean;
  observed_at?: string;
  recorded_at: string;
  redacted?: boolean;
}

export interface TimelineItem {
  kind: "revision" | "relation";
  revision?: RevisionSummary;
  relation?: RelationEvent;
}

export interface Coverage {
  available: boolean;
  reason?: string;
  capture_start?: number;
  retention_hours: number;
  baseline: boolean;
  story_present: boolean;
  partial: boolean;
  partial_reason?: string;
  read_consistency: string;
  read_consistency_reason?: string;
}

export interface HistoryPage {
  available: boolean;
  reason?: string;
  story_id: string;
  server_time: number;
  coverage: Coverage;
  items: TimelineItem[];
  next_cursor?: string;
  has_more: boolean;
  overlap_ms: number;
  late_recheck_limit: number;
  cursor_expired?: boolean;
}

export interface Snapshot {
  story_id: string;
  title: string;
  title_source?: string;
  brief?: string;
  brief_source?: string;
  brief_model?: string;
  category: number;
  category_backend?: string;
  category_confidence?: number;
  degraded?: boolean;
  fallback?: boolean;
  place_backend?: string;
  place_degraded?: boolean;
  place_fallback?: boolean;
  primary_loc?: string;
  source_count: number;
  first_seen: string;
  updated_at: string;
  locations: SnapshotLocation[] | null;
  articles: SnapshotArticle[] | null;
  locations_truncated?: boolean;
  articles_truncated?: boolean;
}

export interface Relationship {
  story_a: string;
  story_b: string;
  related_story_id: string;
  related_title?: string;
  label_available: boolean;
  generation: number;
  type: number;
  direction: number;
  confidence: number;
  strength: number;
  unverified: boolean;
  observed_at?: string;
  recorded_at: string;
  redacted?: boolean;
}

export interface RevisionDetail {
  available: boolean;
  reason?: string;
  story_id: string;
  server_time: number;
  coverage: Coverage;
  revision: RevisionSummary;
  snapshot: Snapshot;
  relationships: Relationship[] | null;
  relationships_truncated: boolean;
  suppressed_articles?: number;
  partial: boolean;
  partial_reason?: string;
  story_present: boolean;
  redacted?: boolean;
  redaction_reason?: string;
}

export class HistoryHTTPError extends Error {
  readonly status: number;
  readonly payload: unknown;

  constructor(status: number, payload: unknown) {
    super(`story history request failed (${status})`);
    this.name = "HistoryHTTPError";
    this.status = status;
    this.payload = payload;
  }
}

async function readJSON<T>(path: string, signal: AbortSignal): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    credentials: "include",
    cache: "no-store",
    signal,
  });
  const payload = (await response.json().catch(() => ({}))) as T;
  if (!response.ok) throw new HistoryHTTPError(response.status, payload);
  return payload;
}

export async function fetchHistoryPage(
  storyID: string,
  cursor: string,
  signal: AbortSignal,
): Promise<HistoryPage> {
  const search = new URLSearchParams({ limit: "200" });
  if (cursor) search.set("cursor", cursor);
  return readJSON<HistoryPage>(
    `/api/stories/${encodeURIComponent(storyID)}/history?${search.toString()}`,
    signal,
  );
}

export async function fetchRevisionDetail(
  storyID: string,
  revision: number,
  signal: AbortSignal,
): Promise<RevisionDetail> {
  return readJSON<RevisionDetail>(
    `/api/stories/${encodeURIComponent(storyID)}/history/${revision}`,
    signal,
  );
}
