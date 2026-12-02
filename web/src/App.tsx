import { StatePanel } from "./ui/state-panel";
import { StartFresh, readSince } from "./ui/start-fresh";
import { For, Show, createEffect, createMemo, createSignal, onCleanup, onMount, untrack } from "solid-js";
import { createVirtualizer } from "@tanstack/solid-virtual";
import type { Category, Link, Precision, Role, WireRow } from "./gen/dor/v1/dor_pb";
import { afterShellPaint } from "./globe/load";
import { createFocusHandler } from "./globe/focus-events";
import { shouldIgnoreGlobeKeys, isTypingTarget } from "./keyboard";
import {
  nextDistinctStoryIndex,
  nextSelectionIndex,
  selectionKeyForStory,
  keepSelectionForStory,
} from "./globe/selection";
import { TtlLruCache, LatestRequest } from "./text-cache";
import { BriefLoader, type BriefProvenance, type StoryText } from "./brief";
import { createCameraOwner } from "./demo/camera-owner";
import {
  createTourController,
  INITIAL_TOUR_STATE,
  type TourStartResult,
  type TourState,
} from "./demo/tour";
import {
  createFollowController,
  FOLLOW_PLACED_ZOOM,
  INITIAL_FOLLOW_STATE,
  type FollowState,
} from "./demo/follow";
import { FollowControl } from "./demo/FollowControl";
import {
  FirstRunHint,
  loadFirstRunHintDismissed,
  saveFirstRunHintDismissed,
} from "./demo/FirstRunHint";
import { FollowTicker } from "./demo/FollowTicker";
import { TourCaption, TourHandoffToast } from "./demo/TourCaption";
import { TourControl } from "./demo/TourControl";
import { attachTourInterrupt } from "./demo/tour-interrupt";
import { loadTourPins, MAX_TOUR_PINS, saveTourPins, toggleTourPin } from "./demo/tour-pins";
import { LruCache } from "./worker/lru";
import type { LiveStory, StorySummary } from "./globe/live-data";
import { ARC_MIN_STRENGTH, DEFAULT_STRENGTH_FLOOR, categoryColor, categoryLabel } from "./globe/encoding";
import { newsChime } from "./live/chime";
import { connectionLabel, connectionStatusCopy } from "./live/connection";
import { mergeWireRow } from "./live/wire";
import { wireLocation } from "./live/wire-location";
import { arrivalBars, arrivalRate, RECENT_IDENTITY_LIMIT } from "./live/wire-arrivals";
import { matchesSourceFilter, sourceFilterIds } from "./live/source-names";
import { nextTabStop } from "./ui/focus";
import { channelLabel } from "./ui/labels";
import { AppHeader } from "./ui/app-header";
import { SourceLink, safeArticleURL } from "./ui/source-link";
import {
  localClock,
  localTime,
  localDateTime,
  localZone,
  refreshDisplayTimeEnvironment,
} from "./display-time";
import { describeRelationship, groupLinksByStrength, relationshipStrengthTier } from "./ui/links";
import { nextSearchIndex } from "./ui/search";
import { sheetSwipeDirection } from "./ui/sheet-gesture";
import {
  wireMetadataProvenance,
  wirePlace,
  wirePublishMs,
  wireSourceName,
  wireTime,
  type WireStoryContext,
} from "./live/wire-display";
import { sortArrivals } from "./live/wire-order";
import {
  AlertInbox,
  approximateLabel,
  historyIdentity,
  toHistory,
  type AlertToast,
  type AlertHitRecord,
  type IncomingAlert,
} from "./live/alerts";
import type { LiveGlobe, FocusDetails, GlobeState, HoveredCluster, LinkInfo } from "./globe/runtime";
import type {
  ConnectionState,
  SourceHealth,
  WireFilters,
  WorkerMessage,
  WorkerStatus,
} from "./worker/messages";

const CATEGORIES: Array<{ label: string; category: Category; color: string }> = [
  { label: "Conflict", category: 1, color: "#ff4f6e" },
  { label: "Economy", category: 3, color: "#ffc25c" },
  { label: "Politics", category: 2, color: "#b9a0ff" },
  { label: "Climate", category: 5, color: "#45f0a6" },
  { label: "Tech", category: 4, color: "#5ef2ff" },
  { label: "Disaster", category: 6, color: "#ff7a45" },
];

const EMPTY_GLOBE: GlobeState = {
  ready: false,
  storyCount: 0,
  linkCount: 0,
  focused: null,
  topStoryIds: [],
  topStories: [],
  edgeMarkers: [],
  secondDegree: false,
  quality: 0,
  tileFailed: false,
  scale: null,
  match: { active: false, matched: 0, total: 0 },
};

/** Briefs/details appear after the Editor writes them; retry soon, not never. */
const BRIEF_RETRY_MS = 5_000;

type WireItem = {
  row: WireRow;
  key: string;
  receivedAt: number;
  /** Monotonic arrival ordinal for same-millisecond receipt ties. */
  ordinal: number;
  hydrated: boolean;
};

type DisplayRow = { kind: "article"; key: string; item: WireItem; folded?: number };

/** Live arrivals keep their New text-and-background treatment this long. */
const NEW_TREATMENT_MS = 8_000;

function hexColor(category: number): string {
  const rgb = categoryColor(category);
  return `#${rgb.map((value) => value.toString(16).padStart(2, "0")).join("")}`;
}

function articleKey(row: WireRow): string {
  return row.articleId || `${row.source}:${row.at}:${row.title}`;
}

function healthLabel(health: SourceHealth): string {
  if (health.ok === null) return "SOURCE HEALTH —";
  if (health.sourcesTotal > 0) {
    return `SOURCES ${health.sourcesOk}/${health.sourcesTotal}`;
  }
  return health.ok ? "SOURCE HEALTH OK" : "SOURCE HEALTH DEGRADED";
}

function healthClass(health: SourceHealth): string {
  if (health.ok === null) return "unknown";
  return health.ok ? "ok" : "bad";
}

/** HTTP history uses ISO; live alert history uses Unix seconds. Display only. */
function alertFiredMs(value: AlertHitRecord["fired_at"]): number {
  return typeof value === "string" ? Date.parse(value) : value * 1000;
}

function relativeTime(unixSeconds: number, nowMs: number): string {
  if (!Number.isFinite(unixSeconds) || unixSeconds <= 0) return "—";
  const delta = Math.max(0, Math.floor(nowMs / 1000 - unixSeconds));
  if (delta < 60) return `${delta}s ago`;
  if (delta < 3600) return `${Math.floor(delta / 60)}m ago`;
  if (delta < 86_400) return `${Math.floor(delta / 3600)}h ago`;
  return `${Math.floor(delta / 86_400)}d ago`;
}

function precisionLabel(precision: Precision): string {
  switch (precision) {
    case 0:
      return "COUNTRY";
    case 1:
      return "REGION";
    case 2:
      return "CITY";
    case 3:
      return "STREET";
    case 4:
      return "POINT";
  }
  return "UNKNOWN";
}

function roleLabel(role: Role): string {
  switch (role) {
    case 0:
      return "Venue";
    case 1:
      return "Origin";
    case 2:
      return "Party";
    case 3:
      return "Affected";
    case 4:
      return "Mentioned";
  }
  return "Mentioned";
}

function directionLabel(link: LinkInfo): string {
  if (link.direction === 0) return `${link.aPlace} → ${link.bPlace}`;
  if (link.direction === 1) return `${link.bPlace} → ${link.aPlace}`;
  return `${link.aPlace} · ${link.bPlace}`;
}

type PlaceRow = {
  key: string;
  name: string;
  fullName: string;
  role: Role;
  precision: Precision;
  count: number;
};

const ROLE_PRIORITY: Record<number, number> = { 0: 0, 1: 1, 2: 2, 3: 3, 4: 4 };

function shortPlaceName(name: string): string {
  const parts = name
    .split(",")
    .map((part) => part.trim())
    .filter(Boolean);
  if (parts.length === 0) return "Unknown place";
  const filtered: string[] = [parts[0]!];
  for (const part of parts.slice(1)) {
    if (part.toLowerCase() === filtered[0]!.toLowerCase()) continue;
    filtered.push(part);
  }
  if (filtered.length <= 2) return filtered.join(", ");
  return `${filtered[0]}, ${filtered[filtered.length - 1]}`;
}

/** Compact map/timeline label: the city, not its admin chain. */
function compactPlaceName(name: string): string {
  return name.split(",")[0]?.trim() || name;
}

/** Collapse the same place repeated by different source articles. */
function displayPlaces(locations: StorySummary["locations"]): PlaceRow[] {
  const rows = new Map<string, PlaceRow>();
  for (const location of locations) {
    const key =
      location.placeId ||
      `${shortPlaceName(location.name).toLowerCase()}|${location.lat.toFixed(2)},${location.lon.toFixed(2)}`;
    const existing = rows.get(key);
    if (existing) {
      if ((ROLE_PRIORITY[location.role] ?? 4) < (ROLE_PRIORITY[existing.role] ?? 4)) {
        existing.role = location.role;
      }
      if (location.precision > existing.precision) existing.precision = location.precision;
      existing.count++;
      continue;
    }
    rows.set(key, {
      key,
      name: shortPlaceName(location.name),
      fullName: location.name,
      role: location.role,
      precision: location.precision,
      count: 1,
    });
  }
  return [...rows.values()];
}

function linkOrder(link: LinkInfo): {
  first: { id: string; title: string; place: string };
  second: { id: string; title: string; place: string };
  arrow: string;
} {
  const a = { id: link.aId, title: link.aTitle, place: link.aPlace };
  const b = { id: link.bId, title: link.bTitle, place: link.bPlace };
  if (link.direction === 1) return { first: b, second: a, arrow: "→" };
  if (link.direction === 2) return { first: a, second: b, arrow: "↔" };
  return { first: a, second: b, arrow: "→" };
}

function distanceKm(lat1: number, lon1: number, lat2: number, lon2: number): number {
  const toRad = Math.PI / 180;
  const dLat = (lat2 - lat1) * toRad;
  const dLon = (lon2 - lon1) * toRad;
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(lat1 * toRad) * Math.cos(lat2 * toRad) * Math.sin(dLon / 2) ** 2;
  return 2 * 6371 * Math.asin(Math.min(1, Math.sqrt(a)));
}

function bearingLabel(lat1: number, lon1: number, lat2: number, lon2: number): string {
  const toRad = Math.PI / 180;
  const y = Math.sin((lon2 - lon1) * toRad) * Math.cos(lat2 * toRad);
  const x =
    Math.cos(lat1 * toRad) * Math.sin(lat2 * toRad) -
    Math.sin(lat1 * toRad) * Math.cos(lat2 * toRad) * Math.cos((lon2 - lon1) * toRad);
  const bearing = ((Math.atan2(y, x) * 180) / Math.PI + 360) % 360;
  if (bearing >= 45 && bearing < 135) return "east";
  if (bearing >= 135 && bearing < 225) return "south";
  if (bearing >= 225 && bearing < 315) return "west";
  return "north";
}

function typeName(type: number): string {
  return type === 0 ? "Causal" : type === 1 ? "Reaction" : "Thematic";
}

type LinkWhy = {
  loading: boolean;
  available: boolean;
  why?: string;
  error?: string;
};

type StoryArticle = {
  article_id: string;
  source_id: string;
  source_name: string;
  url: string;
  title: string;
  published_at: number;
  published_at_iso?: string;
  lang?: string;
};

type StorySource = {
  id: string;
  name: string;
  url: string;
  article_count: number;
  health?: string;
};

type StoryDetails = {
  story: {
    id: string;
    title: string;
    brief?: string;
    brief_available?: boolean;
    brief_source?: BriefProvenance;
    title_source?: string;
    category: string;
    category_backend?: string;
    category_confidence?: number;
    degraded?: boolean;
    fallback?: boolean;
    place_backend?: string;
    place_degraded?: boolean;
    place_fallback?: boolean;
    source_count: number;
    first_seen: number;
    updated_at: number;
  };
  articles: StoryArticle[];
  sources: StorySource[];
  articles_truncated?: boolean;
};

type AlertRecord = {
  id: string;
  prompt: string;
  min_sources: number;
  region: string;
  strictness: number;
  channels: string[];
  enabled: boolean;
  ntfy_topic?: string;
  created_at?: string;
  updated_at?: string;
};

type BacktestResult = {
  would_fire: number;
  stories: Array<{
    story_id: string;
    title: string;
    source_count: number;
    score: number;
  }>;
  approx?: boolean;
  took_ms?: number;
  available?: boolean;
  error?: string;
};

type HistogramPayload = {
  start: number;
  end: number;
  hours: number;
  bins: number[];
  count: number;
  available: boolean;
  error?: string;
};

// Must match the gateway's maxClientPrompts/maxPromptRunes and the matcher's
// bounds so the chip the UI looks up scores by is the prompt the server
// actually evaluated.
const MAX_PROMPTS = 8;
const MAX_PROMPT_CHARS = 300;

const EMPTY_FILTERS: WireFilters = {
  categories: [],
  regions: [],
  minSources: 0,
  lang: [],
  sources: [],
  lat: 0,
  lon: 0,
  radiusKm: 0,
};

const API_BASE = (import.meta.env.VITE_API_URL || "").replace(/\/$/, "");

/** Establish the anonymous alert session before the WebSocket or alert reads. */
let sessionBootstrap: Promise<void> | null = null;
function ensureSession(): Promise<void> {
  if (!sessionBootstrap) {
    sessionBootstrap = fetch(`${API_BASE}/api/session`, {
      credentials: "include",
      cache: "no-store",
    })
      .then(() => undefined)
      .catch(() => {
        sessionBootstrap = null;
      });
  }
  return sessionBootstrap;
}

/** Fetch one lazy brief; the caller owns caching and focus checks. */
async function fetchStoryBrief(storyId: string): Promise<StoryText> {
  const response = await fetch(`${API_BASE}/api/text?story_id=${encodeURIComponent(storyId)}`, {
    credentials: "include",
  });
  const payload = (await response.json()) as {
    available?: boolean;
    title?: string;
    brief?: string;
    provenance?: BriefProvenance;
    error?: string;
  };
  return {
    loading: false,
    available: Boolean(payload.available) && Boolean(payload.brief),
    ...(payload.title ? { title: payload.title } : {}),
    ...(payload.brief ? { brief: payload.brief } : {}),
    provenance: payload.provenance ?? "none",
    ...(payload.error ? { error: payload.error } : {}),
  };
}

export function App() {
  const [since, setSince] = createSignal(readSince(location.search));
  const [soundMuted, setSoundMuted] = createSignal(newsChime.isMuted());
  let mapContainer!: HTMLDivElement;
  let scrollElement!: HTMLDivElement;
  let searchInput!: HTMLInputElement;
  let liveGlobe: LiveGlobe | null = null;
  let worker: Worker | null = null;
  let disposed = false;
  const loadAbort = new AbortController();
  let workerFrameHandle: number | null = null;
  let workerFrameReady = true;
  let workerBounds: unknown = null;
  let flushTimer: ReturnType<typeof setTimeout> | null = null;
  let clockTimer: ReturnType<typeof setInterval> | null = null;
  let histogramTimer: ReturnType<typeof setInterval> | null = null;
  // Monotonic ordinal for same-millisecond arrival ties. Never resets while
  // the app is mounted, so receipt order stays stable across batches.
  let nextOrdinal = 0;
  // key -> expiry timestamp for the 8 s New treatment, pruned as `now` ticks.
  const newExpiry = new Map<string, number>();

  const [now, setNow] = createSignal(Date.now());
  const [connection, setConnection] = createSignal<ConnectionState>("connecting");
  const [lastSeq, setLastSeq] = createSignal(0);
  const [lastArrivalAt, setLastArrivalAt] = createSignal<number | null>(null);
  const [reconnectIn, setReconnectIn] = createSignal<number | null>(null);
  const [health, setHealth] = createSignal<SourceHealth>({
    ok: null,
    sourcesOk: 0,
    sourcesTotal: 0,
    detail: "health unavailable",
  });
  const [globe, setGlobe] = createSignal<GlobeState>(EMPTY_GLOBE);
  const [focus, setFocus] = createSignal<FocusDetails | null>(null);
  const [wireRows, setWireRows] = createSignal<WireItem[]>([]);
  const [wireArrivals, setWireArrivals] = createSignal<number[]>([]);
  const [pendingNew, setPendingNew] = createSignal(0);
  // Live story titles and source counts for wire join lines. A version signal
  // makes the map reactive without copying thousands of entries per patch.
  type LocatedWireStory = WireStoryContext & {
    firstSeen: number;
    index: number;
    location: { lng: number; lat: number };
  };
  const storyContexts = new Map<string, LocatedWireStory>();
  const storyContextSlots = new Map<number, string>();
  const [storyContextVersion, setStoryContextVersion] = createSignal(0);
  const setStoryContexts = (summaries: LiveStory[]): void => {
    storyContexts.clear();
    storyContextSlots.clear();
    rememberStoryContexts(summaries);
  };
  const rememberStoryContexts = (summaries: LiveStory[]): void => {
    let changed = false;
    for (const entry of summaries) {
      const id = entry?.story?.id;
      if (!id) continue;
      const title = entry.story.title ?? "";
      const sourceCount = Number(entry.story.sourceCount) || 0;
      const place = entry.place || entry.story.locations?.[entry.story.primary]?.name || "";
      const previous = storyContexts.get(id);
      if (
        previous?.title === title &&
        previous.firstSeen === Number(entry.story.firstSeen) * 1000 &&
        previous.sourceCount === sourceCount &&
        previous.place === place &&
        previous.index === entry.index &&
        previous.location.lng === entry.lng &&
        previous.location.lat === entry.lat
      ) {
        continue;
      }
      const oldId = storyContextSlots.get(entry.index);
      if (oldId && oldId !== id) storyContexts.delete(oldId);
      storyContextSlots.set(entry.index, id);
      storyContexts.set(id, {
        firstSeen: Number(entry.story.firstSeen) * 1000,
        title,
        sourceCount,
        place,
        index: entry.index,
        location: { lng: entry.lng, lat: entry.lat },
      });
      changed = true;
      if (storyContexts.size > 6000) {
        const oldest = storyContexts.keys().next().value;
        if (oldest !== undefined) {
          storyContextSlots.delete(storyContexts.get(oldest)!.index);
          storyContexts.delete(oldest);
        }
      }
    }
    if (changed) setStoryContextVersion((version) => version + 1);
  };
  const storyContext = (storyId: string): LocatedWireStory | undefined => {
    storyContextVersion();
    return storyId ? storyContexts.get(storyId) : undefined;
  };
  const [freshKeys, setFreshKeys] = createSignal<Set<string>>(new Set<string>());
  const seenArrivalKeys = new Set<string>();
  const seenPairs = new Set<string>();
  const newPairs = new Map<string, number>();
  const relations = new Map<string, Link>();
  const relationSlots = new Map<number, string>();
  const [relationVersion, setRelationVersion] = createSignal(0);
  const [pendingLinks, setPendingLinks] = createSignal(0);
  const [arrivalHover, setArrivalHover] = createSignal<string | null>(null);
  const [hoveredCluster, setHoveredCluster] = createSignal<HoveredCluster | null>(null);
  let hoverCardInside = false;
  let hoverCloseTimer: ReturnType<typeof setTimeout> | null = null;
  const clearHoverCloseTimer = (): void => {
    if (hoverCloseTimer !== null) {
      clearTimeout(hoverCloseTimer);
      hoverCloseTimer = null;
    }
  };
  const handleClusterHover = (next: HoveredCluster | null): void => {
    if (next) {
      clearHoverCloseTimer();
      setHoveredCluster(next);
      return;
    }
    if (hoverCardInside) return;
    clearHoverCloseTimer();
    hoverCloseTimer = setTimeout(() => {
      hoverCloseTimer = null;
      if (!hoverCardInside) setHoveredCluster(null);
    }, 260);
  };
  const dismissHoveredCluster = (): void => {
    hoverCardInside = false;
    clearHoverCloseTimer();
    setHoveredCluster(null);
  };
  const [expandedCoverage, setExpandedCoverage] = createSignal(new Set<string>());
  const pairKey = (link: Link): string => JSON.stringify([link.a, link.b].sort());
  const relationContext = (
    storyId: string,
    receivedAt: number,
  ): { text: string; fresh: boolean } | undefined => {
    relationVersion();
    const touching = [...relations.entries()].filter(
      ([, link]) => link.a === storyId || link.b === storyId,
    );
    touching.sort(
      ([firstKey, first], [secondKey, second]) =>
        Number(newPairs.has(secondKey)) - Number(newPairs.has(firstKey)) ||
        first.type - second.type ||
        second.strength - first.strength,
    );
    for (const [key, link] of touching) {
      const other = storyContext(link.a === storyId ? link.b : link.a);
      if (!other?.title) continue;
      const outgoing =
        (link.dir === 0 && link.a === storyId) ||
        (link.dir === 1 && link.b === storyId);
      const label =
        link.unverified || link.type === 2 || link.dir === 2
          ? "Related to"
          : link.type === 1
            ? outgoing
              ? "Prompted"
              : "Reaction to"
            : outgoing
              ? "Caused"
              : "Caused by";
      return { text: `${label} ${other.title}`, fresh: (newPairs.get(key) ?? 0) >= receivedAt };
    }
  };
  const arrivalKind = (item: WireItem): "New story" | "+1 source" => {
    const context = storyContext(item.row.storyId);
    return context?.firstSeen
      ? Math.abs(item.receivedAt - context.firstSeen) <= 120_000
        ? "New story"
        : "+1 source"
      : (context?.sourceCount ?? 1) <= 1
        ? "New story"
        : "+1 source";
  };
  const pendingSummary = (): string => {
    pendingNew();
    const stories = new Set<string>();
    const updates = new Set<string>();
    let updateCount = 0;
    for (const item of pendingWire) {
      if (item.hydrated) continue;
      if (arrivalKind(item) === "New story") stories.add(item.row.storyId || item.key);
      else {
        updateCount++;
        updates.add(item.row.storyId || item.key);
      }
    }
    return `${stories.size} new stories · ${updateCount} updates to ${updates.size} stories · ${pendingLinks()} new links`;
  };
  const [pausedByUser, setPausedByUser] = createSignal(false);
  createEffect(() => {
    const storyId = arrivalHover();
    const marked = storyId && wireRows().some(
      (item) => item.row.storyId === storyId && freshKeys().has(item.key),
    );
    liveGlobe?.setArrivalHover(marked ? storyId : null);
  });
  const [scrollTop, setScrollTop] = createSignal(0);
  const [wireOverflow, setWireOverflow] = createSignal(false);
  const [selectedArticle, setSelectedArticle] = createSignal<string | null>(null);
  let sheetTouchStartY = 0;
  const [layersOpen, setLayersOpen] = createSignal(false);
  const [statusOpen, setStatusOpen] = createSignal(false);
  const [searchFocused, setSearchFocused] = createSignal(false);
  const [threadOnly, setThreadOnly] = createSignal(false);
  const [storiesOnly, setStoriesOnly] = createSignal(false);
  const [selectedLink, setSelectedLink] = createSignal<LinkInfo | null>(null);
  const [linkWhy, setLinkWhy] = createSignal<LinkWhy | null>(null);
  const [linkWhyCached, setLinkWhyCached] = createSignal(false);
  const [storyText, setStoryText] = createSignal<StoryText | null>(null);
  const [storyDetails, setStoryDetails] = createSignal<StoryDetails | null>(null);
  const [searchQuery, setSearchQuery] = createSignal("");
  const [searchOpen, setSearchOpen] = createSignal(false);
  const [searchActive, setSearchActive] = createSignal(-1);
  const [layerLines, setLayerLines] = createSignal(true);
  const [layerTethers, setLayerTethers] = createSignal(true);
  const [layerLabels, setLayerLabels] = createSignal(true);
  const [layerHeat, setLayerHeat] = createSignal(true);
  const [layerFloor, setLayerFloor] = createSignal(DEFAULT_STRENGTH_FLOOR);
  const [perfOverlay, setPerfOverlay] = createSignal(false);
  const [filters, setFilters] = createSignal<WireFilters>({ ...EMPTY_FILTERS });
  const [filterPanelOpen, setFilterPanelOpen] = createSignal(false);
  const [promptInput, setPromptInput] = createSignal("");
  const [prompts, setPrompts] = createSignal<string[]>([]);
  const [hideNonMatches, setHideNonMatches] = createSignal(false);
  const [filterPlaceQuery, setFilterPlaceQuery] = createSignal("");
  const [filterPlace, setFilterPlace] = createSignal<{
    name: string;
    lat: number;
    lon: number;
  } | null>(null);
  const [filterPlaceResults, setFilterPlaceResults] = createSignal<
    Array<{
      id: string;
      name: string;
      lat: number;
      lon: number;
      country: string;
    }>
  >([]);
  const [alertList, setAlertList] = createSignal<AlertRecord[]>([]);
  const [alertsOpen, setAlertsOpen] = createSignal(false);
  const [sidePanelOpen, setSidePanelOpen] = createSignal(false);
  const cameraOwner = createCameraOwner();
  const [tourState, setTourState] = createSignal<TourState>(INITIAL_TOUR_STATE);
  const [followState, setFollowState] = createSignal<FollowState>(INITIAL_FOLLOW_STATE);
  const [tourPins, setTourPins] = createSignal<string[]>(loadTourPins());
  const [firstRunHintDismissed, setFirstRunHintDismissed] = createSignal(
    loadFirstRunHintDismissed(),
  );
  const [firstRunHintReopened, setFirstRunHintReopened] = createSignal(false);
  const [tourHandoffVisible, setTourHandoffVisible] = createSignal(false);
  let tourHandoffTimer: ReturnType<typeof setTimeout> | null = null;
  const [wireOpen, setWireOpen] = createSignal(true);
  const [ntfyCopied, setNtfyCopied] = createSignal<string | null>(null);
  const [alertDraftPrompt, setAlertDraftPrompt] = createSignal("");
  const [alertDraftMinSources, setAlertDraftMinSources] = createSignal(0);
  const [alertDraftRegion, setAlertDraftRegion] = createSignal("");
  const [alertDraftStrictness, setAlertDraftStrictness] = createSignal(0.8);
  const [alertDraftChannels, setAlertDraftChannels] = createSignal<string[]>(["inapp"]);
  const [alertToasts, setAlertToasts] = createSignal<AlertToast[]>([]);
  const [backtest, setBacktest] = createSignal<BacktestResult | null>(null);
  const [alertHits, setAlertHits] = createSignal<Record<string, AlertHitRecord[]>>({});
  const [linkReported, setLinkReported] = createSignal(false);
  const [pushState, setPushState] = createSignal<{
    loading: boolean;
    available: boolean | null;
    reason?: string;
  }>({ loading: false, available: null });
  const [mobileTab, setMobileTab] = createSignal<"wire" | "threads" | "near" | "alerts">("wire");
  const [histogram, setHistogram] = createSignal<HistogramPayload | null>(null);
  const [layerCoastline, setLayerCoastline] = createSignal(true);
  const [view, setView] = createSignal<{
    center: [number, number];
    zoom: number;
  }>({
    center: [6, 22],
    zoom: 1.55,
  });
  const [cmdPlaces, setCmdPlaces] = createSignal<
    Array<{
      id: string;
      name: string;
      lat: number;
      lon: number;
      country: string;
    }>
  >([]);
  const [nearMe, setNearMe] = createSignal<Array<{ storyId: string; title: string; km: number }>>(
    [],
  );
  const [nearMeState, setNearMeState] = createSignal<"idle" | "loading" | "ready" | "denied">(
    "idle",
  );
  const pendingWire: WireItem[] = [];
  const alertInbox = new AlertInbox();
  // Bounded recent identity, separate from the 1000-row display/pending caps.
  // Persists across init/resync/reconnect in the same session so a replayed or
  // updated known id is never re-New'd. A forgotten id that is later
  // redelivered is treated as a fresh arrival again (documented tradeoff).
  const recentIds = new Set<string>();
  const rememberIdentity = (key: string): void => {
    recentIds.add(key);
    while (recentIds.size > RECENT_IDENTITY_LIMIT) {
      const oldest = recentIds.values().next().value;
      if (oldest === undefined) break;
      recentIds.delete(oldest);
    }
  };
  const briefs = new BriefLoader(
    fetchStoryBrief,
    () => focus()?.storyId ?? null,
    (_storyId, text) => setStoryText(text),
    BRIEF_RETRY_MS,
  );
  const detailsCache = new TtlLruCache<string, StoryDetails>();
  const whyCache = new TtlLruCache<string, LinkWhy>();
  const prefetched = new LruCache<string, true>();
  const whyRequests = new LatestRequest();
  const initialHash = new URLSearchParams(location.hash.slice(1));
  const initialQuery = new URLSearchParams(location.search);
  let hashTimer: ReturnType<typeof setTimeout> | null = null;
  let hoverTimer: ReturnType<typeof setTimeout> | null = null;
  let lastHashHref = "";
  let requestedSelection: string | null = null;
  let suppressPanelAutoOpen = false;
  let suppressSearchOpen = false;
  let alertsDialog!: HTMLDivElement;
  let alertsReturnFocus: HTMLElement | null = null;
  let hintTriggerButton: HTMLButtonElement | undefined;
  let inertObserver: MutationObserver | null = null;
  let ntfyCopyTimer: ReturnType<typeof setTimeout> | null = null;
  let pendingInitialStory = initialHash.get("story") ?? initialQuery.get("story");

  const paused = createMemo(() => pausedByUser() || scrollTop() > 6);
  const arrivalAgeLabel = createMemo(() => {
    const at = lastArrivalAt();
    if (at === null || at <= 0) return "no arrival yet";
    return `arrival ${relativeTime(Math.floor(at / 1000), now())}`;
  });
  const [timeEnvironment, setTimeEnvironment] = createSignal(0);
  // These wrappers make cached Intl output reactive after an OS locale/zone change.
  const displayTime = (ms: number): string => {
    timeEnvironment();
    return localTime(ms, now());
  };
  const displayDateTime = (ms: number): string => {
    timeEnvironment();
    return localDateTime(ms);
  };
  const displayWireTime = (row: WireRow, receivedAt: number): string => {
    timeEnvironment();
    return wireTime(row, receivedAt, now());
  };
  const clock = createMemo(() => {
    timeEnvironment();
    return { text: localClock(now()), zone: localZone(now()) };
  });
  const storyCount = createMemo(() => globe().storyCount);
  const linkCount = createMemo(() => globe().linkCount);
  const topStories = createMemo(() => globe().topStories.slice(0, 6));
  const selectedItem = createMemo(() => wireRows().find((item) => item.key === selectedArticle()));
  const wireByStoryId = createMemo(() => {
    const map = new Map<string, WireItem>();
    for (const item of wireRows()) {
      const id = item.row.storyId;
      if (id && !map.has(id)) map.set(id, item);
    }
    return map;
  });
  const activeFilterCount = createMemo(() => {
    const value = filters();
    return (
      value.categories.length +
      value.sources.length +
      value.lang.length +
      value.regions.length +
      Number(value.minSources > 0) +
      Number(value.radiusKm > 0) +
      prompts().length +
      Number(hideNonMatches()) +
      Number(storiesOnly()) +
      Number(threadOnly())
    );
  });
  const focusedSource = createMemo(() => {
    const storyId = focus()?.storyId;
    if (!storyId && selectedItem()) {
      const row = selectedItem()!.row;
      return {
        exact: true,
        article: {
          article_id: row.articleId,
          source_id: row.source,
          source_name: wireSourceName(row),
          url: row.url,
          title: row.title,
          published_at: Number(row.at),
        } satisfies StoryArticle,
      };
    }
    if (!storyId) return null;
    const articles = storyDetails()?.story.id === storyId ? storyDetails()!.articles : [];
    const key = selectedArticle();
    const item = wireRows().find((item) => item.key === key && item.row.storyId === storyId);
    const exact = articles.find((article) => article.article_id === (item?.row.articleId || key));
    if (item) {
      return {
        exact: true,
        article: {
          article_id: item.row.articleId,
          source_id: item.row.source,
          source_name: exact?.source_name || wireSourceName(item.row),
          url: item.row.url || exact?.url || "",
          title: item.row.title || exact?.title || "Untitled article",
          published_at: Number(item.row.at) || exact?.published_at || 0,
        } satisfies StoryArticle,
      };
    }
    if (exact) return { exact: true, article: exact };
    // Globe/deep-link selection identifies a story, not necessarily an article.
    // Name this as a source choice rather than claiming it is the selected row.
    const choice = articles.find((article) => safeArticleURL(article.url)) ?? articles[0];
    return choice ? { exact: false, article: choice } : null;
  });
  const FocusedSourceAction = () => (
    <div class="focused-source">
      <Show
        when={focusedSource()}
        fallback={
          <span class="source-unavailable">
            Source link unavailable · choose an article from the latest news
          </span>
        }
      >
        {(source) => (
          <>
            <span class="cap">{source().exact ? "Selected article" : "Source choice"}</span>
            <Show when={!source().exact}>
              <p class="focused-source-title">{source().article.title}</p>
            </Show>
            <time
              class="cap"
              title={displayDateTime(source().article.published_at * 1000)}
              aria-label={`Published ${displayDateTime(source().article.published_at * 1000)}`}
            >
              {displayTime(source().article.published_at * 1000)}
            </time>
            <SourceLink
              url={source().article.url}
              publisher={source().article.source_name || source().article.source_id}
              title={source().article.title}
              original
            />
          </>
        )}
      </Show>
    </div>
  );
  const SourceArticles = () => (
    <Show when={storyDetails()}>
      {(detailsData) => (
        <div class="source-list">
          <div class="tierh">
            <span class="cap">Source articles</span>
            <span class="cap">
              {detailsData().sources.length} feeds · {detailsData().articles.length} recent
            </span>
          </div>
          <Show
            when={detailsData().articles.length > 0}
            fallback={<span class="cap">Source list not available yet</span>}
          >
            <For each={detailsData().articles}>
              {(article) => (
                <div class="source-article">
                  <span class="src-name">{article.source_name || article.source_id}</span>
                  <span class="src-title" title={article.title}>
                    {article.title}
                  </span>
                  <time
                    class="src-time"
                    title={displayDateTime(article.published_at * 1000)}
                    aria-label={`Published ${displayDateTime(article.published_at * 1000)}`}
                  >
                    {displayTime(article.published_at * 1000)}
                  </time>
                  <SourceLink
                    url={article.url}
                    publisher={article.source_name || article.source_id}
                    title={article.title}
                  />
                </div>
              )}
            </For>
            <Show when={detailsData().articles_truncated}>
              <span class="cap">
                Newest {detailsData().articles.length} available articles shown
              </span>
            </Show>
          </Show>
        </div>
      )}
    </Show>
  );
  const threadIds = createMemo(() => new Set(focus()?.threadStoryIds ?? []));
  createEffect(() => {
    liveGlobe?.setLabelsDimmed(globe().match.active && globe().match.matched === 0);
  });
  const activeScore = (row: WireRow): number => {
    let score = 0;
    for (const prompt of prompts()) score = Math.max(score, row.promptScores[prompt] ?? 0);
    return score;
  };

  const isApproxMatch = (row: WireRow): boolean =>
    prompts().some((prompt) => row.approxPrompts.includes(prompt));

  const visibleWireRows = createMemo(() => {
    const cutoffMs = since() * 1000;
    let rows = cutoffMs > 0 ? wireRows().filter((item) => item.receivedAt >= cutoffMs) : wireRows();
    const active = filters();
    if (active.categories.length > 0) {
      const wanted = new Set(active.categories);
      rows = rows.filter((item) => wanted.has(item.row.category));
    }
    if (active.sources.length > 0) {
      rows = rows.filter((item) => matchesSourceFilter(item.row.source, active.sources));
    }
    if (active.lang.length > 0) {
      const wanted = new Set(active.lang.map((lang) => lang.toLowerCase()));
      rows = rows.filter((item) => wanted.has(item.row.lang.toLowerCase()));
    }
    if (active.regions.length > 0) {
      rows = rows.filter((item) =>
        active.regions.some(
          (region) =>
            item.row.country.toLowerCase().includes(region.toLowerCase()) ||
            item.row.place.toLowerCase().includes(region.toLowerCase()),
        ),
      );
    }
    if (active.radiusKm > 0 && active.lat !== 0 && active.lon !== 0) {
      rows = rows.filter((item) => {
        if (!item.row.located) return false;
        const toRad = Math.PI / 180;
        const dLat = (item.row.lat - active.lat) * toRad;
        const dLon = (item.row.lon - active.lon) * toRad;
        const a =
          Math.sin(dLat / 2) ** 2 +
          Math.cos(active.lat * toRad) * Math.cos(item.row.lat * toRad) * Math.sin(dLon / 2) ** 2;
        const km = 2 * 6371 * Math.asin(Math.min(1, Math.sqrt(a)));
        return km <= active.radiusKm;
      });
    }
    if (prompts().length > 0 && hideNonMatches()) {
      rows = rows.filter((item) => activeScore(item.row) >= 0.5);
    }
    if (storiesOnly()) {
      const latestByStory = new Map<string, WireItem>();
      for (const item of rows) {
        const id = item.row.storyId;
        if (id && !latestByStory.has(id)) latestByStory.set(id, item);
      }
      rows = [...latestByStory.values()];
    }
    if (threadOnly() && focus()) {
      rows = rows.filter((item) => item.row.storyId && threadIds().has(item.row.storyId));
    }
    return rows;
  });

  const searchResults = createMemo(() => {
    globe();
    const query = searchQuery().trim();
    if (!query) return globe().topStories.slice(0, 8);
    return liveGlobe?.searchStories(query) ?? [];
  });

  /** Stories then places, in the order the listbox shows them. */
  const searchOptions = createMemo(() => [
    ...searchResults().map((result, index) => ({
      kind: "story" as const,
      id: `search-story-${index}`,
      result,
    })),
    ...cmdPlaces().map((place, index) => ({
      kind: "place" as const,
      id: `search-place-${index}`,
      place,
    })),
  ]);

  createEffect(() => {
    const count = searchOptions().length;
    setSearchActive((index) => (index >= count ? (count === 0 ? -1 : count - 1) : index));
  });

  const moveSearchActive = (delta: number, focusOption = false): void => {
    const options = searchOptions();
    const next = nextSearchIndex(options.length, searchActive(), delta);
    if (next === null) return;
    setSearchActive(next);
    const option = options[next];
    if (focusOption && option) {
      queueMicrotask(() => document.getElementById(option.id)?.focus());
    }
  };

  const closeSearch = (): void => {
    setSearchOpen(false);
    setSearchActive(-1);
  };

  const onSearchListKeyDown = (event: KeyboardEvent): void => {
    if (event.key === "ArrowDown" || event.key === "ArrowUp") {
      event.preventDefault();
      moveSearchActive(event.key === "ArrowDown" ? 1 : -1, true);
    } else if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      suppressSearchOpen = true;
      closeSearch();
      searchInput?.focus();
    }
  };

  const activateSearchOption = (index: number): void => {
    const option = searchOptions()[index];
    if (!option) return;
    if (option.kind === "story") {
      liveGlobe?.focusStoryId(option.result.story.id);
    } else {
      liveGlobe?.flyTo([option.place.lon, option.place.lat], 10);
    }
    setSearchQuery("");
    setCmdPlaces([]);
    closeSearch();
    searchInput?.blur();
  };

  const displayRows = createMemo<DisplayRow[]>(() => {
    const rows = visibleWireRows();
    const groups = new Map<string, { anchor: WireItem; count: number }>();
    const hidden = new Set<string>();
    const counts = new Map<string, number>();
    for (const item of [...rows].reverse()) {
      if (item.hydrated || !item.row.storyId || arrivalKind(item) !== "+1 source") continue;
      let group = groups.get(item.row.storyId);
      if (!group || item.receivedAt - group.anchor.receivedAt > 60_000) {
        group = { anchor: item, count: 0 };
        groups.set(item.row.storyId, group);
      }
      group.count++;
      if (group.count < 3) continue;
      counts.set(group.anchor.key, (counts.get(group.anchor.key) ?? 0) + 1);
      if (!expandedCoverage().has(group.anchor.key)) hidden.add(item.key);
    }
    return rows.filter((item) => !hidden.has(item.key)).map((item) => ({
      kind: "article",
      key: item.key,
      item,
      folded: counts.get(item.key),
    }));
  });

  const virtualizer = createVirtualizer({
    get count() {
      return displayRows().length;
    },
    getScrollElement: () => scrollElement,
    estimateSize: () => 88,
    overscan: 10,
  });

  const rate = createMemo(() => arrivalRate(wireArrivals(), now()));

  const rateBars = createMemo(() => arrivalBars(wireArrivals(), now()));

  const timeline = createMemo(() => {
    const payload = histogram();
    if (payload?.available && payload.bins.length > 0) {
      const max = Math.max(1, ...payload.bins);
      return {
        real: true,
        total: payload.count,
        error: null as string | null,
        bars: payload.bins.map((value) =>
          Math.max(value > 0 ? 5 : 2, Math.round((value / max) * 100)),
        ),
      };
    }
    // Readable fallback while the history read is unavailable: last hour of
    // wire rows, never presented as the durable 24 h count.
    const rows = wireRows();
    const bins = new Array(36).fill(0);
    const end = now();
    const binMs = (24 * 60 * 60 * 1000) / 36;
    for (const item of rows) {
      const at = Number(item.row.at) * 1000 || item.receivedAt;
      const bin = Math.floor((at - (end - 24 * 60 * 60 * 1000)) / binMs);
      if (bin >= 0 && bin < 36) bins[bin] = (bins[bin] ?? 0) + 1;
    }
    const total = bins.reduce((sum, value) => sum + value, 0);
    const max = Math.max(1, ...bins);
    return {
      real: false,
      total,
      error: payload?.error ?? "Loading history…",
      bars: bins.map((value) => Math.max(value > 0 ? 5 : 2, Math.round((value / max) * 100))),
    };
  });

  const focusTimeline = createMemo(() => {
    const details = focus();
    if (!details) return [];
    const nowSeconds = Math.floor(now() / 1000);
    const stories = details.thread.length
      ? details.thread
      : [
          {
            storyId: details.storyId,
            title: details.story.title,
            place: details.live.place,
            category: details.live.category,
            firstSeen: Number(details.story.firstSeen),
            updatedAt: Number(details.story.updatedAt),
          },
        ];
    const firstSeen = stories.map((story) => story.firstSeen).filter((at) => at > 0);
    const start = Math.min(
      nowSeconds,
      firstSeen.length ? Math.min(...firstSeen) : nowSeconds - 3600,
    );
    const end = nowSeconds;
    const span = Math.max(60, end - start);
    const events = stories
      .map((story, index) => {
        const stamp =
          story.storyId === details.storyId ? story.firstSeen : story.updatedAt || story.firstSeen;
        const at = Math.min(end, Math.max(start, stamp || start));
        return {
          at,
          storyId: story.storyId,
          left: 4 + ((at - start) / span) * 92,
          label:
            story.storyId === details.storyId ? "first seen" : `→ ${compactPlaceName(story.place)}`,
          title: `${story.title} · ${displayDateTime(at * 1000)}`,
          color: hexColor(story.category),
          showLabel: index === 0,
        };
      })
      .sort((left, right) => left.at - right.at);
    // Keep only labels that fit; every event still has a dot and a title.
    let lastLabelAt = -100;
    for (const event of events) {
      event.showLabel = event.left - lastLabelAt >= 20;
      if (event.showLabel) lastLabelAt = event.left;
    }
    return events;
  });

  const places = createMemo(() => displayPlaces(focus()?.story.locations ?? []));
  const threadStartLabel = createMemo(() => {
    const details = focus();
    if (!details) return "first seen";
    const firstSeen = details.thread.map((story) => story.firstSeen).filter((at) => at > 0);
    if (!firstSeen.length) return "first seen";
    return `${displayTime(Math.min(...firstSeen) * 1000)} first seen`;
  });
  const distanceRows = createMemo(() => {
    const seen = new Set<string>();
    return (focus()?.hud.links ?? []).filter((link) => {
      const key = compactPlaceName(link.place).toLowerCase();
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });
  });
  const primaryPlaceKey = createMemo(() => {
    const details = focus();
    if (!details) return null;
    const primary = details.story.locations[details.story.primary] ?? details.story.locations[0];
    if (!primary) return null;
    return (
      primary.placeId ||
      `${shortPlaceName(primary.name).toLowerCase()}|${primary.lat.toFixed(2)},${primary.lon.toFixed(2)}`
    );
  });
  const partyCount = createMemo(
    () => (focus()?.story.locations ?? []).filter((place) => place.role === 2).length,
  );

  const enqueueWire = (rows: WireRow[], hydrated = false): void => {
    let added = 0;
    const chimeCategories: number[] = [];
    const updates: Array<{ key: string; row: WireRow }> = [];
    const removals: string[] = [];
    for (const row of rows) {
      const key = articleKey(row);
      // A negative timestamp is the forward-only suppression tombstone emitted
      // by the publisher. Delete the row locally instead of rendering it, but
      // keep its identity so a later redelivery cannot resurrect the ghost.
      if (Number(row.at) < 0) {
        const pendingIndex = pendingWire.findIndex((item) => item.key === key);
        if (pendingIndex >= 0) pendingWire.splice(pendingIndex, 1);
        rememberIdentity(key);
        removals.push(key);
        continue;
      }
      const pendingIndex = pendingWire.findIndex((item) => item.key === key);
      if (pendingIndex >= 0) {
        const previous = pendingWire[pendingIndex]!;
        pendingWire[pendingIndex] = {
          row: mergeWireRow(previous.row, row),
          key,
          // Preserve first receipt and ordinal: a clean → placed → scored
          // update is the same arrival, never a new one.
          receivedAt: previous.receivedAt,
          ordinal: previous.ordinal,
          // A live update to a row first seen in the snapshot does not turn
          // history into an arrival; keep it out of the rolling rate.
          hydrated: previous.hydrated,
        };
        continue;
      }
      if (hydrated) {
        // Snapshot history: repopulate even when the id is already known, but
        // never count it as a live arrival and never mark it New.
        rememberIdentity(key);
        pendingWire.push({
          row,
          key,
          receivedAt: Date.now(),
          ordinal: nextOrdinal++,
          hydrated: true,
        });
        // History repopulation is bounded by the same pending cap, but a held
        // backlog overflowing here is not a "N new articles" overflow.
        while (pendingWire.length > 1000) pendingWire.shift();
        continue;
      }
      if (recentIds.has(key)) {
        // Known id (metadata update, replay, or history outside the visible
        // ring): merge in place, never counted again, never re-New'd.
        updates.push({ key, row });
        continue;
      }
      rememberIdentity(key);
      pendingWire.push({
        row,
        key,
        receivedAt: Date.now(),
        ordinal: nextOrdinal++,
        hydrated: false,
      });
      if (pendingWire.length > 1000) {
        pendingWire.shift();
        // Honest overflow: the pending buffer evicted a held row, so the count
        // can no longer be exact. Identity is separate and stays intact.
        setWireOverflow(true);
      }
      if (!hydrated) chimeCategories.push(row.category ?? 0);
      added++;
    }
    if (removals.length > 0) {
      const gone = new Set(removals);
      setWireRows((previous) => previous.filter((item) => !gone.has(item.key)));
    }
    if (updates.length > 0) {
      // The wire row was already visible; update metadata in place without
      // reordering. This is the article.clean -> article.placed transition and
      // must not duplicate or move the row from its first-receipt position.
      setWireRows((previous) =>
        previous.map((item) => {
          const update = updates.find((candidate) => candidate.key === item.key);
          return update ? { ...item, row: mergeWireRow(item.row, update.row) } : item;
        }),
      );
    }
    if (!hydrated) {
      for (const row of rows) {
        if (Number(row.at) >= 0 && row.articleId) {
          followController.onWireRow({ articleId: row.articleId, storyId: row.storyId });
        }
      }
    }
    if (!hydrated && chimeCategories.length > 0) {
      for (const cat of chimeCategories) newsChime.play(cat);
    }
    if (added > 0 && paused()) {
      setPendingNew((count) => count + added);
    } else if (!paused() && pendingWire.length > 0) {
      // Flush live arrivals and snapshot hydration alike; only live arrivals
      // feed the pendingNew counter above.
      scheduleFlush();
    }
  };

  const markNew = (items: WireItem[]): void => {
    const keys = items
      .filter((item) => item.receivedAt + 120_000 > Date.now())
      .map((item) => item.key);
    if (keys.length === 0) return;
    for (const item of items) {
      if (keys.includes(item.key)) newExpiry.set(item.key, item.receivedAt + 120_000);
    }
    setFreshKeys((previous) => {
      const next = new Set(previous);
      for (const key of keys) next.add(key);
      return next;
    });
  };

  createEffect(() => {
    void now(); // re-run once a second as the clock ticks
    freshKeys();
    const deadline = Date.now();
    let expiredLinks = false;
    for (const [key, at] of newPairs) {
      if (deadline - at < 120_000) continue;
      newPairs.delete(key);
      expiredLinks = true;
    }
    if (expiredLinks) setRelationVersion((version) => version + 1);
    const viewportTop = scrollTop();
    const viewportBottom = viewportTop + (scrollElement?.clientHeight ?? 0);
    for (const virtualRow of virtualizer.getVirtualItems()) {
      if (virtualRow.end <= viewportTop || virtualRow.start >= viewportBottom) continue;
      const display = displayRows()[virtualRow.index];
      if (!display || display.kind !== "article") continue;
      const key = display.item.key;
      if (!newExpiry.has(key) || seenArrivalKeys.has(key)) continue;
      seenArrivalKeys.add(key);
      newExpiry.set(key, deadline + NEW_TREATMENT_MS);
    }
    const expired: string[] = [];
    for (const [key, at] of newExpiry) {
      if (at <= deadline) {
        newExpiry.delete(key);
        seenArrivalKeys.delete(key);
        expired.push(key);
      }
    }
    if (expired.length > 0) {
      setFreshKeys((previous) => {
        const next = new Set(previous);
        for (const key of expired) next.delete(key);
        return next;
      });
    }
  });

  const flushWire = (): void => {
    if (paused()) return;
    setPendingLinks(0);
    if (pendingWire.length === 0) return;
    const batch = pendingWire.splice(0);
    setWireRows((previous) => {
      // Live arrivals ahead of history, newest receipt first; history stays
      // publication-sorted. A poll can deliver a batch oldest-last, and a
      // source dateline can carry a wrong timezone, so arrival order is the
      // only stable signal for what is "newest".
      const all = sortArrivals([...batch, ...previous]);
      // Cap the visible ring only; recent identity is separate and untouched.
      return all.slice(0, 1000);
    });
    markNew(batch.filter((item) => !item.hydrated));
    setPendingLinks(0);
    setPendingNew(0);
    setWireOverflow(false);
  };

  const scheduleFlush = (): void => {
    if (flushTimer !== null) return;
    flushTimer = setTimeout(() => {
      flushTimer = null;
      flushWire();
    }, 100);
  };

  /** One click returns to the top and releases the hold without a smooth-scroll race. */
  const backToLatest = (): void => {
    setPausedByUser(false);
    setScrollTop(0);
    // Instant jump: a smooth scroll animates scrollTop past the hold threshold
    // and re-pauses insertion before it completes, so Back to latest uses an
    // immediate scroll and flushes synchronously.
    scrollElement?.scrollTo({ top: 0, behavior: "auto" });
    if (flushTimer !== null) {
      clearTimeout(flushTimer);
      flushTimer = null;
    }
    flushWire();
  };

  const togglePause = (): void => {
    setPausedByUser((paused) => !paused);
  };

  createEffect(() => {
    if (!paused() && pendingNew() > 0) {
      if (flushTimer !== null) clearTimeout(flushTimer);
      flushTimer = null;
      flushWire();
    }
  });

  const workerFilters = (values: WireFilters): WireFilters => ({
    ...values,
    // The gateway filters on source ids. A reader may have typed the
    // publication name shown on the wire, so resolve names to every id.
    sources: [...new Set(values.sources.flatMap(sourceFilterIds))],
  });

  const updateFilters = (patch: Partial<WireFilters>): void => {
    const next = { ...filters(), ...patch };
    setFilters(next);
    worker?.postMessage({ type: "filters", filters: workerFilters(next) });
  };

  const updatePrompts = (next: string[]): void => {
    const bounded = next
      .map((prompt) => Array.from(prompt.trim()).slice(0, MAX_PROMPT_CHARS).join("").trim())
      .filter(Boolean);
    const unique = [...new Set(bounded)].slice(0, MAX_PROMPTS);
    setPrompts(unique);
    worker?.postMessage({ type: "prompts", prompts: unique });
  };

  const addPrompt = (): void => {
    const prompt = promptInput().trim();
    if (!prompt) return;
    updatePrompts([...prompts(), prompt]);
    setPromptInput("");
  };

  const searchPlaces = async (query: string, forFilter = false): Promise<void> => {
    if (query.trim().length < 2) {
      if (forFilter) setFilterPlaceResults([]);
      else setCmdPlaces([]);
      return;
    }
    try {
      const payload = await apiJson<{
        places: Array<{
          id: string;
          name: string;
          lat: number;
          lon: number;
          country: string;
        }>;
      }>(`/api/places?query=${encodeURIComponent(query)}&limit=8`);
      if (forFilter) setFilterPlaceResults(payload.places ?? []);
      else setCmdPlaces(payload.places ?? []);
    } catch {
      if (forFilter) setFilterPlaceResults([]);
      else setCmdPlaces([]);
    }
  };

  const selectFilterPlace = (place: { name: string; lat: number; lon: number }): void => {
    setFilterPlace(place);
    setFilterPlaceQuery(place.name);
    setFilterPlaceResults([]);
    updateFilters({
      lat: place.lat,
      lon: place.lon,
      radiusKm: filters().radiusKm > 0 ? filters().radiusKm : 100,
    });
  };

  const requestNearMe = (): void => {
    if (!navigator.geolocation) {
      setNearMeState("denied");
      return;
    }
    setNearMeState("loading");
    navigator.geolocation.getCurrentPosition(
      (position) => {
        const nearby =
          liveGlobe?.nearbyStories(position.coords.latitude, position.coords.longitude, 12) ?? [];
        setNearMe(
          nearby.map(({ entry, km }) => ({
            storyId: entry.story.id,
            title: entry.story.title,
            km,
          })),
        );
        setNearMeState("ready");
      },
      () => setNearMeState("denied"),
      { timeout: 10000, maximumAge: 300000 },
    );
  };

  const zoomBand = createMemo(() => {
    const zoom = view().zoom;
    if (zoom < 3.5) return { key: "globe", label: "GLOBE", zoom: 1.55 };
    if (zoom < 8.5) return { key: "region", label: "REGION", zoom: 6 };
    if (zoom < 13.5) return { key: "city", label: "CITY", zoom: 11 };
    return { key: "street", label: "STREET", zoom: 15 };
  });

  const syncHash = (storyId: string | null = focus()?.storyId ?? null): void => {
    const params = new URLSearchParams();
    if (storyId) params.set("story", storyId);
    if (liveGlobe) {
      const view = liveGlobe.view;
      params.set(
        "view",
        `${view.center[0].toFixed(3)},${view.center[1].toFixed(3)},${view.zoom.toFixed(2)}`,
      );
    }
    if (threadOnly()) params.set("f", "thread");
    else if (globe().secondDegree) params.set("f", "second");
    const next = params.toString();
    const href = `${location.pathname}${location.search}${next ? `#${next}` : ""}`;
    // moveend fires for real gestures and flights; only rewrite the URL when
    // the shareable state actually changed.
    if (href === lastHashHref) return;
    lastHashHref = href;
    history.replaceState(history.state, "", href);
  };

  const scheduleHash = (): void => {
    if (hashTimer !== null) clearTimeout(hashTimer);
    hashTimer = setTimeout(() => {
      hashTimer = null;
      syncHash(focus()?.storyId ?? pendingInitialStory);
    }, 180);
  };

  const processingHref = (storyId: string | null, articleId?: string | null): string => {
    view();
    const params = new URLSearchParams();
    if (storyId) params.set("story", storyId);
    if (articleId) params.set("article", articleId);
    params.set("back", `${location.pathname}${location.search}${location.hash}`);
    return `/activity?${params.toString()}`;
  };

  const openProcessing = (storyId: string | null, _articleId?: string | null): void => {
    syncHash(storyId);
  };

  const evolutionHref = (storyId: string | null): string => {
    view();
    const params = new URLSearchParams();
    if (storyId) params.set("story", storyId);
    params.set("back", `${location.pathname}${location.search}${location.hash}`);
    return `/evolution?${params.toString()}`;
  };

  const openEvolution = (storyId: string | null): void => {
    if (!storyId) return;
    syncHash(storyId);
  };

  const detailsMiss = new TtlLruCache<string, true>();
  const detailsInflight = new Set<string>();

  const loadStoryDetails = async (storyId: string): Promise<void> => {
    const cached = detailsCache.get(storyId);
    if (cached) {
      if (focus()?.storyId === storyId) setStoryDetails(cached);
      return;
    }
    if (detailsMiss.get(storyId) || detailsInflight.has(storyId)) {
      if (focus()?.storyId === storyId) setStoryDetails(null);
      return;
    }
    detailsInflight.add(storyId);
    try {
      const response = await fetch(`${API_BASE}/api/stories/${encodeURIComponent(storyId)}`, {
        credentials: "include",
      });
      if (!response.ok) {
        detailsMiss.set(storyId, true, BRIEF_RETRY_MS);
        if (focus()?.storyId === storyId) setStoryDetails(null);
        return;
      }
      const payload = (await response.json()) as StoryDetails;
      detailsCache.set(storyId, payload);
      if (focus()?.storyId === storyId) setStoryDetails(payload);
    } catch {
      detailsMiss.set(storyId, true, BRIEF_RETRY_MS);
      if (focus()?.storyId === storyId) setStoryDetails(null);
    } finally {
      detailsInflight.delete(storyId);
    }
  };

  const apiJson = async <T,>(path: string, init?: RequestInit): Promise<T> => {
    const response = await fetch(`${API_BASE}${path}`, {
      credentials: "include",
      headers: { "content-type": "application/json", ...(init?.headers ?? {}) },
      ...init,
    });
    const payload = (await response.json()) as T & {
      error?: string;
      reason?: string;
    };
    if (!response.ok) {
      throw new Error(payload.error || payload.reason || `HTTP ${response.status}`);
    }
    return payload;
  };

  const loadAlerts = async (): Promise<void> => {
    try {
      const payload = await apiJson<{ alerts: AlertRecord[] }>("/api/alerts");
      setAlertList(payload.alerts ?? []);
    } catch {
      setAlertList([]);
    }
  };

  const loadHistogram = async (): Promise<void> => {
    try {
      const payload = await apiJson<HistogramPayload>("/api/histogram?hours=24&bins=36");
      setHistogram(payload);
    } catch (error) {
      setHistogram({
        start: Math.floor(Date.now() / 1000) - 86_400,
        end: Math.floor(Date.now() / 1000),
        hours: 24,
        bins: [],
        count: 0,
        available: false,
        error: String(error),
      });
    }
  };

  const refreshAlertsAndHits = async (): Promise<void> => {
    await loadAlerts();
  };

  const loadAlertHits = async (alertId: string): Promise<void> => {
    try {
      const payload = await apiJson<{ hits: AlertHitRecord[] }>(
        `/api/alerts/hits?alert_id=${encodeURIComponent(alertId)}`,
      );
      setAlertHits((previous) => ({
        ...previous,
        [alertId]: payload.hits ?? [],
      }));
    } catch {
      setAlertHits((previous) => ({ ...previous, [alertId]: [] }));
    }
  };

  const reportWrongLink = async (link: LinkInfo): Promise<void> => {
    try {
      await apiJson("/api/report-wrong-link", {
        method: "POST",
        body: JSON.stringify({
          a: link.aId,
          b: link.bId,
          reason: "wrong relation",
        }),
      });
      setLinkReported(true);
    } catch {
      setLinkReported(true);
    }
  };

  const saveAlert = async (): Promise<void> => {
    const prompt = alertDraftPrompt().trim();
    if (!prompt) return;
    try {
      const payload = await apiJson<{ alert: AlertRecord }>("/api/alerts", {
        method: "POST",
        body: JSON.stringify({
          prompt,
          min_sources: alertDraftMinSources(),
          region: alertDraftRegion(),
          strictness: alertDraftStrictness(),
          channels: alertDraftChannels(),
          enabled: true,
        }),
      });
      setAlertList((previous) => [payload.alert, ...previous]);
      setAlertDraftPrompt("");
      setBacktest(null);
    } catch (error) {
      setBacktest({ would_fire: 0, stories: [], error: String(error) });
    }
  };

  const toggleAlert = async (alert: AlertRecord): Promise<void> => {
    try {
      const payload = await apiJson<{ alert: AlertRecord }>(`/api/alerts/${alert.id}`, {
        method: "PATCH",
        body: JSON.stringify({ enabled: !alert.enabled }),
      });
      setAlertList((previous) =>
        previous.map((item) => (item.id === alert.id ? payload.alert : item)),
      );
    } catch {
      /* keep current state */
    }
  };

  const deleteAlert = async (alert: AlertRecord): Promise<void> => {
    try {
      await apiJson(`/api/alerts/${alert.id}`, { method: "DELETE" });
      setAlertList((previous) => previous.filter((item) => item.id !== alert.id));
    } catch {
      /* keep current state */
    }
  };

  const runBacktest = async (): Promise<void> => {
    const prompt = alertDraftPrompt().trim();
    if (!prompt) return;
    try {
      const payload = await apiJson<BacktestResult>("/api/alerts/backtest", {
        method: "POST",
        body: JSON.stringify({
          prompt,
          min_sources: alertDraftMinSources(),
          region: alertDraftRegion(),
          strictness: alertDraftStrictness(),
        }),
      });
      setBacktest(payload);
    } catch (error) {
      setBacktest({ would_fire: 0, stories: [], error: String(error) });
    }
  };

  const dismissToast = (toast: AlertToast): void => {
    setAlertToasts((previous) => alertInbox.dismiss(previous, toast));
  };

  const handleAlertHit = (hit: IncomingAlert): void => {
    const alert = alertList().find((item) => item.id === hit.alertId);
    if (alert && !alert.channels.includes("inapp")) return;
    setAlertToasts((previous) => {
      const next = alertInbox.push(previous, hit);
      if (next !== previous) {
        const record = toHistory(next[0]!);
        setAlertHits((history) => {
          const existing = history[record.alert_id];
          if (!existing) return history;
          const key = historyIdentity(record);
          return {
            ...history,
            [record.alert_id]: [
              record,
              ...existing.filter((item) => historyIdentity(item) !== key),
            ].slice(0, 100),
          };
        });
      }
      return next;
    });
  };

  const muteAlertStory = async (toast: AlertToast): Promise<void> => {
    dismissToast(toast);
    try {
      await apiJson(`/api/alerts/${toast.alertId}/mute`, {
        method: "POST",
        body: JSON.stringify({ story_id: toast.storyId }),
      });
    } catch {
      /* toast already dismissed; mute is best-effort */
    }
  };

  const enablePush = async (): Promise<void> => {
    setPushState({ loading: true, available: null });
    try {
      if (!("serviceWorker" in navigator) || !("PushManager" in window)) {
        setPushState({
          loading: false,
          available: false,
          reason: "Push is not supported here",
        });
        return;
      }
      const key = await apiJson<{
        available: boolean;
        public_key?: string;
        reason?: string;
      }>("/api/push/key");
      if (!key.available || !key.public_key) {
        setPushState({
          loading: false,
          available: false,
          reason: key.reason || "Push is not configured",
        });
        return;
      }
      const registration = await navigator.serviceWorker.register("/sw.js");
      const permission = await Notification.requestPermission();
      if (permission !== "granted") {
        setPushState({
          loading: false,
          available: false,
          reason: "Notification permission denied",
        });
        return;
      }
      const normalized = key.public_key.replace(/-/g, "+").replace(/_/g, "/").replace(/=+$/, "");
      const padded = normalized.padEnd(Math.ceil(normalized.length / 4) * 4, "=");
      const decoded = atob(padded);
      const applicationServerKey = Uint8Array.from(decoded, (char) => char.charCodeAt(0));
      const subscription = await registration.pushManager.subscribe({
        userVisibleOnly: true,
        applicationServerKey,
      });
      await apiJson("/api/push/subscriptions", {
        method: "POST",
        body: JSON.stringify(subscription.toJSON()),
      });
      setPushState({ loading: false, available: true });
    } catch (error) {
      setPushState({ loading: false, available: false, reason: String(error) });
    }
  };

  const loadLinkWhy = async (link: LinkInfo): Promise<void> => {
    const key = `${link.aId}\u0000${link.bId}`;
    const isSelected = (): boolean => {
      const current = selectedLink();
      return current !== null && current.aId === link.aId && current.bId === link.bId;
    };
    const cached = whyCache.get(key);
    if (cached) {
      if (isSelected()) {
        setLinkWhyCached(true);
        setLinkWhy(cached);
      }
      return;
    }
    const token = whyRequests.next();
    if (isSelected()) {
      setLinkWhyCached(false);
      setLinkWhy({ loading: true, available: false });
    }
    let next: LinkWhy;
    try {
      const response = await fetch(
        `${API_BASE}/api/text?link_a=${encodeURIComponent(link.aId)}&link_b=${encodeURIComponent(link.bId)}`,
        { credentials: "include" },
      );
      const payload = (await response.json()) as {
        available?: boolean;
        why?: string;
        error?: string;
      };
      next = {
        loading: false,
        available: Boolean(payload.available) && Boolean(payload.why),
        ...(payload.why ? { why: payload.why } : {}),
        ...(payload.error ? { error: payload.error } : {}),
      };
    } catch (error) {
      next = { loading: false, available: false, error: String(error) };
    }
    if (next.available) whyCache.set(key, next);
    else whyCache.set(key, next, BRIEF_RETRY_MS);
    // A late answer for a closed or replaced popover must not overwrite the
    // current one (the review's "why" race).
    if (whyRequests.isCurrent(token) && isSelected()) {
      setLinkWhyCached(false);
      setLinkWhy(next);
    }
  };

  const openLink = (link: LinkInfo): void => {
    dismissHoveredCluster();
    setSelectedLink(link);
    setLinkReported(false);
    setLinkWhyCached(false);
    void loadLinkWhy(link);
  };

  const prefetchStory = (storyId: string): void => {
    if (!storyId || prefetched.has(storyId)) return;
    prefetched.set(storyId, true);
    worker?.postMessage({ type: "focus", storyId });
  };

  const rowEnter = (storyId: string): void => {
    if (!storyId) return;
    setArrivalHover(storyId);
    if (hoverTimer !== null) clearTimeout(hoverTimer);
    hoverTimer = setTimeout(() => {
      hoverTimer = null;
      prefetchStory(storyId);
    }, 100);
  };

  const rowLeave = (): void => {
    setArrivalHover(null);
    if (hoverTimer !== null) clearTimeout(hoverTimer);
    hoverTimer = null;
  };

  const applyStatus = (status: WorkerStatus): void => {
    setConnection(status.connection);
    setLastSeq(status.lastSeq);
    setLastArrivalAt(status.lastArrivalAt ?? null);
    setReconnectIn(status.reconnectInMs);
    setHealth(status.health);
  };

  const handleMessage = (message: WorkerMessage): void => {
    switch (message.type) {
      case "status":
        applyStatus(message);
        break;
      case "init": {
        relations.clear();
        relationSlots.clear();
        const idsBySlot = new Map(message.summaries.map((entry) => [entry.index, entry.story.id]));
        for (const link of message.relations ?? []) {
          const key = pairKey(link);
          seenPairs.add(key);
          relations.set(key, link);
        }
        for (let index = 0; index < message.init.linkCount; index++) {
          const first = idsBySlot.get(message.init.links.a[index]!);
          const second = idsBySlot.get(message.init.links.b[index]!);
          if (first && second) relationSlots.set(index, JSON.stringify([first, second].sort()));
        }
        setPendingLinks(0);
        setRelationVersion((version) => version + 1);
        // Recent identity persists across a same-session reconnect: replayed
        // known ids must not become New again. Only the display is cleared.
        pendingWire.length = 0;
        newExpiry.clear();
        seenArrivalKeys.clear();
        setFreshKeys(new Set<string>());
        setWireRows([]);
        setPendingNew(0);
        setWireOverflow(false);
        // Keep the selected row: a reconnect snapshot preserves the focused
        // story, so the user's row must not jump back to the newest one.
        setLastSeq(message.seq);
        setStoryContexts(message.summaries);
        liveGlobe?.setInit(message);
        if (message.recentWire.length) enqueueWire(message.recentWire, true);
        break;
      }
      case "patch":
        for (const op of message.links) {
          if (op.op === "remove") {
            const key = relationSlots.get(op.index);
            if (key) relations.delete(key);
            relationSlots.delete(op.index);
          } else if (op.relation) {
            const key = pairKey(op.relation);
            if (!seenPairs.has(key)) {
              seenPairs.add(key);
              newPairs.set(key, Date.now());
              op.arrival = !op.relation.unverified && op.type < 2;
              if (paused()) setPendingLinks((count) => count + 1);
            }
            relations.set(key, op.relation);
            relationSlots.set(op.index, key);
          }
        }
        if (message.links.length) setRelationVersion((version) => version + 1);
        setWireArrivals(message.wireArrivals ?? []);
        workerBounds = message.bounds;
        setLastSeq(message.seq);
        for (const op of message.stories)
          if (op.op === "remove") {
            const id = storyContextSlots.get(op.index);
            if (id) {
              storyContexts.delete(id);
              storyContextSlots.delete(op.index);
              setStoryContextVersion((version) => version + 1);
            }
          }
        rememberStoryContexts(message.summaries);
        liveGlobe?.queuePatch(message);
        for (const hit of message.alerts) handleAlertHit(hit);
        enqueueWire(message.wire);
        break;
      case "frameDone":
        workerFrameReady = true;
        break;
      case "resync":
        // Recent identity persists through resync too; only the display clears.
        pendingWire.length = 0;
        newExpiry.clear();
        seenArrivalKeys.clear();
        setFreshKeys(new Set<string>());
        setWireRows([]);
        setPendingNew(0);
        setWireOverflow(false);
        setLastSeq(0);
        setStoryContexts([]);
        break;
    }
  };

  const applySince = (next: number): void => {
    setSince(next);
    setSelectedLink(null);
    if (next > 0) {
      liveGlobe?.clearFocus();
      pendingWire.length = 0;
      newExpiry.clear();
      seenArrivalKeys.clear();
      setFreshKeys(new Set<string>());
      setWireRows([]);
      setPendingNew(0);
      setWireOverflow(false);
    }
    worker?.postMessage({ type: "setSince", since: next });
  };

  onMount(() => {
    newsChime.installAutoUnlock();
    if (initialQuery.has("diagnostics")) {
      (window as unknown as { __dorApp?: unknown }).__dorApp = {
        get bounds() {
          return {
            seen: recentIds.size,
            visible: wireRows().length,
            pending: pendingWire.length,
            brief: briefs.size,
            details: detailsCache.size,
            why: whyCache.size,
            prefetched: prefetched.size,
            worker: workerBounds,
          };
        },
        get selection() {
          const key = selectedArticle();
          const item = key ? wireRows().find((row) => row.key === key) : undefined;
          return {
            key,
            storyId: item?.row.storyId ?? null,
            title: item?.row.title ?? null,
            focusedStoryId: focus()?.storyId ?? null,
            focusedTitle: focus()?.story.title ?? null,
            connection: connection(),
            lastSeq: lastSeq(),
          };
        },
        get rows() {
          return articleRows()
            .slice(0, 200)
            .map((row) => ({
              key: row.key,
              storyId: row.storyId,
              displayIndex: row.displayIndex,
            }));
        },
        // Diagnostics tour inspection hook.
        tour: {
          start: (pinnedIds?: readonly string[]) => startTour(pinnedIds),
          stop: () => stopTour(),
          pause: () => pauseTour(),
          resume: () => resumeTour(),
          get state() {
            return tourState();
          },
        },
      };
    }
    void (async () => {
      await afterShellPaint(loadAbort.signal);
      if (disposed) return;
      // Saved alerts and their live hits are scoped to this anonymous
      // session. Establish it before reading alerts or opening the socket.
      await ensureSession();
      if (disposed) return;
      const runMode =
        initialQuery.get("perf") === "1"
          ? "perf"
          : initialQuery.get("wirefixture") === "1"
            ? "wirefixture"
            : initialQuery.get("mock") === "1"
              ? "mock"
              : "live";
      void loadAlerts();
      void loadHistogram();
      if (runMode === "live") void followController.probeAvailability();
      histogramTimer = setInterval(() => void loadHistogram(), 60_000);
      const { LiveGlobe } = await import("./globe/runtime");
      if (disposed) return;
      liveGlobe = new LiveGlobe(mapContainer, {
        onArrivalHover: setArrivalHover,
        onClusterHover: handleClusterHover,
        onState: (next) => {
          setGlobe(next);
          followController.onGlobeUpdate();
        },
        onFocus: createFocusHandler<FocusDetails>(setFocus, (details) => {
          if (details) {
            pendingInitialStory = null;
            const rows = wireRows().map((item) => ({
              key: item.key,
              storyId: item.row.storyId,
            }));
            // Only a story change may move the selected row; a metadata
            // refresh of the same story keeps the user's row.
            const nextSelection =
              keepSelectionForStory(selectedArticle(), rows, details.storyId) ??
              selectionKeyForStory(rows, details.storyId, requestedSelection);
            requestedSelection = null;
            setSelectedArticle(nextSelection);
            briefs.showCached(details.storyId);
            setStoryDetails(detailsCache.get(details.storyId) ?? null);
            void briefs.load(details.storyId);
            void loadStoryDetails(details.storyId);
            worker?.postMessage({ type: "focus", storyId: details.storyId });
            syncHash(details.storyId);
            // Explicit focus actions open the mid-width drawer; ↑/↓ walks
            // (moveSelection) suppress this so a closed drawer stays closed.
            if (!suppressPanelAutoOpen) {
              if (window.matchMedia("(max-width: 780px)").matches) setWireOpen(true);
              setSidePanelOpen(true);
            }
          } else {
            requestedSelection = null;
            setSelectedArticle(null);
            setThreadOnly(false);
            setSelectedLink(null);
            setStoryText(null);
            setStoryDetails(null);
            syncHash(null);
          }
        }),
        onLinkClick: openLink,
        onView: (nextView) => {
          setView(nextView);
          scheduleHash();
        },
        onContextRestored: () => {
          // Custom GPU state cannot survive a context loss; ask the worker for
          // one authoritative snapshot (no camera move, focus is preserved).
          worker?.postMessage({ type: "refresh" });
        },
      });
      liveGlobe.setStrengthFloor(layerFloor());
      const viewParam = initialHash.get("view")?.split(",").map(Number);
      if (
        viewParam &&
        viewParam.length === 3 &&
        viewParam.every((value) => Number.isFinite(value))
      ) {
        liveGlobe.setView([viewParam[0]!, viewParam[1]!], viewParam[2]!);
      }
      if (initialQuery.get("alert")) setAlertsOpen(true);
      if (initialHash.get("f") === "thread") setThreadOnly(true);
      if (initialHash.get("f") === "second") liveGlobe.setSecondDegree(true);
      if (pendingInitialStory) liveGlobe.focusStoryId(pendingInitialStory);

      worker = new Worker(new URL("./worker/index.ts", import.meta.url), {
        type: "module",
        name: "dor-data-worker",
      });
      worker.onmessage = (event: MessageEvent<WorkerMessage>) => handleMessage(event.data);
      worker.onerror = (event) => {
        setConnection("offline");
        console.error(`data worker: ${event.message}`);
      };
      // Seed filters/prompts before start so the first socket greeting
      // carries them ahead of Hello and the resume snapshot is projected
      // with the app's real prompt set.
      worker.postMessage({
        type: "filters",
        filters: workerFilters(filters()),
      });
      worker.postMessage({ type: "prompts", prompts: prompts() });
      worker.postMessage({
        type: "start",
        since: since(),
        mode: runMode,
      });
      const frame = (): void => {
        if (disposed) return;
        if (workerFrameReady && liveGlobe?.isReady) {
          workerFrameReady = false;
          worker?.postMessage({ type: "frame" });
        }
        workerFrameHandle = requestAnimationFrame(frame);
      };
      workerFrameHandle = requestAnimationFrame(frame);
    })().catch((error) => {
      if (!disposed) {
        setConnection("offline");
        console.error(error);
      }
    });

    const refreshTime = (): void => {
      if (refreshDisplayTimeEnvironment()) setTimeEnvironment((version) => version + 1);
      setNow(Date.now());
    };
    const onTimeVisibility = (): void => {
      if (document.visibilityState === "visible") refreshTime();
      followController.setVisible(!document.hidden);
    };
    refreshTime();
    window.addEventListener("focus", refreshTime);
    window.addEventListener("languagechange", refreshTime);
    document.addEventListener("visibilitychange", onTimeVisibility);
    clockTimer = setInterval(() => setNow(Date.now()), 1000);

    const onKey = (event: KeyboardEvent): void => {
      // ⌘K works everywhere, including from an input.
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        searchInput?.focus();
        return;
      }
      if (event.key === "Escape") {
        // Never consume Esc while the user is typing.
        if (isTypingTarget(event.target)) return;
        // Esc closes the topmost open panel. Consuming the event also keeps
        // the runtime Esc handler from clearing globe focus behind it.
        if (alertsOpen()) {
          event.preventDefault();
          setAlertsOpen(false);
          return;
        }
        if (selectedLink()) {
          event.preventDefault();
          setSelectedLink(null);
          return;
        }
        if (statusOpen()) {
          event.preventDefault();
          setStatusOpen(false);
          return;
        }
        if (filterPanelOpen()) {
          event.preventDefault();
          setFilterPanelOpen(false);
          return;
        }
        if (layersOpen()) {
          event.preventDefault();
          setLayersOpen(false);
          return;
        }
        if (searchOpen()) {
          event.preventDefault();
          setSearchOpen(false);
          return;
        }
        if (firstRunHintVisible()) {
          event.preventDefault();
          const active = document.activeElement;
          const insideCard =
            active instanceof HTMLElement && Boolean(active.closest("#first-run-hint"));
          dismissFirstRunHint(insideCard || active === null || active === document.body);
          return;
        }
        if (sidePanelOpen()) {
          event.preventDefault();
          clearFocus();
          return;
        }
      }
      // Typing, dialogs and open panels own the keyboard: q/Esc/arrows must
      // not change globe focus or walk the wire behind them.
      if (event.target instanceof HTMLElement && event.target.closest("#story-panel")) return;
      if (shouldIgnoreGlobeKeys(event, document)) return;
      if (event.key === "Escape") {
        setSearchOpen(false);
        setSelectedLink(null);
      }
      if (event.shiftKey && event.key.toLowerCase() === "p") {
        event.preventDefault();
        setPerfOverlay((value) => !value);
        return;
      }
      if (event.key === "ArrowDown" || event.key === "ArrowUp") {
        event.preventDefault();
        moveSelection(event.key === "ArrowDown" ? 1 : -1);
      }
    };
    window.addEventListener("keydown", onKey);
    onCleanup(() => {
      window.removeEventListener("keydown", onKey);
      window.removeEventListener("focus", refreshTime);
      window.removeEventListener("languagechange", refreshTime);
      document.removeEventListener("visibilitychange", onTimeVisibility);
      disposed = true;
      loadAbort.abort();
      clearHoverCloseTimer();
      if (workerFrameHandle !== null) cancelAnimationFrame(workerFrameHandle);
      worker?.terminate();
      worker = null;
      liveGlobe?.destroy();
      liveGlobe = null;
      if (clockTimer !== null) clearInterval(clockTimer);
      if (histogramTimer !== null) clearInterval(histogramTimer);
      if (flushTimer !== null) clearTimeout(flushTimer);
      dismissTourHandoff();
      tourController.dispose();
      followController.dispose();
      briefs.dispose();
      if (hashTimer !== null) clearTimeout(hashTimer);
      if (ntfyCopyTimer !== null) clearTimeout(ntfyCopyTimer);
    });
  });

  const articleRows = (): Array<{
    key: string;
    storyId: string;
    displayIndex: number;
  }> =>
    displayRows().flatMap((row, displayIndex) =>
      row.kind === "article" ? [{ key: row.key, storyId: row.item.row.storyId, displayIndex }] : [],
    );

  const focusStory = (storyId: string, options?: { fly?: boolean }): boolean => {
    // Adjacent rows of the same story only move the selection; they must not
    // refocus the globe, refly the camera, or reload the panel.
    if (!storyId) return false;
    if (focus()?.storyId === storyId) return true;
    return liveGlobe?.focusStoryId(storyId, options) ?? false;
  };

  // Fill a missing selection for the focused story once rows exist (deep link
  // or a reconnect that no longer contains the old row). A valid selected row
  // is never replaced here.
  createEffect(() => {
    const details = focus();
    if (!details) return;
    const rows = wireRows().map((item) => ({
      key: item.key,
      storyId: item.row.storyId,
    }));
    const current = selectedArticle();
    if (current && rows.some((row) => row.key === current)) return;
    const key = selectionKeyForStory(rows, details.storyId);
    if (key) setSelectedArticle(key);
  });

  const moveSelection = (delta: number): void => {
    const rows = articleRows();
    const next = nextSelectionIndex(rows, selectedArticle(), delta);
    if (next === null) return;
    const item = rows[next]!;
    requestedSelection = item.key;
    setSelectedArticle(item.key);
    // Keyboard walk keeps the selected row centred: estimated row heights are
    // unreliable for wrapped headlines, and centring is always fully visible.
    virtualizer.scrollToIndex(item.displayIndex, { align: "center" });
    suppressPanelAutoOpen = true;
    try {
      focusStory(item.storyId);
    } finally {
      suppressPanelAutoOpen = false;
    }
  };

  const moveStorySelection = (delta: number): void => {
    const rows = articleRows();
    const next = nextDistinctStoryIndex(rows, focus()?.storyId ?? null, selectedArticle(), delta);
    if (next === null) return;
    const item = rows[next]!;
    requestedSelection = item.key;
    setSelectedArticle(item.key);
    virtualizer.scrollToIndex(item.displayIndex, { align: "center" });
    suppressPanelAutoOpen = true;
    try {
      focusStory(item.storyId);
    } finally {
      suppressPanelAutoOpen = false;
    }
  };

  const selectArticle = (item: WireItem): void => {
    if (!item.row.storyId || focus()?.storyId !== item.row.storyId) clearFocus();
    setSidePanelOpen(true);
    requestedSelection = item.key;
    setSelectedArticle(item.key);
    focusStory(item.row.storyId);
  };

  const clearFocus = (): void => {
    const key = selectedArticle();
    const restore =
      document.activeElement instanceof HTMLElement &&
      document.activeElement.closest("#story-panel");
    if (restore && key)
      queueMicrotask(() => {
        const row = [...document.querySelectorAll<HTMLElement>("[data-wire-key]")].find(
          (node) => node.dataset.wireKey === key,
        );
        row?.querySelector<HTMLButtonElement>(".wr-select")?.focus({ preventScroll: true });
      });
    liveGlobe?.clearFocus();
    setFocus(null);
    setSelectedArticle(null);
    setSelectedLink(null);
    setSidePanelOpen(false);
  };

  const dismissTourHandoff = (): void => {
    if (tourHandoffTimer !== null) {
      clearTimeout(tourHandoffTimer);
      tourHandoffTimer = null;
    }
    setTourHandoffVisible(false);
  };

  const showTourHandoff = (): void => {
    dismissTourHandoff();
    setTourHandoffVisible(true);
    tourHandoffTimer = setTimeout(() => {
      tourHandoffTimer = null;
      setTourHandoffVisible(false);
    }, 3000);
  };

  const prefersReducedMotion = (): boolean =>
    typeof window !== "undefined" &&
    typeof window.matchMedia === "function" &&
    window.matchMedia("(prefers-reduced-motion: reduce)").matches;

  const tourController = createTourController({
    cameraOwner,
    onStateChange: (next) => {
      setTourState(next);
      if (next.active) {
        dismissTourHandoff();
      } else if (next.phase === "done" && next.lastEndReason === "completed") {
        showTourHandoff();
      }
    },
    actions: {
      getRankedStories: () => liveGlobe?.getRankedStories() ?? globe().topStories,
      getTailStories: () => liveGlobe?.getTailStories() ?? [],
      flyToStop: (stop, options) => liveGlobe?.flyToStory(stop.storyId, options) ?? false,
      focusStop: (storyId) => focusStory(storyId, { fly: false }),
      highlightStrongestArc: (active) => liveGlobe?.highlightStrongestFocusedLink(active),
      clearFocus: () => {
        if (focus() || sidePanelOpen()) clearFocus();
      },
      returnToGlobalView: (options) => liveGlobe?.resetView(options),
      cancelCamera: () => liveGlobe?.cancelCamera(),
      prefersReducedMotion,
    },
  });

  const followController = createFollowController({
    cameraOwner,
    onStateChange: setFollowState,
    actions: {
      flyToCoordinates: (coords, options) =>
        liveGlobe?.flyTo([coords.lon, coords.lat], FOLLOW_PLACED_ZOOM, options),
      focusStory: (storyId, options) => {
        if (options.instant) {
          const moved = liveGlobe?.flyToStory(storyId, { instant: true }) ?? false;
          const focused = focusStory(storyId, { fly: false });
          if (focused) setSidePanelOpen(true);
          return moved || focused;
        }
        const alreadyFocused = focus()?.storyId === storyId;
        const focused = focusStory(storyId);
        if (focused) {
          if (alreadyFocused) liveGlobe?.flyToStory(storyId);
          setSidePanelOpen(true);
        }
        return focused;
      },
      hasStory: (storyId) => liveGlobe?.hasStory(storyId) ?? false,
      findWireStoryId: (articleId) => {
        const live = wireRows().find((item) => item.row.articleId === articleId && item.row.storyId);
        if (live) return live.row.storyId;
        const queued = pendingWire.find((item) => item.row.articleId === articleId && item.row.storyId);
        return queued?.row.storyId ?? null;
      },
      cancelCamera: () => liveGlobe?.cancelCamera(),
      prefersReducedMotion,
    },
  });

  // Paused intake (server-side, no jev spend) means nothing new will arrive:
  // Follow next has nothing to follow, so it is disabled with that reason.
  // A local value bridges the gap between a click and the next 15 s health
  // poll; it clears once the server agrees.
  const [intakeLocal, setIntakeLocal] = createSignal<boolean | null>(null);
  const [intakeBusy, setIntakeBusy] = createSignal(false);
  const [intakeError, setIntakeError] = createSignal<string | null>(null);
  const intakePaused = createMemo(() => intakeLocal() ?? health().intakePaused === true);
  createEffect(() => {
    const local = intakeLocal();
    if (local !== null && (health().intakePaused === true) === local) setIntakeLocal(null);
  });
  const toggleIntake = async (): Promise<void> => {
    if (intakeBusy()) return;
    const next = !intakePaused();
    setIntakeBusy(true);
    setIntakeError(null);
    try {
      const payload = await apiJson<{ paused: boolean }>("/api/intake", {
        method: "POST",
        body: JSON.stringify({ paused: next }),
      });
      setIntakeLocal(payload.paused);
    } catch (error) {
      setIntakeError(error instanceof Error ? error.message : String(error));
    } finally {
      setIntakeBusy(false);
    }
  };
  const followControlState = createMemo<FollowState>(() =>
    intakePaused() && !followState().active
      ? {
          ...followState(),
          phase: "unavailable",
          unavailableReason:
            "jev is paused: no new articles and no model spend, so there is nothing to follow. Click Resume jev for live arrivals.",
        }
      : followState(),
  );
  createEffect(() => {
    if (intakePaused() && untrack(followState).active) followController.cancelFollow();
  });

  const tourPreview = createMemo(() => {
    globe();
    return tourController.previewStops(tourPins());
  });
  const activeTourPinCount = createMemo(() => {
    globe();
    return tourPins().filter((id) => liveGlobe?.hasStory(id) ?? false).length;
  });

  const toggleStoryTourPin = (storyId: string): void => {
    const current = tourPins();
    const base = current.includes(storyId)
      ? current
      : current.filter((id) => liveGlobe?.hasStory(id) ?? false);
    const result = toggleTourPin(base, storyId);
    if (result.limitReached) return;
    saveTourPins(result.pins);
    setTourPins(result.pins);
  };

  const clearTourPins = (): void => {
    saveTourPins([]);
    setTourPins([]);
  };

  const startTour = (pinnedIds: readonly string[] = tourPins()): TourStartResult =>
    tourController.startTour(pinnedIds);
  const stopTour = (): void => tourController.stopTour();
  const pauseTour = (): void => tourController.pauseTour();
  const resumeTour = (): void => tourController.resumeTour();

  const firstRunHintVisible = createMemo(
    () => firstRunHintReopened() || (!firstRunHintDismissed() && globe().ready),
  );
  const dismissFirstRunHint = (returnFocus = false): void => {
    saveFirstRunHintDismissed();
    setFirstRunHintDismissed(true);
    setFirstRunHintReopened(false);
    if (returnFocus) {
      queueMicrotask(() => {
        if (hintTriggerButton?.isConnected) {
          hintTriggerButton.focus({ preventScroll: true });
        }
      });
    }
  };
  const toggleFirstRunHint = (): void => {
    if (firstRunHintVisible()) {
      dismissFirstRunHint();
      return;
    }
    setLayersOpen(false);
    setFilterPanelOpen(false);
    setStatusOpen(false);
    setFirstRunHintReopened(true);
  };

  const hideFirstRunHintForSession = (): void => {
    setFirstRunHintDismissed(true);
    setFirstRunHintReopened(false);
  };

  // Hide the first-run hint for this session (including when reopened via "?")
  // whenever a story sheet opens/changes or Follow becomes active while the hint
  // is currently visible, so the phone hint sheet never covers the story panel or
  // follow ticker without persisting a dismissal the user didn't choose.
  const openStoryKey = createMemo(() =>
    sidePanelOpen() ? (focus()?.storyId ?? selectedArticle() ?? "__open__") : null,
  );
  const followActive = createMemo(() => followState().active);
  let prevOpenStoryKey: string | null = null;
  let prevFollowActive = false;
  createEffect(() => {
    const storyKey = openStoryKey();
    const following = followActive();
    const storyOpened = storyKey !== null && storyKey !== prevOpenStoryKey;
    const followStarted = following && !prevFollowActive;
    prevOpenStoryKey = storyKey;
    prevFollowActive = following;
    if ((storyOpened || followStarted) && untrack(firstRunHintVisible)) {
      hideFirstRunHintForSession();
    }
  });
  const startTourFromHint = (): void => {
    const result = startTour();
    if (result.ok) dismissFirstRunHint();
  };

  createEffect(() => {
    if (!tourState().active) return;
    const detach = attachTourInterrupt({
      onInterrupt: () => tourController.stopTour("interrupted"),
      onTogglePause: () => {
        if (tourState().paused) tourController.resumeTour();
        else tourController.pauseTour();
      },
    });
    onCleanup(detach);
  });

  const goLive = (): void => {
    setNow(Date.now());
    void loadHistogram();
    backToLatest();
  };

  const partOfStory = createMemo(() => {
    const details = focus();
    if (!details || view().zoom < 13.5) return null;
    const primary = details.story.locations[details.story.primary] ?? details.story.locations[0];
    if (!primary) return null;
    const km = distanceKm(view().center[1], view().center[0], primary.lat, primary.lon);
    const direction =
      km < 0.05
        ? "here"
        : `${km.toFixed(km >= 10 ? 0 : 1)} km ${bearingLabel(
            view().center[1],
            view().center[0],
            primary.lat,
            primary.lon,
          )} ←`;
    return {
      title: details.story.title,
      precision: precisionLabel(primary.precision).toLowerCase(),
      direction,
    };
  });

  const focusTopStory = (story: StorySummary): void => {
    liveGlobe?.focusStoryId(story.id);
  };

  const liveLabel = createMemo(() => connectionLabel(connection()));
  const connectionStatus = createMemo(() => connectionStatusCopy(connection()));

  /** Links grouped by strength, matching board M2's tiers. */
  const linkTiers = createMemo(() => groupLinksByStrength(focus()?.hud.links ?? []));

  const ntfyAlerts = createMemo(() =>
    alertList().filter((alert) => Boolean(alert.ntfy_topic) && alert.channels.includes("ntfy")),
  );

  const copyNtfyTopic = async (topic: string): Promise<void> => {
    try {
      await navigator.clipboard.writeText(topic);
    } catch {
      return;
    }
    setNtfyCopied(topic);
    if (ntfyCopyTimer !== null) clearTimeout(ntfyCopyTimer);
    ntfyCopyTimer = setTimeout(() => setNtfyCopied(null), 1600);
  };

  // A modal dialog owns the page: background controls are inert, not just
  // visually behind the drawer. Re-apply as children mount (toasts, mobile
  // sheet) so nothing outside the dialog stays interactive. Runs before the
  // focus-restore effect below.
  const applyInert = (): void => {
    for (const child of document.querySelectorAll<HTMLElement>(".app3 > *")) {
      if (child.classList.contains("alerts-drawer")) continue;
      child.setAttribute("inert", "");
    }
  };
  const clearInert = (): void => {
    for (const child of document.querySelectorAll<HTMLElement>(".app3 > *")) {
      child.removeAttribute("inert");
    }
  };
  createEffect(() => {
    if (alertsOpen()) {
      applyInert();
      const root = document.querySelector(".app3");
      if (!inertObserver && root && typeof MutationObserver !== "undefined") {
        inertObserver = new MutationObserver(() => {
          if (alertsOpen()) applyInert();
        });
        inertObserver.observe(root, { childList: true });
      }
    } else {
      inertObserver?.disconnect();
      inertObserver = null;
      clearInert();
    }
  });
  onCleanup(() => {
    inertObserver?.disconnect();
    inertObserver = null;
    clearInert();
  });

  // Modal focus: remember the opener, move focus in, restore it on close.
  createEffect(() => {
    if (alertsOpen()) {
      const active = document.activeElement;
      alertsReturnFocus = active instanceof HTMLElement ? active : null;
      queueMicrotask(() => alertsDialog?.focus());
    } else if (alertsReturnFocus) {
      const target = alertsReturnFocus;
      alertsReturnFocus = null;
      if (target.isConnected) target.focus();
    }
  });

  createEffect(() => {
    if (sidePanelOpen())
      queueMicrotask(() => document.getElementById("story-panel")?.focus({ preventScroll: true }));
  });

  // Disclosures own focus while open and return it to their opener on close.
  for (const [isOpen, id] of [
    [filterPanelOpen, "news-filters"],
    [statusOpen, "live-status"],
    [layersOpen, "map-layers"],
  ] as const) {
    createEffect(() => {
      if (!isOpen()) return;
      const opener = document.activeElement instanceof HTMLElement ? document.activeElement : null;
      queueMicrotask(() =>
        document
          .getElementById(id)
          ?.querySelector<HTMLButtonElement>("button")
          ?.focus({ preventScroll: true }),
      );
      onCleanup(() => {
        if (opener?.isConnected) opener.focus({ preventScroll: true });
      });
    });
  }

  const dialogFocusables = (): HTMLElement[] => {
    if (!alertsDialog) return [];
    const selector =
      'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';
    return [...alertsDialog.querySelectorAll<HTMLElement>(selector)].filter(
      (element) => element.getAttribute("aria-hidden") !== "true",
    );
  };

  const onAlertsKeyDown = (event: KeyboardEvent): void => {
    if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      setAlertsOpen(false);
      return;
    }
    if (event.key !== "Tab") return;
    const nodes = dialogFocusables();
    if (nodes.length === 0) {
      event.preventDefault();
      alertsDialog?.focus();
      return;
    }
    const active = document.activeElement as HTMLElement | null;
    const current = active === null ? -1 : nodes.indexOf(active);
    const next = nextTabStop(nodes.length, current, event.shiftKey);
    if (next === null) return;
    event.preventDefault();
    nodes[next]!.focus();
  };

  return (
    <div
      class={`app3 ${sidePanelOpen() ? "drawer-open" : ""} ${wireOpen() ? "wire-open" : ""}`}
      style={{ "--feed-chrome": paused() ? "156px" : "110px" }}
    >
      <AppHeader
        active="globe"
        status={connection() === "online" ? (health().ok === false ? "warn" : "ok") : connection() === "offline" ? "danger" : "warn"}
        statusLabel={liveLabel()}
        globeHref={`${location.pathname}${location.search}${location.hash}`}
        processingHref={processingHref(
          focus()?.storyId ?? selectedItem()?.row.storyId ?? null,
          focusedSource()?.article.article_id ?? selectedItem()?.row.articleId ?? null,
        )}
        evolutionHref={evolutionHref(focus()?.storyId ?? selectedItem()?.row.storyId ?? null)}
        onProcessing={() => openProcessing(focus()?.storyId ?? selectedItem()?.row.storyId ?? null)}
        onEvolution={() => openEvolution(focus()?.storyId ?? selectedItem()?.row.storyId ?? null)}
      >
        <button
          class={`live pill pill--${connection() === "online" ? (health().ok === false ? "warn" : "ok") : connection() === "offline" ? "danger" : "warn"}`}
          aria-expanded={statusOpen()}
          aria-controls="live-status"
          aria-label={`Status: ${liveLabel()}${health().ok === false ? ", sources degraded" : ""}`}
          onClick={() => {
            setStatusOpen(!statusOpen());
            setFilterPanelOpen(false);
            setLayersOpen(false);
          }}
        >
          <span class="app-connection-label">{liveLabel().charAt(0) + liveLabel().slice(1).toLowerCase()}
          {health().ok === false ? " · degraded" : ""} <span aria-hidden="true">⌄</span></span>
        </button>
        <Show when={!health().intakeControl && intakePaused()}>
          <span
            class="pill pill--warn intake-paused-pill"
            role="status"
            title="jev is paused: no new articles and no model spend. Stored stories and relationships stay on the globe."
          >
            jev paused
          </span>
        </Show>
        <label class={`search ${searchFocused() ? "focused" : ""}`}>
          <span aria-hidden="true">⌕</span>
          <input
            ref={searchInput}
            type="text"
            role="combobox"
            value={searchQuery()}
            placeholder="Search stories, places, people"
            aria-autocomplete="list"
            aria-expanded={searchOpen()}
            aria-controls="search-listbox"
            aria-activedescendant={
              searchActive() >= 0 ? searchOptions()[searchActive()]?.id : undefined
            }
            onFocus={() => {
              setSearchFocused(true);
              if (suppressSearchOpen) {
                suppressSearchOpen = false;
                return;
              }
              setSearchOpen(true);
              setSearchActive(-1);
            }}
            onBlur={() => {
              setSearchFocused(false);
              setTimeout(() => {
                const active = document.activeElement;
                if (active instanceof HTMLElement && active.closest(".search-results")) return;
                closeSearch();
              }, 150);
            }}
            onInput={(event) => {
              const query = event.currentTarget.value;
              setSearchQuery(query);
              setSearchOpen(true);
              setSearchActive(-1);
              void searchPlaces(query);
            }}
            onKeyDown={(event) => {
              if (event.key === "Escape") {
                event.stopPropagation();
                closeSearch();
                searchInput.blur();
              } else if (event.key === "ArrowDown") {
                event.preventDefault();
                setSearchOpen(true);
                moveSearchActive(1);
              } else if (event.key === "ArrowUp") {
                event.preventDefault();
                setSearchOpen(true);
                moveSearchActive(-1);
              } else if (event.key === "Enter") {
                event.preventDefault();
                if (searchActive() >= 0) activateSearchOption(searchActive());
                else if (searchOptions().length > 0) activateSearchOption(0);
              }
            }}
            aria-label="Search stories, places and people"
          />
          <span class="kbd">⌘K</span>
        </label>
        <Show when={searchOpen()}>
          <div
            id="search-listbox"
            class="search-results glass"
            role="listbox"
            aria-label="Search results"
            onKeyDown={onSearchListKeyDown}
            onFocusOut={(event) => {
              const next = event.relatedTarget;
              if (next instanceof Node && event.currentTarget.contains(next)) return;
              closeSearch();
            }}
          >
            <span class="cap" aria-hidden="true">
              {searchQuery().trim() ? `${searchOptions().length} results` : "Top stories"}
            </span>
            <Show
              when={searchResults().length > 0}
              fallback={
                <div class="search-none" role="option" aria-disabled="true" aria-selected="false">
                  No story matches “{searchQuery()}”.
                </div>
              }
            >
              <For each={searchResults()}>
                {(result, index) => (
                  <button
                    class="search-result"
                    id={`search-story-${index()}`}
                    role="option"
                    aria-selected={searchActive() === index()}
                    onFocus={() => setSearchActive(index())}
                    onMouseEnter={() => setSearchActive(index())}
                    onClick={() => activateSearchOption(index())}
                    title={`Updated ${displayDateTime(Number(result.story.updatedAt) * 1000)}`}
                  >
                    <span class="dot" style={`--c:${hexColor(result.category)}`} />
                    <span class="h">
                      <b>{result.story.title}</b>
                      <small>
                        {categoryLabel(result.category)} · {result.place} ·{" "}
                        {result.story.sourceCount} sources · updated{" "}
                        <time
                          aria-label={`Updated ${displayDateTime(Number(result.story.updatedAt) * 1000)}`}
                        >
                          {displayTime(Number(result.story.updatedAt) * 1000)}
                        </time>
                      </small>
                    </span>
                  </button>
                )}
              </For>
            </Show>
            <Show when={cmdPlaces().length > 0}>
              <span class="cap search-section" aria-hidden="true">
                Places
              </span>
              <For each={cmdPlaces()}>
                {(place, index) => {
                  const optionIndex = (): number => searchResults().length + index();
                  return (
                    <button
                      class="search-result"
                      id={`search-place-${index()}`}
                      role="option"
                      aria-selected={searchActive() === optionIndex()}
                      onFocus={() => setSearchActive(optionIndex())}
                      onMouseEnter={() => setSearchActive(optionIndex())}
                      onClick={() => activateSearchOption(optionIndex())}
                    >
                      <span class="dot" style="--c:#5ef2ff" />
                      <span class="h">
                        <b>{place.name}</b>
                        <small>{place.country || "Place"}</small>
                      </span>
                    </button>
                  );
                }}
              </For>
            </Show>
          </div>
        </Show>
        <div class="right">
          <TourControl
            active={tourState().active}
            eligible={tourPreview().eligible}
            disabledReason={tourPreview().reason}
            storedPinCount={tourPins().length}
            activePinCount={activeTourPinCount()}
            onStart={() => startTour()}
            onStop={() => stopTour()}
            onClearPins={clearTourPins}
          />
          <Show when={health().intakeControl || intakeLocal() !== null}>
            <button
              type="button"
              class={`chip intake-toggle${intakePaused() ? " is-paused" : ""}`}
              aria-pressed={intakePaused()}
              disabled={intakeBusy()}
              title={
                intakeError()
                  ? `Could not switch jev: ${intakeError()}`
                  : intakePaused()
                    ? "jev is paused: no new articles and no model spend. Stored stories and relationships stay on the globe. Click to resume live news."
                    : "Pause jev: stop new articles and every jev call. Stored stories and relationships stay on the globe."
              }
              onClick={() => void toggleIntake()}
            >
              {intakePaused() ? "Resume jev" : "Pause jev"}
            </button>
          </Show>
          <FollowControl
            state={followControlState()}
            onStart={() => followController.startFollow()}
            onCancel={() => followController.cancelFollow()}
          />
          <button
            class="chip"
            aria-expanded={filterPanelOpen()}
            aria-controls="news-filters"
            onClick={() => {
              setFilterPanelOpen(!filterPanelOpen());
              setStatusOpen(false);
              setLayersOpen(false);
            }}
          >
            Filters{activeFilterCount() > 0 ? ` (${activeFilterCount()})` : ""}
          </button>
          <span
            class="local-clock"
            tabindex="0"
            title={displayDateTime(now())}
            aria-label={`Local time: ${displayDateTime(now())}`}
          >
            Local {clock().zone} <b>{clock().text}</b>
          </span>
          <button
            class={`ibtn chime-btn${soundMuted() ? " muted" : ""}`}
            aria-pressed={!soundMuted()}
            title={
              soundMuted()
                ? "Subtle submarine arrival sonar muted — click to enable"
                : "Subtle submarine arrival sonar on — click to mute"
            }
            aria-label={
              soundMuted()
                ? "Unmute subtle submarine arrival sonar"
                : "Mute subtle submarine arrival sonar"
            }
            onClick={() => {
              const nextMuted = !soundMuted();
              setSoundMuted(nextMuted);
              newsChime.setMuted(nextMuted);
              if (!nextMuted) newsChime.play(4, { force: true });
            }}
          >
            {soundMuted() ? "🔇" : "🔔"}
          </button>
          <button
            class="ibtn bell"
            title="Alerts"
            aria-label="Alerts"
            onClick={() => {
              setAlertsOpen(true);
              void refreshAlertsAndHits();
            }}
          >
            ◔
            <Show when={alertToasts().length > 0}>
              <span class="badge">{alertToasts().length}</span>
            </Show>
          </button>
          <button
            ref={(el) => {
              hintTriggerButton = el;
            }}
            type="button"
            class="ibtn hint-trigger"
            aria-expanded={firstRunHintVisible()}
            aria-controls="first-run-hint"
            title="About Dor and globe legend"
            aria-label="About Dor and globe legend"
            onClick={toggleFirstRunHint}
          >
            ?
          </button>
        </div>
      </AppHeader>

      <Show when={filterPanelOpen()}>
        <section
          id="news-filters"
          class="filter-drawer glass"
          role="region"
          aria-label="News filters"
        >
          <div class="disclosure-head">
            <h2>
              Filters
              {activeFilterCount() > 0 ? ` (${activeFilterCount()})` : ""}
            </h2>
            <button
              class="text-btn"
              aria-label="Close filters"
              onClick={() => setFilterPanelOpen(false)}
            >
              Close ×
            </button>
          </div>
          <div class="filter-row">
            <span class="cap">Category</span>
            <span>
              {filters().categories.length === 0 ? "All" : `${filters().categories.length} active`}
            </span>
          </div>
          <div class="chips" role="group" aria-label="Categories">
            <button
              class="chip"
              aria-pressed={filters().categories.length === 0}
              onClick={() => updateFilters({ categories: [] })}
            >
              All
            </button>
            <For each={CATEGORIES}>
              {(category) => (
                <button
                  class="chip"
                  style={`--c:${category.color}`}
                  aria-pressed={filters().categories.includes(category.category)}
                  onClick={() => {
                    const active = filters().categories;
                    updateFilters({
                      categories: active.includes(category.category)
                        ? active.filter((item) => item !== category.category)
                        : [...active, category.category],
                    });
                  }}
                >
                  <span class="sw" />
                  {category.label}
                </button>
              )}
            </For>
          </div>
          <label class="filter-field">
            <span>Sources</span>
            <input
              value={filters().sources.join(", ")}
              placeholder="Economic Times, BBC News"
              onInput={(event) =>
                updateFilters({
                  sources: event.currentTarget.value
                    .split(",")
                    .map((source) => source.trim())
                    .filter(Boolean),
                })
              }
            />
          </label>
          <label class="filter-field">
            <span>Region / place text</span>
            <input
              value={filters().regions.join(", ")}
              placeholder="Europe, Indonesia"
              onInput={(event) =>
                updateFilters({
                  regions: event.currentTarget.value
                    .split(",")
                    .map((region) => region.trim())
                    .filter(Boolean),
                })
              }
            />
          </label>
          <div class="filter-grid">
            <label class="filter-field">
              <span>Min sources</span>
              <input
                type="number"
                min="0"
                value={filters().minSources}
                onInput={(event) =>
                  updateFilters({
                    minSources: Number(event.currentTarget.value) || 0,
                  })
                }
              />
            </label>
            <label class="filter-field">
              <span>Language</span>
              <input
                value={filters().lang.join(", ")}
                placeholder="en"
                onInput={(event) =>
                  updateFilters({
                    lang: event.currentTarget.value
                      .split(",")
                      .map((lang) => lang.trim())
                      .filter(Boolean),
                  })
                }
              />
            </label>
          </div>
          <label class="filter-field">
            <span>Within radius of</span>
            <input
              value={filterPlaceQuery()}
              placeholder="Search a city or country"
              onInput={(event) => {
                setFilterPlaceQuery(event.currentTarget.value);
                void searchPlaces(event.currentTarget.value, true);
              }}
            />
          </label>
          <Show when={filterPlaceResults().length > 0}>
            <div class="filter-place-results">
              <For each={filterPlaceResults().slice(0, 5)}>
                {(place) => (
                  <button onClick={() => selectFilterPlace(place)}>
                    {place.name} <span>{place.country}</span>
                  </button>
                )}
              </For>
            </div>
          </Show>
          <div class="filter-grid">
            <label class="filter-field">
              <span>Radius km</span>
              <input
                type="number"
                min="0"
                value={filters().radiusKm}
                onInput={(event) => {
                  const radiusKm = Number(event.currentTarget.value) || 0;
                  const place = filterPlace();
                  updateFilters({
                    radiusKm,
                    ...(place ? { lat: place.lat, lon: place.lon } : {}),
                  });
                }}
              />
            </label>
            <label class="filter-toggle">
              <input
                type="checkbox"
                checked={hideNonMatches()}
                onChange={(event) => setHideNonMatches(event.currentTarget.checked)}
              />
              Hide prompt non-matches
            </label>
          </div>
          <p class="scope-note">
            Source and language filters apply to the latest list only. Globe stories do not carry
            source or language membership.
          </p>
          <label class="prompt">
            <span class="spark" aria-hidden="true">
              ✦
            </span>
            <input
              type="text"
              value={promptInput()}
              placeholder="Filter with a prompt, e.g. “protests that could disrupt shipping”"
              aria-label="Prompt filter"
              onInput={(event) => setPromptInput(event.currentTarget.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter") {
                  event.preventDefault();
                  addPrompt();
                }
              }}
            />
            <span class="kbd">↵</span>
          </label>
          <Show when={prompts().length > 0}>
            <div class="pfs">
              <For each={prompts()}>
                {(prompt) => (
                  <span class="pf on">
                    <span class="k">PROMPT</span>
                    {prompt}
                    <button
                      class="x"
                      title="Remove prompt"
                      aria-label={`Remove prompt ${prompt}`}
                      onClick={() => updatePrompts(prompts().filter((item) => item !== prompt))}
                    >
                      ×
                    </button>
                  </span>
                )}
              </For>
              <button
                class={`pf ${hideNonMatches() ? "on" : ""}`}
                onClick={() => setHideNonMatches((value) => !value)}
              >
                <span class="k">SHOW</span>
                {hideNonMatches() ? "Matches only" : "All rows dimmed"}
              </button>
            </div>
          </Show>
          <Show when={focus()}>
            <div class="pfs">
              <span class="pf on">
                <span class="k">THREAD</span>
                {focus()!.story.title.length > 34
                  ? `${focus()!.story.title.slice(0, 34)}…`
                  : focus()!.story.title}
                <button class="x" title="Clear focus" aria-label="Clear focus" onClick={clearFocus}>
                  ×
                </button>
              </span>
              <button
                class={`pf ${threadOnly() ? "on" : ""}`}
                aria-pressed={threadOnly()}
                onClick={() => {
                  setThreadOnly((value) => !value);
                  syncHash();
                }}
              >
                <span class="k">SHOW</span>
                {threadOnly() ? "Only this thread" : "All articles"}
              </button>
              <button
                class={`pf ${globe().secondDegree ? "on" : ""}`}
                aria-pressed={globe().secondDegree}
                onClick={() => {
                  liveGlobe?.setSecondDegree(!globe().secondDegree);
                  syncHash();
                }}
              >
                <span class="k">2ND°</span>
                {globe().secondDegree ? "on" : "off"}
              </button>
            </div>
          </Show>
          <div class="seg" role="group" aria-label="Stream granularity">
            <button aria-pressed={!storiesOnly()} onClick={() => setStoriesOnly(false)}>
              Every article
            </button>
            <button
              aria-pressed={storiesOnly()}
              disabled={storyCount() === 0}
              onClick={() => setStoriesOnly(true)}
            >
              Stories only
            </button>
          </div>
          <div class="filter-actions">
            <span class="cap">
              {filterPlace()
                ? `${filterPlace()!.name} · ${filters().radiusKm} km`
                : "No radius centre"}
            </span>
            <button
              class="text-btn"
              onClick={() => {
                updatePrompts([]);
                setPromptInput("");
                setHideNonMatches(false);
                setStoriesOnly(false);
                setThreadOnly(false);
                setFilterPlace(null);
                setFilterPlaceQuery("");
                setFilterPlaceResults([]);
                updateFilters({ ...EMPTY_FILTERS });
                syncHash();
              }}
            >
              Reset all filters
            </button>
          </div>
        </section>
      </Show>
      <Show when={statusOpen()}>
        <section
          id="live-status"
          class="status-drawer glass"
          role="dialog"
          aria-modal="false"
          aria-label="Live status"
        >
          <div class="disclosure-head">
            <h2>Status · {liveLabel()}</h2>
            <button class="text-btn" aria-label="Close status" onClick={() => setStatusOpen(false)}>
              Close ×
            </button>
          </div>
          <p>
            {connection() === "online" && wireRows().length > 0
              ? "Connected to the live stream. New articles appear as configured sources publish."
              : connectionStatus().body}
          </p>
          <p class="scope-note">
            {arrivalAgeLabel()}. Connectivity does not mean every source publishes continuously.
          </p>
          <span class={`health ${healthClass(health())}`}>{healthLabel(health())}</span>
          <p class="scope-note">{health().detail || "Source health is not available yet."}</p>
          <Show when={connection() !== "online" && reconnectIn() !== null}>
            <p class="scope-note">Retry in {Math.ceil(reconnectIn()! / 1000)}s</p>
          </Show>
          <details>
            <summary>Advanced diagnostics</summary>
            <p class="scope-note">
              Sequence {lastSeq()} · {connection()} · {storyCount().toLocaleString()} stories ·{" "}
              {linkCount().toLocaleString()} links
            </p>
            <span class="rate">
              <i>
                <For each={rateBars()}>{(height) => <b style={`height:${height}%`} />}</For>
              </i>
              {rate()} articles / min
            </span>
            <div class="ln2">
              Perf overlay
              <button
                class={`sw2 ${perfOverlay() ? "" : "off"}`}
                aria-pressed={perfOverlay()}
                aria-label="Toggle perf overlay"
                onClick={() => setPerfOverlay((value) => !value)}
              >
                <span class="kbd">⇧P</span>
              </button>
            </div>
            <a class="ops-link mono" href="/ops" target="_blank" rel="noopener noreferrer">
              OPS
            </a>{" "}
          </details>
        </section>
      </Show>

      <aside id="live-wire" class={`wire mobile-tab-${mobileTab()}`} aria-label="Latest news">
        <div class="mobile-tabs" role="tablist" aria-label="News sections">
          <For each={["wire", "threads", "near", "alerts"] as const}>
            {(tab) => (
              <button
                role="tab"
                aria-selected={mobileTab() === tab}
                onClick={() => {
                  setMobileTab(tab);
                  if (tab === "alerts") void loadAlerts();
                }}
              >
                {tab === "wire"
                  ? "Latest news"
                  : tab === "threads"
                    ? "Threads"
                    : tab === "near"
                      ? "Near me"
                      : "Alerts"}
              </button>
            )}
          </For>
        </div>
        <div class="wire-head">
          <div class="r1">
            <h2>Latest news</h2>

            <button
              class="text-btn pause-btn"
              aria-pressed={pausedByUser()}
              title={
                pausedByUser()
                  ? "Resume inserting new articles at the top"
                  : "Pause inserting new articles (ingestion continues)"
              }
              onClick={togglePause}
            >
              {pausedByUser() ? "Resume" : "Pause"}
            </button>
            <StartFresh since={since()} onSinceChange={applySince} />
          </div>
          <p class="feed-state">
            {paused() ? "List held · globe keeps updating" : "Latest articles"} ·{" "}
            {arrivalAgeLabel()}
          </p>
          <Show when={paused()}>
            <button class="paused-pill" onClick={backToLatest}>
              <span>
                {wireOverflow()
                  ? `1000+ arrivals · retained: ${pendingSummary()}`
                  : pendingNew() > 0 || pendingLinks() > 0
                    ? pendingSummary()
                    : "List held"}
              </span>
              <b>Back to latest</b>
            </button>
          </Show>
        </div>

        <div
          class="wrows"
          ref={scrollElement}
          onScroll={(event) => setScrollTop(event.currentTarget.scrollTop)}
          role="region"
          aria-label="Live article wire"
          data-paused={paused()}
          data-pause={pausedByUser()}
          data-scroll={scrollTop()}
          data-wire={wireRows().length}
          data-display={displayRows().length}
          data-pending={pendingNew()}
        >
          <Show
            when={displayRows().length > 0}
            fallback={
              <StatePanel kind={connection() === "online" ? "empty" : "offline"}
                title={connectionStatus().title} message={connectionStatus().body}
                action="Retry" onAction={() => window.location.reload()} />
            }
          >
            <div
              style={{
                height: `${virtualizer.getTotalSize()}px`,
                position: "relative",
              }}
            >
              <For each={virtualizer.getVirtualItems()}>
                {(virtualRow) => {
                  const display = () => displayRows()[virtualRow.index];
                  return (
                    <div
                      data-index={virtualRow.index}
                      ref={(element) => {
                        element.setAttribute("data-index", String(virtualRow.index));
                        virtualizer.measureElement(element);
                      }}
                      class={`wr ${
                        display()?.kind === "article" &&
                        freshKeys().has(display()!.item.key) &&
                        arrivalHover() === display()!.item.row.storyId ? "arrival-hover" : ""
                      } ${
                        display()?.kind === "article" &&
                        selectedArticle() ===
                          (display() as { kind: "article"; item: WireItem }).item.key
                          ? "sel"
                          : ""
                      } ${
                        display()?.kind === "article" &&
                        freshKeys().has((display() as { kind: "article"; item: WireItem }).item.key)
                          ? "fresh"
                          : ""
                      } ${
                        display()?.kind === "article" && focus()
                          ? threadIds().has(
                              (display() as { kind: "article"; item: WireItem }).item.row.storyId,
                            )
                            ? "thread"
                            : "dim"
                          : ""
                      } ${
                        display()?.kind === "article" &&
                        prompts().length > 0 &&
                        activeScore((display() as { kind: "article"; item: WireItem }).item.row) <
                          0.5
                          ? "dim"
                          : ""
                      }`}
                      style={{
                        position: "absolute",
                        top: 0,
                        left: 0,
                        width: "100%",
                        transform: `translateY(${virtualRow.start}px)`,
                      }}
                    >
                      {(() => {
                        const item = display();
                        if (!item) return null;
                        const row = item.item.row;
                        const color = hexColor(row.category);
                        const story = storyContext(row.storyId);
                        const location = wireLocation(row) ?? story?.location;
                        const place = wirePlace(row, story?.place);
                        const provenance = wireMetadataProvenance(row);
                        const isNew = freshKeys().has(item.item.key);
                        const relation = () => relationContext(row.storyId, item.item.receivedAt);
                        const timestamp = Number(row.at) * 1000;
                        const observed = !(timestamp > 0 && timestamp <= item.item.receivedAt);
                        // Recent `at` can also be a server fetch-time fallback. Only
                        // a date older than a week reliably identifies back-catalog.
                        const archive =
                          !observed && item.item.receivedAt - timestamp > 7 * 86400_000;
                        const timeTitle = observed
                          ? `Seen ${displayDateTime(item.item.receivedAt)}`
                          : archive
                            ? `Published ${displayDateTime(timestamp)}`
                            : `Publication time, or when Dor first saw it if the source gave none: ${displayDateTime(timestamp)}`;
                        const tooltip = [
                          row.title,
                          place.title,
                          provenance.approx ? provenance.title : "",
                        ]
                          .filter(Boolean)
                          .join(" · ");
                        return (
                          <div
                            class="wr-body"
                            style={`--c:${color}`}
                            onMouseEnter={() => rowEnter(row.storyId)}
                            onMouseLeave={rowLeave}
                            title={tooltip}
                            data-wire-at={wirePublishMs(row, item.item.receivedAt)}
                            data-wire-key={item.item.key}
                          >
                            <button class="wr-select" onClick={() => selectArticle(item.item)}>
                              <span class="headline-line">
                                <Show when={isNew}>
                                  <span class="new-badge">{arrivalKind(item.item)}</span>
                                </Show>
                                <Show when={archive}>
                                  <span class="pill pill--muted wr-archive">Archive</span>{" "}
                                </Show>
                                <Show when={provenance.place}>
                                  <span class="wr-approx" title={provenance.title}>
                                    Approx. location ·{" "}
                                  </span>
                                </Show>
                                <span class="title">{row.title || "Untitled article"}</span>
                              </span>
                            </button>
                            <Show when={isNew && (story?.title || relation())}>
                              <div class="article-meta">
                                <Show when={relation()?.fresh}>
                                  <span class="new-badge">New link</span>
                                </Show>
                                {relation()?.text ??
                                  `Joins ${story?.title} · ${story?.sourceCount} sources`}
                              </div>
                            </Show>
                            <Show when={item.folded}>
                              <button
                                class="wr-coverage"
                                onClick={() =>
                                  setExpandedCoverage((previous) => {
                                    const next = new Set(previous);
                                    if (next.has(item.key)) next.delete(item.key);
                                    else next.add(item.key);
                                    return next;
                                  })
                                }
                              >
                                {expandedCoverage().has(item.key) ? "Hide" : "Show"} {item.folded}{" "}
                                more sources
                              </button>
                            </Show>
                            <div class="article-meta">
                              <span class="ws" title={wireSourceName(row)}>
                                {wireSourceName(row)}
                              </span>
                              <span aria-hidden="true">·</span>
                              <span class="wr-place" title={place.title}>
                                {place.text}
                              </span>
                              <span aria-hidden="true">·</span>
                              <time title={timeTitle} aria-label={timeTitle}>
                                {archive
                                  ? `Published ${new Intl.DateTimeFormat("en-GB", { day: "numeric", month: "short", year: "numeric" }).format(timestamp)}`
                                  : `${observed ? "Seen " : ""}${displayWireTime(row, item.item.receivedAt)}`}
                              </time>
                              <span class="wr-source">
                                <SourceLink
                                  url={row.url}
                                  publisher={wireSourceName(row)}
                                  title={row.title}
                                  compact
                                />
                              </span>
                              <Show when={location}>
                                <button
                                  class="wr-globe"
                                  disabled={!globe().ready}
                                  onClick={() => {
                                    if (location) liveGlobe?.setView([location.lng, location.lat], 5);
                                  }}
                                  aria-label={`Show location of ${row.title || "article"} on globe`}
                                  title={`Show location of ${row.title || "article"} on globe`}
                                >
                                  ◎
                                </button>
                              </Show>
                            </div>
                            <Show when={prompts().length > 0 && activeScore(row) > 0}>
                              <span class="match-score">
                                {isApproxMatch(row) ? "≈" : "·"} {activeScore(row).toFixed(2)}
                              </span>
                            </Show>
                          </div>
                        );
                      })()}
                    </div>
                  );
                }}
              </For>
            </div>
          </Show>
        </div>
        <Show when={mobileTab() !== "wire"}>
          <div class="mobile-panel">
            <Show when={mobileTab() === "threads"}>
              <For each={topStories()}>
                {(story) => (
                  <button class="thread" onClick={() => focusTopStory(story.story)}>
                    <span class="cap">
                      {categoryLabel(story.category)} · {story.story.sourceCount} sources
                    </span>
                    <p class="ttl">{story.story.title}</p>
                    <div class="foot">
                      <span>{story.place}</span>
                      <span title="Strongest verified link">
                        strongest{" "}
                        {story.strongestVerified > 0 ? story.strongestVerified.toFixed(2) : "—"}
                      </span>
                    </div>
                  </button>
                )}
              </For>
            </Show>
            <Show when={mobileTab() === "near"}>
              <button class="chip" onClick={requestNearMe} disabled={nearMeState() === "loading"}>
                {nearMeState() === "loading" ? "Locating…" : "Use my location"}
              </button>
              <Show when={nearMeState() === "denied"}>
                <p class="cap">Location permission was not granted. Near me stays off.</p>
              </Show>
              <For each={nearMe()}>
                {(item) => (
                  <button class="thread" onClick={() => liveGlobe?.focusStoryId(item.storyId)}>
                    <b>{item.title}</b>
                    <span class="foot">
                      <span>{item.km.toFixed(0)} km away</span>
                      <span>open story →</span>
                    </span>
                  </button>
                )}
              </For>
            </Show>
            <Show when={mobileTab() === "alerts"}>
              <button class="chip" onClick={() => setAlertsOpen(true)}>
                Manage alerts
              </button>
              <Show when={alertList().length > 0} fallback={<p class="cap">No alerts yet.</p>}>
                <For each={alertList()}>
                  {(alert) => (
                    <div class="mobile-alert-row">
                      <b>{alert.prompt}</b>
                      <span class="cap">{alert.enabled ? "on" : "off"}</span>
                    </div>
                  )}
                </For>
              </Show>
            </Show>
          </div>
        </Show>
      </aside>

      <main class="stage">
        <div
          ref={mapContainer}
          class="map-host"
          role="region"
          aria-label="Live globe of located stories"
        />
        <div class="hud-corners" />
        <Show when={zoomBand().label !== "GLOBE"}>
          <div class="stage-crumbs cap">
            {focus()
              ? `${zoomBand().label} · ${compactPlaceName(focus()!.hud.story.place)}`
              : zoomBand().label}
          </div>
        </Show>
        <div class="tl">
          <Show when={focus()}>
            <button class="back" onClick={clearFocus}>
              ← GLOBAL VIEW <span class="desktop-only">(Esc)</span>
            </button>
          </Show>
          <span class="big">{focus() ? "Selected story" : "What’s happening now"}</span>
          <Show when={globe().match.active && globe().match.matched === 0}>
            <div class="no-matches glass">No stories match this filter · globe dimmed</div>
          </Show>
          <Show when={partOfStory()}>
            {(part) => (
              <div class="part-story glass">
                <span class="cap">● Part of story</span>
                <b>{part().title}</b>
                <span class="mono">
                  {part().precision} · centre {part().direction}
                </span>
              </div>
            )}
          </Show>
        </div>
        <div class="tr">
          <button
            class="ibtn wire-toggle"
            aria-label="Latest news"
            aria-expanded={wireOpen()}
            aria-controls="live-wire"
            title="Latest news"
            onClick={() => {
              if (!wireOpen() && window.matchMedia("(max-width: 780px)").matches) clearFocus();
              setWireOpen((open) => !open);
            }}
          >
            Latest news
          </button>
          <Show when={focus() && !sidePanelOpen()}>
            <button class="chip" onClick={() => setSidePanelOpen(true)}>
              Story details
            </button>
          </Show>
          <button
            class="chip"
            aria-expanded={layersOpen()}
            aria-controls="map-layers"
            aria-label="Layers and time"
            title="Layers and time"
            onClick={() => {
              setLayersOpen(!layersOpen());
              setStatusOpen(false);
              setFilterPanelOpen(false);
            }}
          >
            Layers &amp; time
          </button>
        </div>
        <Show when={layersOpen()}>
          <section
            id="map-layers"
            class="layers glass"
            role="region"
            aria-label="Layers and time"
          >
            <div class="disclosure-head">
              <h2>Layers &amp; time</h2>
              <button
                class="text-btn"
                aria-label="Close layers and time"
                onClick={() => setLayersOpen(false)}
              >
                Close ×
              </button>
            </div>
            <div class="zoom-rail">
              <For
                each={
                  [
                    ["GLOBE", 1.55],
                    ["REGION", 6],
                    ["CITY", 11],
                    ["STREET", 15],
                  ] as const
                }
              >
                {([label, zoom]) => (
                  <button
                    aria-current={zoomBand().label === label}
                    onClick={() => liveGlobe?.flyToBand(label, zoom)}
                  >
                    {label}
                  </button>
                )}
              </For>
              <span class="cap">{view().zoom.toFixed(1)}</span>
            </div>

            <div class="ln2">
              Relation lines
              <button
                class={`sw2 ${layerLines() ? "" : "off"}`}
                aria-pressed={layerLines()}
                aria-label="Toggle relation lines"
                onClick={() => {
                  const next = !layerLines();
                  setLayerLines(next);
                  liveGlobe?.setLinesVisible(next);
                }}
              />
            </div>
            <div class="ln2">Link strength floor</div>
            <div class="slider2" style={`--v:${Math.round(((layerFloor() - ARC_MIN_STRENGTH) / (0.95 - ARC_MIN_STRENGTH)) * 100)}%`}>
              <span>all</span>
              <input
                type="range"
                min={String(ARC_MIN_STRENGTH)}
                max="0.95"
                step="0.03"
                value={layerFloor()}
                aria-label="Link strength floor"
                onInput={(event) => {
                  const value = Number(event.currentTarget.value);
                  setLayerFloor(value);
                  liveGlobe?.setStrengthFloor(value);
                }}
              />
              <span>strong</span>
              <b>{layerFloor().toFixed(2)}</b>
            </div>
            <div class="ln2">
              Second-degree links
              <button
                class={`sw2 ${globe().secondDegree ? "" : "off"}`}
                aria-pressed={globe().secondDegree}
                aria-label="Toggle second-degree links"
                onClick={() => {
                  liveGlobe?.setSecondDegree(!globe().secondDegree);
                  syncHash();
                }}
              />
            </div>
            <div class="ln2">
              Location tethers
              <button
                class={`sw2 ${layerTethers() ? "" : "off"}`}
                aria-pressed={layerTethers()}
                aria-label="Toggle location tethers"
                onClick={() => {
                  const next = !layerTethers();
                  setLayerTethers(next);
                  liveGlobe?.setTethersVisible(next);
                }}
              />
            </div>
            <div class="ln2">
              Labels
              <button
                class={`sw2 ${layerLabels() ? "" : "off"}`}
                aria-pressed={layerLabels()}
                aria-label="Toggle labels"
                onClick={() => {
                  const next = !layerLabels();
                  setLayerLabels(next);
                  liveGlobe?.setLabelsVisible(next);
                }}
              />
            </div>
            <div class="ln2">
              Heat (cluster glow)
              <button
                class={`sw2 ${layerHeat() ? "" : "off"}`}
                aria-pressed={layerHeat()}
                aria-label="Toggle heat"
                onClick={() => {
                  const next = !layerHeat();
                  setLayerHeat(next);
                  liveGlobe?.setHeatVisible(next);
                }}
              />
            </div>
            <div class="ln2">
              Coastline when zoomed in
              <button
                class={`sw2 ${layerCoastline() ? "" : "off"}`}
                aria-pressed={layerCoastline()}
                aria-label="Toggle coastline"
                onClick={() => {
                  const next = !layerCoastline();
                  setLayerCoastline(next);
                  liveGlobe?.setCoastlineVisible(next);
                }}
              />
            </div>
            <div class="map-key">
              <div class="legend">
                <div class="row">
                  <span class="ln" style="--c:#ffc25c" />
                  Causal
                </div>
                <div class="row">
                  <span class="ln" style="--c:#ff6fd8" />
                  Reaction
                </div>
                <div class="row">
                  <span class="ln dash" style="--c:#5ef2ff" />
                  Thematic
                </div>
              </div>
              <div class="strength-key">
                <span>
                  <i style="border-top-width:1px;opacity:.5" />
                  loose
                </span>
                <span>
                  <i style="border-top-width:2px;opacity:.8" />
                  related
                </span>
                <span>
                  <i style="border-top-width:3px" />
                  strong
                </span>
              </div>
              <Show when={globe().scale}>
                {(scale) => (
                  <div class="scalebar mono" title="Map scale">
                    <i style={`width:${Math.round(scale().px)}px`} />
                    <span>{scale().km >= 1 ? `${scale().km} km` : `${scale().km * 1000} m`}</span>
                  </div>
                )}
              </Show>
            </div>
            <details class="history">
              <summary>History &amp; timeline</summary>
              <div class="timeline">
                <Show
                  when={focus()}
                  fallback={
                    <>
                      <div class="tlrow">
                        <span
                          class="cap"
                          style="width:78px"
                          title={
                            timeline().real
                              ? `${timeline().total.toLocaleString()} articles in the last 24 h (database)`
                              : (timeline().error ?? "History unavailable")
                          }
                        >
                          Last 24h
                        </span>
                        <div class="bars">
                          <For each={timeline().bars}>
                            {(height) => <i style={`height:${height}%`} />}
                          </For>
                          <span class="now" />
                        </div>
                        <button class="chip" title="Jump to the newest articles" onClick={goLive}>
                          ● Live
                        </button>
                      </div>
                      <div class="ticks">
                        <span>−24h</span>
                        <span>−18h</span>
                        <span>−12h</span>
                        <span>−6h</span>
                        <span>now</span>
                      </div>
                    </>
                  }
                >
                  <div class="tlrow">
                    <span class="cap" style="width:78px">
                      This thread
                    </span>
                    <div class="track">
                      <For each={focusTimeline()}>
                        {(event) => (
                          <button
                            class={`ev ${event.showLabel ? "" : "dotonly"}`}
                            style={`left:${event.left}%;--c:${event.color}`}
                            title={event.title}
                            aria-label={event.title}
                            onClick={() => liveGlobe?.focusStoryId(event.storyId)}
                          >
                            {event.showLabel ? event.label : ""}
                          </button>
                        )}
                      </For>
                    </div>
                  </div>
                  <div class="ticks">
                    <span title={focusTimeline()[0]?.title}>{threadStartLabel()}</span>
                    <span>linked stories at their last update</span>
                    <span>now</span>
                  </div>
                </Show>
              </div>
            </details>
            <details class="map-help">
              <summary>Map guidance</summary>
              <p>
                Bright rings mark newly mapped news. Select a point or headline for details. Use
                zoom and Reset to explore.
              </p>
              <p class="desktop-only">
                ↑ ↓ select articles · Esc clears focus · ⌘/Ctrl K opens search. Hover previews a
                story.
              </p>
              <p>
                On touch screens, drag the globe and pinch to zoom. Scroll the latest list to hold
                your reading position; Back to latest resumes.
              </p>
            </details>
          </section>
        </Show>
        <Show when={globe().storyCount === 0 && connection() === "online"}>
          <div class="stage-empty glass">
            <h3>
              {connection() === "online"
                ? "Placing stories on the globe…"
                : connectionStatus().title}
            </h3>
            <p>
              {connection() === "online"
                ? "Located stories appear here as they become available."
                : "Located stories appear here when the connection returns."}
            </p>
          </div>
        </Show>
        <div class="br">
          <button
            class="ibtn"
            title="Zoom in"
            aria-label="Zoom in"
            onClick={() => liveGlobe?.zoomIn()}
          >
            +
          </button>
          <button
            class="ibtn"
            title="Zoom out"
            aria-label="Zoom out"
            onClick={() => liveGlobe?.zoomOut()}
          >
            −
          </button>
          <button
            class="ibtn"
            title="Reset view"
            aria-label="Reset view"
            onClick={() => liveGlobe?.resetView()}
          >
            ◎
          </button>
        </div>
        <div class="edge-markers">
          <For each={globe().edgeMarkers}>
            {(marker) => (
              <button
                class="rim"
                title={`Rotate to ${marker.label}`}
                aria-label={`Rotate to ${marker.label}`}
                onClick={() => liveGlobe?.flyTo(marker.center, marker.zoom)}
              >
                {marker.count > 1 ? `+${marker.count} ` : "◂ "}
                <b>{marker.label}</b> ▸
              </button>
            )}
          </For>
        </div>
        <Show when={layerLines() && globe().linkCount > 0}>
          <div class="rel-legend glass" aria-label="Relationship legend">
            <span class="rel-legend-item">
              <i class="rel-swatch rel-swatch--causal" />
              Causal
            </span>
            <span class="rel-legend-item">
              <i class="rel-swatch rel-swatch--reaction" />
              Reaction
            </span>
            <span class="rel-legend-item">
              <i class="rel-swatch rel-swatch--thematic" />
              Thematic
            </span>
            <span class="rel-legend-item">
              <i class="rel-swatch rel-swatch--partial" />
              Partial
            </span>
            <span class="rel-legend-hint">Click any arc to describe</span>
          </div>
        </Show>
        <Show when={!selectedLink() && hoveredCluster()}>
          {(hover) => {
            const cardStyle = () => {
              const h = hover();
              const pad = 14;
              const vw = Math.max(320, h.viewportWidth || 960);
              const vh = Math.max(320, h.viewportHeight || 640);
              const width = Math.min(376, Math.max(264, vw - pad * 2));
              const offset = Math.max(18, h.cluster.radiusPx + 14);
              const fitsRight = h.screenX + offset + width + pad <= vw;
              const rawLeft = fitsRight ? h.screenX + offset : h.screenX - offset - width;
              const left = Math.max(pad, Math.min(vw - width - pad, rawLeft));
              const estHeight = Math.min(410, 118 + h.cluster.stories.length * 84);
              const rawTop = h.screenY - Math.min(72, estHeight * 0.25);
              const top = Math.max(60, Math.min(vh - estHeight - pad, rawTop));
              return `left:${Math.round(left)}px;top:${Math.round(top)}px;width:${Math.round(width)}px;--hc-c:${h.cluster.color}`;
            };
            return (
              <div
                class="globe-hover-card glass"
                style={cardStyle()}
                role="region"
                aria-label={`News around ${hover().cluster.label}`}
                onMouseEnter={() => {
                  hoverCardInside = true;
                  clearHoverCloseTimer();
                }}
                onMouseLeave={() => {
                  hoverCardInside = false;
                  clearHoverCloseTimer();
                  hoverCloseTimer = setTimeout(() => {
                    hoverCloseTimer = null;
                    if (!hoverCardInside) setHoveredCluster(null);
                  }, 180);
                }}
              >
                <div class="hc-head">
                  <div class="hc-place-row">
                    <span class="hc-dot" style={`background:${hover().cluster.color}`} />
                    <strong class="hc-place">{hover().cluster.label}</strong>
                    <span class="hc-count">
                      {hover().cluster.count}{" "}
                      {hover().cluster.count === 1 ? "story" : "stories"}
                    </span>
                  </div>
                  <Show when={hover().cluster.canSplitOnZoom}>
                    <button
                      class="hc-zoom-btn"
                      onClick={() => {
                        const target = hover().cluster;
                        dismissHoveredCluster();
                        liveGlobe?.zoomToCluster(target);
                      }}
                    >
                      Zoom in to separate ⊕
                    </button>
                  </Show>
                </div>
                <div class="hc-list">
                  <For each={hover().cluster.stories}>
                    {(entry) => {
                      const wireMatch = () => wireByStoryId().get(entry.story.id);
                      const articleHref = () => safeArticleURL(wireMatch()?.row.url ?? "");
                      const publisher = () =>
                        wireMatch() ? wireSourceName(wireMatch()!.row) : "";
                      const catHex = () => hexColor(entry.category);
                      const updatedSec = () =>
                        Number(entry.story.updatedAt || entry.story.firstSeen || 0);
                      return (
                        <div class="hc-item">
                          <div class="hc-item-meta">
                            <span class="hc-cat" style={`color:${catHex()}`}>
                              <i style={`background:${catHex()}`} />
                              {categoryLabel(entry.category)}
                            </span>
                            <span class="hc-meta-sep">·</span>
                            <span>{relativeTime(updatedSec(), now())}</span>
                            <span class="hc-meta-sep">·</span>
                            <span>
                              {Number(entry.story.sourceCount || 1)} {Number(entry.story.sourceCount || 1) === 1 ? "source" : "sources"}
                            </span>
                            <Show when={publisher()}>
                              <span class="hc-meta-sep">·</span>
                              <span class="hc-pub">{publisher()}</span>
                            </Show>
                          </div>
                          <div class="hc-item-body">
                            <button
                              class="hc-title-btn"
                              onClick={() => {
                                dismissHoveredCluster();
                                liveGlobe?.focusStoryId(entry.story.id);
                              }}
                              title="Open full story details & connections"
                            >
                              {entry.story.title || "Untitled story"}
                            </button>
                            <Show when={articleHref()}>
                              {(href) => (
                                <a
                                  class="hc-ext"
                                  href={href()}
                                  target="_blank"
                                  rel="noopener noreferrer"
                                  title="Read original article"
                                  aria-label={`Read original article: ${entry.story.title}`}
                                >
                                  ↗
                                </a>
                              )}
                            </Show>
                          </div>
                          <div class="hc-item-place">
                            {shortPlaceName(
                              entry.place ||
                                entry.story.locations[entry.story.primary]?.name ||
                                "Global",
                            )}
                          </div>
                        </div>
                      );
                    }}
                  </For>
                </div>
                <div class="hc-foot">
                  {hover().cluster.canSplitOnZoom
                    ? `Scroll to read all ${hover().cluster.count} · Zoom in to separate ${hover().cluster.distinctPlaces.length} areas`
                    : hover().cluster.count > 1
                      ? `Scroll to read all ${hover().cluster.count} stories · Click any headline for details`
                      : "Click headline for full brief & connected stories"}
                </div>
              </div>
            );
          }}
        </Show>
        <Show when={selectedLink()}>
          {(link) => {
            const ordered = () => linkOrder(link());
            const description = () => describeRelationship(link());
            const colorHex = () =>
              link().type === 0 ? "#ffc25c" : link().type === 1 ? "#ff6fd8" : "#5ef2ff";
            return (
              <div class="arc-popover glass" style={`--rel-c:${colorHex()}`}>
                <div class="arc-popover-head">
                  <div class="arc-badges">
                    <span class="arc-type-pill" style={`color:${colorHex()};border-color:${colorHex()}`}>
                      {typeName(link().type)}
                    </span>
                    <span class={`arc-tier-pill arc-tier-pill--${description().tier.id}`}>
                      {description().tier.label}
                    </span>
                    <span class="cap">{directionLabel(link())}</span>
                  </div>
                  <button
                    class="text-btn"
                    aria-label="Close link details"
                    onClick={() => setSelectedLink(null)}
                  >
                    ×
                  </button>
                </div>
                <div class="arc-endpoints">
                  <button
                    class="arc-story-btn"
                    onClick={() => liveGlobe?.focusStoryId(ordered().first.id)}
                    title="Focus this story on the globe"
                  >
                    <span class="arc-story-tag">Story A</span>
                    <strong>{ordered().first.title}</strong>
                    <Show when={ordered().first.place}>
                      <small>{ordered().first.place}</small>
                    </Show>
                  </button>
                  <div class="arc-connector">
                    <span class="arc-arrow" style={`color:${colorHex()}`}>
                      {ordered().arrow}
                    </span>
                    <span class="arc-headline">{description().headline}</span>
                  </div>
                  <button
                    class="arc-story-btn"
                    onClick={() => liveGlobe?.focusStoryId(ordered().second.id)}
                    title="Focus this story on the globe"
                  >
                    <span class="arc-story-tag">Story B</span>
                    <strong>{ordered().second.title}</strong>
                    <Show when={ordered().second.place}>
                      <small>{ordered().second.place}</small>
                    </Show>
                  </button>
                </div>
                <div class="arc-meter">
                  <div class="arc-meter-bar">
                    <span style={`width:${Math.max(8, Math.round(link().strength * 100))}%;background:${colorHex()}`} />
                  </div>
                  <div class="facts">
                    <span>
                      <b>{link().strength.toFixed(2)}</b> strength
                    </span>
                    <span>
                      <b>{Math.round(link().confidence * 100)}%</b> confidence
                    </span>
                    <span>
                      <b>{Math.round(link().distanceKm).toLocaleString()}</b> km
                    </span>
                    <Show when={link().unverified}>
                      <span class="unverified">unverified</span>
                    </Show>
                  </div>
                </div>
                <p class="brief">
                  {linkWhy()?.available && linkWhy()?.why
                    ? linkWhy()!.why
                    : description().summary}
                </p>
                <Show when={description().sharedTopics.length > 0}>
                  <div class="arc-topics">
                    <For each={description().sharedTopics}>
                      {(topic) => <span class="arc-topic-chip">{topic}</span>}
                    </For>
                  </div>
                </Show>
                <div class="arc-popover-foot">
                  <span class="agentk">
                    {linkWhy()?.available
                      ? `WHY · AI explanation${linkWhyCached() ? " · cached" : ""}`
                      : linkWhy()?.loading
                        ? "WHY · loading AI detail…"
                        : "RELATIONSHIP · live analysis"}
                  </span>
                  <button class="text-btn" onClick={() => void reportWrongLink(link())}>
                    {linkReported() ? "reported" : "report wrong link"}
                  </button>
                </div>
              </div>
            );
          }}
        </Show>
        <Show when={perfOverlay()}>
          <div class="perf-chip mono">
            FPS {globe().perf?.fps.toFixed(1) ?? "—"} · P95{" "}
            {globe().perf?.frameMs.p95.toFixed(1) ?? "—"} ms
            <br />
            LONG TASKS {globe().perf?.longTasks ?? 0} · JS/FRAME{" "}
            {globe().perf?.jsMs.mean.toFixed(2) ?? "—"} ms
            <br />
            FOCUS {globe().focusLatencyMs?.toFixed(1) ?? "—"} ms · INIT {globe().initCount ?? 0} ·
            PATCH {globe().patchCount ?? 0}
            <br />
            QUALITY {globe().quality} · DPR ≤ 2 · {globe().storyCount} stories
          </div>
        </Show>
        <Show when={globe().tileFailed}>
          <span class="tile-failed-chip">Basemap offline · live layers only</span>
        </Show>
        <TourCaption
          state={tourState()}
          onPause={pauseTour}
          onResume={resumeTour}
          onStop={stopTour}
        />
        <TourHandoffToast visible={tourHandoffVisible()} onDismiss={dismissTourHandoff} />
        <FollowTicker
          state={followState()}
          onCancel={() => followController.cancelFollow()}
          onFollowNext={() => followController.startFollow()}
        />
        <FirstRunHint
          visible={firstRunHintVisible()}
          focusOnOpen={firstRunHintReopened()}
          tourEligible={tourPreview().eligible}
          tourDisabledReason={tourPreview().reason}
          onStartTour={startTourFromHint}
          onDismiss={dismissFirstRunHint}
        />
        <span class="attrib mono">
          © OpenFreeMap · © OpenMapTiles · © OpenStreetMap contributors · GDELT
        </span>
      </main>

      <Show when={sidePanelOpen() && (focus() || selectedItem())}>
        <aside
          id="story-panel"
          class="side side-open"
          role="region"
          aria-label="Selected story details"
          tabindex="-1"
        >
          <div
            class="detail-grab"
            aria-hidden="true"
            onTouchStart={(event) => {
              sheetTouchStartY = event.touches[0]?.clientY ?? 0;
            }}
            onTouchEnd={(event) => {
              const direction = sheetSwipeDirection(
                sheetTouchStartY,
                event.changedTouches[0]?.clientY ?? sheetTouchStartY,
              );
              if (direction !== 0) moveStorySelection(direction);
            }}
          />
          <div class="side-panel-bar">
            <span class="cap">Selected {focus() ? "story" : "article"}</span>
            <div class="side-panel-actions">
              <Show when={focus()}>
                {(details) => {
                  const pinned = () => tourPins().includes(details().storyId);
                  const atLimit = () => !pinned() && activeTourPinCount() >= MAX_TOUR_PINS;
                  return (
                    <button
                      type="button"
                      class="chip tour-pin-btn"
                      aria-pressed={pinned()}
                      disabled={atLimit()}
                      title={
                        pinned()
                          ? "Pinned to tour — click to remove"
                          : atLimit()
                            ? `Tour pin limit reached (${MAX_TOUR_PINS} of ${MAX_TOUR_PINS}) — unpin a story or clear pins from the Tour menu`
                            : "Pin this story to appear first in the next tour"
                      }
                      onClick={() => toggleStoryTourPin(details().storyId)}
                    >
                      {pinned() ? "Pinned to tour" : "Pin to tour"}
                    </button>
                  );
                }}
              </Show>
              <button class="text-btn" aria-label="Close story details" onClick={clearFocus}>
                Close ×
              </button>
            </div>
          </div>
          <div class="detail-scroll">
            <Show
              when={focus()}
              fallback={
                <div class="sec">
                  <h1>{selectedItem()?.row.title || "Selected article"}</h1>
                  <FocusedSourceAction />
                  <a
                    class="text-btn activity-story-link"
                    href={processingHref(
                      selectedItem()?.row.storyId ?? null,
                      selectedItem()?.row.articleId ?? null,
                    )}
                    onClick={() =>
                      openProcessing(
                        selectedItem()?.row.storyId ?? null,
                        selectedItem()?.row.articleId ?? null,
                      )
                    }
                  >
                    How Dor processed this →
                  </a>
                  <Show when={selectedItem()?.row.storyId}>
                    {(storyId) => (
                      <a
                        class="text-btn activity-story-link"
                        href={evolutionHref(storyId())}
                        onClick={() => openEvolution(storyId())}
                      >
                        Story evolution →
                      </a>
                    )}
                  </Show>
                  <p class="scope-note">
                    {selectedItem() ? wirePlace(selectedItem()!.row).text : "Location pending"}.
                    Story details are not ready yet.
                  </p>
                </div>
              }
            >
              {(details) => (
                <>
                  <div class="sec">
                    <h1>
                      {focusedSource()?.exact
                        ? focusedSource()!.article.title
                        : storyText()?.title || details().story.title}
                    </h1>
                    <p class="scope-note">{details().hud.story.place}</p>
                    <FocusedSourceAction />
                    <a
                      class="text-btn activity-story-link"
                      href={processingHref(
                        details().story.id,
                        focusedSource()?.article.article_id ?? null,
                      )}
                      onClick={() =>
                        openProcessing(
                          details().story.id,
                          focusedSource()?.article.article_id ?? null,
                        )
                      }
                    >
                      How Dor processed this →
                    </a>
                    <a
                      class="text-btn activity-story-link"
                      href={evolutionHref(details().story.id)}
                      onClick={() => openEvolution(details().story.id)}
                    >
                      Story evolution →
                    </a>
                    <details class="story-times">
                      <summary>Story timestamps &amp; source count</summary>
                      <div class="facts">
                        <span>
                          first seen{" "}
                          <time
                            title={displayDateTime(Number(details().story.firstSeen) * 1000)}
                            aria-label={`First seen ${displayDateTime(Number(details().story.firstSeen) * 1000)}`}
                          >
                            <b>{relativeTime(Number(details().story.firstSeen), now())}</b>
                          </time>
                        </span>
                        <span>
                          <b>{details().hud.story.sources}</b> sources
                        </span>
                        <span>
                          updated{" "}
                          <time
                            title={displayDateTime(Number(details().story.updatedAt) * 1000)}
                            aria-label={`Updated ${displayDateTime(Number(details().story.updatedAt) * 1000)}`}
                          >
                            <b>{relativeTime(Number(details().story.updatedAt), now())}</b>
                          </time>
                        </span>
                      </div>
                    </details>
                  </div>

                  <Show when={storyText()?.available && storyText()?.brief}>
                    <div class="sec">
                      <span class="agentk">
                        {storyText()?.provenance === "source_snippet" ? "Source excerpt" : "Brief"}
                      </span>
                      <p class="brief">{storyText()!.brief}</p>
                    </div>
                  </Show>
                  <details class="provenance">
                    <summary>Places &amp; provenance</summary>
                    <Show when={view().zoom >= 8 && distanceRows().length > 0}>
                      <div class="sec distance-list">
                        <span class="cap">
                          Distances from{" "}
                          {focus() ? compactPlaceName(focus()!.live.place) : "the focused story"}
                        </span>
                        <For each={distanceRows().slice(0, 4)}>
                          {(link) => (
                            <span class="distance-row">
                              <b>{compactPlaceName(link.place)}</b>
                              <span class="mono">
                                {(link.distanceKm ?? 0) >= 1000
                                  ? `${Math.round(link.distanceKm ?? 0).toLocaleString("en-US")} km`
                                  : `${(link.distanceKm ?? 0).toFixed((link.distanceKm ?? 0) >= 10 ? 0 : 1)} km`}
                              </span>
                            </span>
                          )}
                        </For>
                      </div>
                    </Show>
                    <div class="sec">
                      <span class="cap" style={`color:${hexColor(details().story.category)}`}>
                        {categoryLabel(details().story.category)}
                        {storyDetails()?.story.category_backend === "rule"
                          ? " · approximate classification"
                          : ""}
                      </span>
                      <span class="cap">
                        Places
                        <Show when={storyDetails()?.story.place_degraded}>
                          <span class="approx"> · approx</span>
                        </Show>
                      </span>
                      <For each={places().slice(0, 8)}>
                        {(place) => (
                          <div class="place">
                            <span
                              class={place.key === primaryPlaceKey() ? "fill" : "ring"}
                              style={`--c:${hexColor(details().story.category)}`}
                            />
                            <span class="role">{roleLabel(place.role)}</span>
                            <span class="place-name" title={place.fullName}>
                              {place.name}
                            </span>
                            <span class="prec">
                              {precisionLabel(place.precision)}
                              {place.count > 1 ? ` ×${place.count}` : ""}
                            </span>
                          </div>
                        )}
                      </For>
                      <Show when={places().length > 8}>
                        <span class="cap">+{places().length - 8} more places</span>
                      </Show>
                      <Show when={partyCount() > 6}>
                        <span class="cap">Multi-region · {partyCount()} parties</span>
                      </Show>
                    </div>
                  </details>
                  <Show when={details().hud.links.length > 0}>
                    <div class="sec side-links side-links--prominent">
                      <div class="tierh">
                        <span class="cap">Connected stories</span>
                        <span class="cap">{details().hud.links.length} · click to describe</span>
                      </div>
                      <For each={linkTiers()}>
                        {(tier) => (
                          <>
                            <div class="tierh">
                              <span class="cap">{tier.label}</span>
                              <span class="cap">{tier.links.length}</span>
                            </div>
                            <For each={tier.links}>
                              {(link) => (
                                <button
                                  class="lk"
                                  style={`--c:${link.type === 0 ? "#ffc25c" : link.type === 1 ? "#ff6fd8" : "#5ef2ff"}`}
                                  onClick={() => {
                                    const info = liveGlobe?.linkInfo(link.index);
                                    if (info) openLink(info);
                                  }}
                                >
                                  <span class="k">
                                    {typeName(link.type)} · {relationshipStrengthTier(link.strength).short}{" "}
                                    {link.direction === 1
                                      ? "←"
                                      : link.direction === 0
                                        ? "→"
                                        : "↔"}{" "}
                                    {link.unverified ? "unverified · " : ""}
                                    {link.place}
                                  </span>
                                  <span class="sbar">
                                    {link.strength.toFixed(2)}
                                    <i style={`--v:${Math.round(link.strength * 100)}%`} />
                                  </span>
                                  <span class="t">{link.title}</span>
                                </button>
                              )}
                            </For>
                          </>
                        )}
                      </For>
                    </div>
                  </Show>
                  <details class="coverage">
                    <summary>Sources &amp; coverage</summary>
                    <div class="sec">
                      <SourceArticles />
                    </div>
                  </details>
                </>
              )}
            </Show>
          </div>
          <div class="detail-navigation">
            <button class="text-btn" onClick={() => moveStorySelection(-1)}>
              ← Previous story
            </button>
            <button class="text-btn" onClick={() => moveStorySelection(1)}>
              Next story →
            </button>
          </div>
        </aside>
      </Show>

      <Show when={alertsOpen()}>
        <div
          ref={alertsDialog}
          class="alerts-drawer glass"
          role="dialog"
          aria-modal="true"
          aria-labelledby="alerts-title"
          aria-describedby="alerts-desc"
          tabindex="-1"
          onKeyDown={onAlertsKeyDown}
        >
          <div class="alerts-head">
            <span class="cap" id="alerts-title">
              Alerts
            </span>
            <button class="text-btn" aria-label="Close alerts" onClick={() => setAlertsOpen(false)}>
              ×
            </button>
          </div>
          <p class="alerts-desc" id="alerts-desc">
            Prompt alerts fire when a matching story appears. Create, mute or backtest one here.
          </p>
          <div class="alert-form">
            <label class="filter-field">
              <span>Prompt</span>
              <input
                value={alertDraftPrompt()}
                placeholder="e.g. ports and shipping disruption"
                onInput={(event) => setAlertDraftPrompt(event.currentTarget.value)}
              />
            </label>
            <div class="filter-grid">
              <label class="filter-field">
                <span>Min sources</span>
                <input
                  type="number"
                  min="0"
                  value={alertDraftMinSources()}
                  onInput={(event) =>
                    setAlertDraftMinSources(Number(event.currentTarget.value) || 0)
                  }
                />
              </label>
              <label class="filter-field">
                <span>Region</span>
                <input
                  value={alertDraftRegion()}
                  placeholder="Any"
                  onInput={(event) => setAlertDraftRegion(event.currentTarget.value)}
                />
              </label>
            </div>
            <label class="alert-strict">
              <span>
                Strictness <b>{alertDraftStrictness().toFixed(2)}</b>
              </span>
              <input
                type="range"
                min="0.5"
                max="1"
                step="0.01"
                value={alertDraftStrictness()}
                onInput={(event) => setAlertDraftStrictness(Number(event.currentTarget.value))}
              />
            </label>
            <div class="alert-channels">
              <span class="cap">Channels</span>
              <For each={["inapp", "ntfy", "push"]}>
                {(channel) => (
                  <label>
                    <input
                      type="checkbox"
                      checked={alertDraftChannels().includes(channel)}
                      onChange={(event) => {
                        const channels = event.currentTarget.checked
                          ? [...alertDraftChannels(), channel]
                          : alertDraftChannels().filter((item) => item !== channel);
                        setAlertDraftChannels([...new Set(channels)]);
                      }}
                    />
                    {channelLabel(channel)}
                  </label>
                )}
              </For>
            </div>
            <div class="alert-actions">
              <button class="chip" onClick={() => void runBacktest()}>
                Backtest 24h
              </button>
              <button class="chip primary" onClick={() => void saveAlert()}>
                Save alert
              </button>
            </div>
            <Show when={backtest()}>
              {(result) => (
                <div class="backtest">
                  <span class="cap">
                    {result().available === false
                      ? result().error || "Backtest unavailable"
                      : `${result().would_fire} ${result().would_fire === 1 ? "story" : "stories"} would have fired`}
                    {result().approx ? " · approx" : ""}
                  </span>
                  <For each={result().stories.slice(0, 4)}>
                    {(story) => (
                      <button
                        class="backtest-row"
                        onClick={() => liveGlobe?.focusStoryId(story.story_id)}
                      >
                        {story.title}
                        <b>{story.score.toFixed(2)}</b>
                      </button>
                    )}
                  </For>
                </div>
              )}
            </Show>
          </div>
          <div class="alert-list">
            <Show when={alertList().length > 0} fallback={<span class="cap">No alerts yet</span>}>
              <For each={alertList()}>
                {(alert) => (
                  <div class="alert-item">
                    <div class="alert-title">
                      <b>{alert.prompt}</b>
                      <span class="cap">
                        {alert.channels.map(channelLabel).join(" · ")} · strict{" "}
                        {alert.strictness.toFixed(2)}
                      </span>
                    </div>
                    <div class="alert-item-actions">
                      <button
                        class={`sw2 ${alert.enabled ? "" : "off"}`}
                        aria-pressed={alert.enabled}
                        aria-label={`${alert.enabled ? "Disable" : "Enable"} alert`}
                        onClick={() => void toggleAlert(alert)}
                      />
                      <button class="text-btn" onClick={() => void loadAlertHits(alert.id)}>
                        hits
                      </button>
                      <button class="text-btn" onClick={() => void deleteAlert(alert)}>
                        delete
                      </button>
                    </div>
                    <Show when={alertHits()[alert.id]}>
                      <div class="alert-hits">
                        <For each={alertHits()[alert.id]}>
                          {(hit) => (
                            <button
                              onClick={() => liveGlobe?.focusStoryId(hit.story_id)}
                              title={`Alert fired ${displayDateTime(alertFiredMs(hit.fired_at))}`}
                            >
                              {hit.level === "escalated" ? "↑ " : ""}
                              {hit.title}
                              {approximateLabel(hit.approx)} ·{" "}
                              <time
                                aria-label={`Alert fired ${displayDateTime(alertFiredMs(hit.fired_at))}`}
                              >
                                {displayTime(alertFiredMs(hit.fired_at))}
                              </time>
                            </button>
                          )}
                        </For>
                      </div>
                    </Show>
                  </div>
                )}
              </For>
            </Show>
          </div>
          <Show when={ntfyAlerts().length > 0}>
            <div class="ntfy-block">
              <span class="cap">Phone alerts · ntfy</span>
              <p>
                Install the ntfy app on your phone and subscribe to each topic below (use the same
                ntfy server Dor is configured with). Enable “phone (ntfy)” on an alert to send it
                there.
              </p>
              <For each={ntfyAlerts()}>
                {(alert) => (
                  <div class="ntfy-row">
                    <code>{alert.ntfy_topic}</code>
                    <button
                      class="chip"
                      aria-label={`Copy ntfy topic ${alert.ntfy_topic}`}
                      onClick={() => void copyNtfyTopic(alert.ntfy_topic!)}
                    >
                      {ntfyCopied() === alert.ntfy_topic ? "Copied" : "Copy"}
                    </button>
                    <small>{alert.prompt}</small>
                    <span class="sr-only" role="status" aria-live="polite">
                      {ntfyCopied() === alert.ntfy_topic ? "Topic copied" : ""}
                    </span>
                  </div>
                )}
              </For>
            </div>
          </Show>
          <div class="push-row">
            <div>
              <span class="cap">Browser push</span>
              <p class="cap">
                {pushState().loading
                  ? "Checking…"
                  : pushState().available === true
                    ? "Enabled for this browser"
                    : pushState().reason || "Enable only on user action"}
              </p>
            </div>
            <button
              class="chip"
              disabled={pushState().loading || pushState().available === true}
              onClick={() => void enablePush()}
            >
              {pushState().available === true ? "Enabled" : "Enable push"}
            </button>
          </div>
        </div>
      </Show>
      <Show when={alertToasts().length > 0}>
        <div class="toast-stack">
          <For each={alertToasts()}>
            {(toast) => (
              <div class="alert-toast glass">
                <span class="cap">
                  {toast.level === "escalated" ? "Escalated" : "Alert"} · {toast.prompt}
                  {approximateLabel(toast.approx)}
                </span>
                <b>{toast.title}</b>
                <time
                  class="cap"
                  title={displayDateTime(toast.firedAt * 1000)}
                  aria-label={`Alert fired ${displayDateTime(toast.firedAt * 1000)}`}
                >
                  {displayTime(toast.firedAt * 1000)}
                </time>
                <div class="toast-actions">
                  <button
                    class="chip primary"
                    onClick={() => {
                      liveGlobe?.focusStoryId(toast.storyId);
                      dismissToast(toast);
                    }}
                  >
                    Open story
                  </button>
                  <button class="chip" onClick={() => void muteAlertStory(toast)}>
                    Mute this story
                  </button>
                  <button class="text-btn" onClick={() => dismissToast(toast)}>
                    dismiss
                  </button>
                </div>
              </div>
            )}
          </For>
        </div>
      </Show>
    </div>
  );
}
