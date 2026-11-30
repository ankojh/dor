import { categoryColor } from "./encoding";
import type { LiveStory } from "./live-data";
import { lngLatToMercator, mercatorToLngLat } from "./mercator";

export type StoryCluster = {
  /** Stable identifier for the cluster at the current zoom (anchored by top story ID). */
  id: string;
  /** True geographic centroid longitude/latitude of member stories. */
  lng: number;
  lat: number;
  count: number;
  /** Visual hexagon circumradius in CSS px, scaled by story count in the area. */
  radiusPx: number;
  /** Deterministic organic orientation angle in radians [0, π/3). */
  rotationRad: number;
  /** Closed 7-vertex GeoJSON ring ([lng, lat][]) for the inner core hexagon. */
  hexRing: [number, number][];
  /** Closed 7-vertex GeoJSON ring ([lng, lat][]) for the mid translucent veil. */
  midHexRing: [number, number][];
  /** Closed 7-vertex GeoJSON ring ([lng, lat][]) for the outer soft bloom. */
  outerHexRing: [number, number][];
  /** Dominant category across stories in the cluster. */
  category: number;
  /** CSS hex color for the dominant category. */
  color: string;
  /** Human-readable place summary (e.g. "San Francisco & San Jose" or "Tokyo"). */
  label: string;
  /** Distinct concise place names represented inside this cluster. */
  distinctPlaces: string[];
  /** True when member stories have distinct geographic locations that separate on zoom. */
  canSplitOnZoom: boolean;
  /** Suggested zoom level that cleanly separates this cluster's distinct locations. */
  splitZoom: number;
  /** Stories inside this cluster, sorted by prominence/recency (all readable on hover). */
  stories: LiveStory[];
};

const WORLD_TILE_PX = 512;
const DISTINCT_LOCATION_MERC = 0.00003; // ~1 km at mid-latitudes
const HEX_SYMMETRY_RAD = Math.PI / 3; // 60° rotational symmetry of a regular hexagon

function rgbToHex(rgb: readonly [number, number, number]): string {
  return `#${rgb.map((v) => v.toString(16).padStart(2, "0")).join("")}`;
}

/** Deterministic FNV-1a hash -> [0, 1) for stable organic hexagon rotation. */
function stableUnitHash(input: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < input.length; i++) {
    h ^= input.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return ((h >>> 0) % 10_000) / 10_000;
}

/** Compact city/locality name from a full admin place string. */
export function compactClusterPlace(place: string): string {
  const trimmed = place.trim();
  if (!trimmed) return "Global";
  const first = trimmed.split(",")[0]?.trim() || trimmed;
  return first.replace(/\s*\(general\)\s*/i, "").trim() || trimmed;
}

/**
 * Proximity merge radius (CSS px) as a function of zoom.
 * Stories within this screen-space distance group into one organic cluster centered
 * on their true centroid; zooming in smoothly shrinks the grouping distance so nearby
 * cities (e.g. San Francisco, Mountain View, San Jose) separate naturally.
 */
export function clusterMergeRadiusPx(zoom: number): number {
  const z = Math.max(0, zoom);
  if (z <= 3) return 42;
  if (z <= 9) {
    // 42 px at z=3 -> 24 px at z=9
    return 42 - ((z - 3) / 6) * 18;
  }
  if (z <= 14) {
    // 24 px at z=9 -> 14 px at z=14
    return 24 - ((z - 9) / 5) * 10;
  }
  return 14;
}

/**
 * Organic hexagon circumradius (CSS px) scaled by the number of news items in the area,
 * with a gentle trim at high zoom so city-level clusters stay crisp and uncluttered.
 */
export function clusterHexRadiusPx(count: number, zoom: number): number {
  const z = Math.max(0, zoom);
  const zoomScale = z <= 3 ? 1.0 : z <= 10 ? 1.0 - ((z - 3) / 7) * 0.24 : 0.76;
  const base = 11.5 + Math.min(26, Math.log2(Math.max(1, count)) * 4.4);
  return Math.max(10, Math.round(base * zoomScale * 10) / 10);
}

function summarizePlaces(stories: readonly LiveStory[]): {
  label: string;
  distinctPlaces: string[];
} {
  const counts = new Map<string, number>();
  for (const entry of stories) {
    const name = compactClusterPlace(
      entry.place || entry.story.locations[entry.story.primary]?.name || "",
    );
    counts.set(name, (counts.get(name) ?? 0) + 1);
  }
  const ordered = [...counts.entries()]
    .sort((a, b) => b[1] - a[1])
    .map(([name]) => name);

  if (ordered.length === 0) return { label: "Global", distinctPlaces: [] };
  if (ordered.length === 1) return { label: ordered[0]!, distinctPlaces: ordered };
  if (ordered.length === 2) {
    return { label: `${ordered[0]} & ${ordered[1]}`, distinctPlaces: ordered };
  }
  return {
    label: `${ordered[0]}, ${ordered[1]} +${ordered.length - 2} more`,
    distinctPlaces: ordered,
  };
}

function storySortScore(entry: LiveStory): number {
  const updated = Number(entry.story.updatedAt || entry.story.firstSeen || 0);
  const sources = Number(entry.story.sourceCount || 0);
  const heat = Number(entry.story.heat || 0);
  return updated + Math.min(1800, sources * 180) + heat * 600;
}

function buildRotatedHexRing(
  cx: number,
  cy: number,
  radiusMerc: number,
  rotationRad: number,
): [number, number][] {
  const clampedCy = Math.max(0.01, Math.min(0.99, cy));
  const [centerLng] = mercatorToLngLat(((cx % 1) + 1) % 1, clampedCy);
  const ring: [number, number][] = [];
  for (let i = 0; i <= 6; i++) {
    const angle = rotationRad + ((i % 6) * Math.PI) / 3;
    const vx = cx + radiusMerc * Math.cos(angle);
    const vy = Math.max(0.005, Math.min(0.995, clampedCy + radiusMerc * Math.sin(angle)));
    const [rawLng, lat] = mercatorToLngLat(((vx % 1) + 1) % 1, vy);
    let lng = rawLng;
    // Keep ring vertices continuous around centerLng across the antimeridian.
    if (lng - centerLng > 180) lng -= 360;
    else if (lng - centerLng < -180) lng += 360;
    ring.push([lng, lat]);
  }
  return ring;
}

type MutableCluster = {
  sumMercX: number;
  sumMercY: number;
  cx: number;
  cy: number;
  minMercX: number;
  maxMercX: number;
  minMercY: number;
  maxMercY: number;
  categories: Float32Array;
  stories: LiveStory[];
};

function wrappedMercDx(a: number, b: number): number {
  let dx = a - b;
  if (dx > 0.5) dx -= 1;
  else if (dx < -0.5) dx += 1;
  return dx;
}

/**
 * Group active stories organically around their true geographic centroids (not a
 * rigid tile lattice), producing softly layered, randomly-oriented hexagons whose
 * size reflects the number of news items in that area.
 * Uses a spatial hash grid for fast O(N) grouping so zooming stays silky at 60 fps.
 */
export function clusterStories(
  stories: readonly (LiveStory | undefined)[],
  zoom: number,
  filter?: (entry: LiveStory) => boolean,
): StoryCluster[] {
  const active: LiveStory[] = [];
  for (const entry of stories) {
    if (!entry) continue;
    if (!Number.isFinite(entry.lng) || !Number.isFinite(entry.lat)) continue;
    if (filter && !filter(entry)) continue;
    active.push(entry);
  }
  if (active.length === 0) return [];

  // Sort prominent/recent stories first so each cluster's anchor and hover list lead with top news.
  active.sort((a, b) => storySortScore(b) - storySortScore(a));

  const mergePx = clusterMergeRadiusPx(zoom);
  const worldPx = WORLD_TILE_PX * Math.pow(2, Math.max(0, zoom));
  const mergeMerc = Math.max(1e-6, mergePx / worldPx);
  const mergeMercSq = mergeMerc * mergeMerc;
  const bucketCols = Math.max(1, Math.round(1 / mergeMerc));

  const buckets = new Map<string, MutableCluster[]>();
  const clusters: MutableCluster[] = [];

  for (const entry of active) {
    const [mx, my] = lngLatToMercator(entry.lng, entry.lat);
    const bx = Math.floor(mx / mergeMerc);
    const by = Math.floor(my / mergeMerc);

    let best: MutableCluster | null = null;
    let bestDistSq = mergeMercSq;

    for (let dy = -1; dy <= 1; dy++) {
      for (let dx = -1; dx <= 1; dx++) {
        const nbx = (((bx + dx) % bucketCols) + bucketCols) % bucketCols;
        const nby = by + dy;
        const list = buckets.get(`${nbx}:${nby}`);
        if (!list) continue;
        for (const candidate of list) {
          const ddx = wrappedMercDx(mx, candidate.cx);
          const ddy = my - candidate.cy;
          const distSq = ddx * ddx + ddy * ddy;
          if (distSq <= bestDistSq) {
            bestDistSq = distSq;
            best = candidate;
          }
        }
      }
    }

    if (best) {
      const n = best.stories.length + 1;
      // Keep running centroid continuous across the antimeridian relative to current cx.
      const adjMx = best.cx + wrappedMercDx(mx, best.cx);
      best.sumMercX += adjMx;
      best.sumMercY += my;
      best.cx = ((best.sumMercX / n) % 1 + 1) % 1;
      best.cy = best.sumMercY / n;
      if (adjMx < best.minMercX) best.minMercX = adjMx;
      if (adjMx > best.maxMercX) best.maxMercX = adjMx;
      if (my < best.minMercY) best.minMercY = my;
      if (my > best.maxMercY) best.maxMercY = my;
      best.categories[entry.category] = (best.categories[entry.category] ?? 0) + 1;
      best.stories.push(entry);
    } else {
      const categories = new Float32Array(11);
      categories[entry.category] = 1;
      const created: MutableCluster = {
        sumMercX: mx,
        sumMercY: my,
        cx: mx,
        cy: my,
        minMercX: mx,
        maxMercX: mx,
        minMercY: my,
        maxMercY: my,
        categories,
        stories: [entry],
      };
      clusters.push(created);
      const key = `${((bx % bucketCols) + bucketCols) % bucketCols}:${by}`;
      const list = buckets.get(key);
      if (list) list.push(created);
      else buckets.set(key, [created]);
    }
  }

  return clusters.map((cell) => {
    const count = cell.stories.length;
    let dominant = cell.stories[0]!.category;
    let dominantCount = 0;
    for (let c = 0; c < cell.categories.length; c++) {
      const v = cell.categories[c] ?? 0;
      if (v > dominantCount) {
        dominantCount = v;
        dominant = c;
      }
    }

    const spanMerc = Math.hypot(cell.maxMercX - cell.minMercX, cell.maxMercY - cell.minMercY);
    const canSplitOnZoom = count > 1 && spanMerc > DISTINCT_LOCATION_MERC;

    let splitZoom = Math.min(14.5, zoom + 2.2);
    if (canSplitOnZoom) {
      // Zoom enough that member stories span > ~1.8× merge radius so they split cleanly.
      const neededWorldPx = (mergePx * 1.8) / Math.max(spanMerc, 1e-6);
      const computed = Math.log2(neededWorldPx / WORLD_TILE_PX);
      splitZoom = Math.max(zoom + 1.5, Math.min(14.5, computed));
    }

    const id = cell.stories[0]!.story.id;
    const radiusPx = clusterHexRadiusPx(count, zoom);
    const radiusMerc = Math.max(1e-6, radiusPx / worldPx);
    const rotationRad = stableUnitHash(id) * HEX_SYMMETRY_RAD;
    const clampedCy = Math.max(0.01, Math.min(0.99, cell.cy));
    const [lng, lat] = mercatorToLngLat(((cell.cx % 1) + 1) % 1, clampedCy);
    const { label, distinctPlaces } = summarizePlaces(cell.stories);

    return {
      id,
      lng,
      lat,
      count,
      radiusPx,
      rotationRad,
      hexRing: buildRotatedHexRing(cell.cx, clampedCy, radiusMerc * 0.88, rotationRad),
      midHexRing: buildRotatedHexRing(cell.cx, clampedCy, radiusMerc * 1.15, rotationRad),
      outerHexRing: buildRotatedHexRing(cell.cx, clampedCy, radiusMerc * 1.44, rotationRad),
      category: dominant,
      color: rgbToHex(categoryColor(dominant)),
      label,
      distinctPlaces,
      canSplitOnZoom,
      splitZoom,
      stories: cell.stories,
    };
  });
}
