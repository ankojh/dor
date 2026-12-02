import { regionFor } from "../globe/regions";
import { validCoordinates } from "../live/wire-location";

export const DEFAULT_TOUR_MAX_STOPS = 5;
export const MIN_TOUR_STOPS = 3;
export const TOUR_TAIL_CAP = 20;

/** Structural subset of LiveStory required for tour selection. */
export type TourCandidate = {
  readonly story: {
    readonly id: string;
    readonly title: string;
    readonly updatedAt?: number | bigint;
    readonly firstSeen?: number | bigint;
  };
  readonly lng: number;
  readonly lat: number;
  readonly place: string;
  readonly category: number;
  readonly degree: number;
};

export type TourStop = {
  readonly storyId: string;
  readonly title: string;
  readonly place: string;
  readonly category: number;
  readonly lng: number;
  readonly lat: number;
  readonly region: string;
  readonly degree: number;
  readonly pinned: boolean;
};

export type TourSelection = {
  readonly stops: readonly TourStop[];
  readonly eligible: boolean;
  /** Human-readable refusal reason when fewer than MIN_TOUR_STOPS are eligible. */
  readonly reason: string | null;
};

type IndexedCandidate = {
  readonly candidate: TourCandidate;
  readonly rankIndex: number;
  readonly region: string;
  readonly placeKey: string;
};

function normalizePlace(place: string): string {
  const normalized = place.trim().toLowerCase();
  if (!normalized || normalized === "unknown") return "";
  return normalized;
}

function recencyOf(candidate: TourCandidate): number {
  const updated = Number(candidate.story.updatedAt ?? 0);
  if (Number.isFinite(updated) && updated > 0) return updated;
  const firstSeen = Number(candidate.story.firstSeen ?? 0);
  return Number.isFinite(firstSeen) ? firstSeen : 0;
}

function toStop(item: IndexedCandidate, pinned: boolean): TourStop {
  return {
    storyId: item.candidate.story.id,
    title: item.candidate.story.title,
    place: item.candidate.place,
    category: item.candidate.category,
    lng: item.candidate.lng,
    lat: item.candidate.lat,
    region: item.region,
    degree: item.candidate.degree,
    pinned,
  };
}

function comparePreference(
  left: IndexedCandidate,
  right: IndexedCandidate,
  usedCategories: ReadonlySet<number>,
  usedRegions: ReadonlySet<string>,
  usedPlaces: ReadonlySet<string>,
): number {
  const leftNewCategory = usedCategories.has(left.candidate.category) ? 0 : 1;
  const rightNewCategory = usedCategories.has(right.candidate.category) ? 0 : 1;
  if (leftNewCategory !== rightNewCategory) return rightNewCategory - leftNewCategory;

  const leftNewRegion = usedRegions.has(left.region) ? 0 : 1;
  const rightNewRegion = usedRegions.has(right.region) ? 0 : 1;
  if (leftNewRegion !== rightNewRegion) return rightNewRegion - leftNewRegion;

  const leftNewPlace = left.placeKey !== "" && !usedPlaces.has(left.placeKey) ? 1 : 0;
  const rightNewPlace = right.placeKey !== "" && !usedPlaces.has(right.placeKey) ? 1 : 0;
  if (leftNewPlace !== rightNewPlace) return rightNewPlace - leftNewPlace;

  const leftLinked = left.candidate.degree > 0 ? 1 : 0;
  const rightLinked = right.candidate.degree > 0 ? 1 : 0;
  if (leftLinked !== rightLinked) return rightLinked - leftLinked;

  return left.rankIndex - right.rankIndex;
}

/**
 * Pick up to `max` located tour stops.
 *
 * 1. Pinned ids that are still present among located stories (ranked or tail)
 *    come first, in pin order.
 * 2. Remaining slots are filled greedily from `ranked` (`topStoryIds`) first,
 *    preferring an unused category, then an unused region or place, then a
 *    story with at least one link (`degree > 0`), breaking ties by rank order.
 * 3. Only if `ranked` cannot fill `max` stops, `fallbackPool` is ordered by
 *    `degree` descending then recency descending, capped at `TOUR_TAIL_CAP`
 *    (20), and used to fill any remaining slots.
 * 4. Fewer than 3 eligible located stories cannot start a tour and returns a
 *    reason.
 */
export function selectTourStops(
  ranked: readonly TourCandidate[],
  pinnedIds: readonly string[] = [],
  max = DEFAULT_TOUR_MAX_STOPS,
  fallbackPool: readonly TourCandidate[] = [],
): TourSelection {
  const limit = Math.max(0, Math.floor(max));
  const byId = new Map<string, IndexedCandidate>();
  const rankedPool: IndexedCandidate[] = [];
  const rawTail: TourCandidate[] = [];

  for (const candidate of ranked) {
    const id = candidate.story.id;
    if (!id || byId.has(id)) continue;
    if (!validCoordinates(candidate.lng, candidate.lat)) continue;
    const indexed: IndexedCandidate = {
      candidate,
      rankIndex: rankedPool.length,
      region: regionFor(candidate.lng, candidate.lat),
      placeKey: normalizePlace(candidate.place),
    };
    byId.set(id, indexed);
    rankedPool.push(indexed);
  }

  for (const candidate of fallbackPool) {
    const id = candidate.story.id;
    if (!id || byId.has(id)) continue;
    if (!validCoordinates(candidate.lng, candidate.lat)) continue;
    const indexed: IndexedCandidate = {
      candidate,
      rankIndex: rawTail.length,
      region: regionFor(candidate.lng, candidate.lat),
      placeKey: normalizePlace(candidate.place),
    };
    byId.set(id, indexed);
    rawTail.push(candidate);
  }

  const stops: TourStop[] = [];
  const chosenIds = new Set<string>();
  const usedCategories = new Set<number>();
  const usedRegions = new Set<string>();
  const usedPlaces = new Set<string>();

  const take = (item: IndexedCandidate, pinned: boolean): void => {
    chosenIds.add(item.candidate.story.id);
    usedCategories.add(item.candidate.category);
    usedRegions.add(item.region);
    if (item.placeKey) usedPlaces.add(item.placeKey);
    stops.push(toStop(item, pinned));
  };

  const fillFromPool = (pool: readonly IndexedCandidate[]): void => {
    while (stops.length < limit) {
      let best: IndexedCandidate | null = null;
      for (const item of pool) {
        if (chosenIds.has(item.candidate.story.id)) continue;
        if (
          best === null ||
          comparePreference(item, best, usedCategories, usedRegions, usedPlaces) < 0
        ) {
          best = item;
        }
      }
      if (best === null) break;
      take(best, false);
    }
  };

  for (const rawId of pinnedIds) {
    if (stops.length >= limit) break;
    const id = rawId.trim();
    if (!id || chosenIds.has(id)) continue;
    const match = byId.get(id);
    if (!match) continue;
    take(match, true);
  }

  fillFromPool(rankedPool);

  if (stops.length < limit && rawTail.length > 0) {
    const orderedTail: IndexedCandidate[] = rawTail
      .filter((candidate) => !chosenIds.has(candidate.story.id))
      .sort((left, right) => {
        if (right.degree !== left.degree) return right.degree - left.degree;
        return recencyOf(right) - recencyOf(left);
      })
      .slice(0, TOUR_TAIL_CAP)
      .map((candidate, index) => ({
        candidate,
        rankIndex: index,
        region: regionFor(candidate.lng, candidate.lat),
        placeKey: normalizePlace(candidate.place),
      }));
    fillFromPool(orderedTail);
  }

  if (stops.length < MIN_TOUR_STOPS) {
    const count = stops.length;
    const reason =
      count === 0
        ? `Need at least ${MIN_TOUR_STOPS} located stories to start the tour (none on the globe yet).`
        : `Need at least ${MIN_TOUR_STOPS} located stories to start the tour (only ${count} available).`;
    return { stops, eligible: false, reason };
  }

  return { stops, eligible: true, reason: null };
}
