/** Authoritative live state and GPU encoding. This module has no DOM dependency. */
import type { Delta, Link, Story, WireRow } from "../gen/dor/v1/dor_pb";
import {
  buildArcArrays,
  buildLiveGlobe,
  linkKey,
  storyLocation,
  threadRankScore,
  type LiveStory,
} from "../globe/live-data";
import { categoryColor, encodeArc } from "../globe/encoding";
import { lngLatToMercator, splitMercator } from "../globe/mercator";
import { RippleRingBuffer, type RippleSlotState } from "../globe/ripples";
import { mergeWireRow } from "../live/wire";
import { wireLocation } from "../live/wire-location";
import { WireArrivals } from "../live/wire-arrivals";
import type { AdjacencyArrays, FakeInit, StreamPatch } from "./fake/protocol";
import type {
  LinkPatch,
  MatchBytes,
  MatchSummary,
  StoryPatch,
  WireFilters,
  WorkerInit,
  WorkerPatch,
} from "./messages";

export const WIRE_LIMIT = 1000;
const PLACEMENT_WAIT_MS = 60_000;
/** Slot ids are uint16 throughout the GPU and focus protocol. Fail before wrapping. */
export const MAX_SLOTS = 65536;

import { growArray, type Numeric } from "../globe/arrays";
function capacityFor(current: number, required: number): number {
  if (required > MAX_SLOTS) throw new Error("globe slot capacity exceeded");
  return Math.min(MAX_SLOTS, Math.max(current, required, current * 2));
}
function emptyStream(now: number): StreamPatch {
  return {
    type: "stream",
    now,
    storyIndex: new Uint16Array(),
    sources: new Uint16Array(),
    heat: new Float32Array(),
    updatedAt: new Float32Array(),
    linkIndex: new Uint16Array(),
    strength: new Float32Array(),
    width: new Float32Array(),
    linkColor: new Uint8Array(),
    ripples: [],
  };
}
function rowKey(row: WireRow): string {
  return row.articleId || `${row.source}:${row.at}:${row.title}`;
}
function range(map: Map<number, number>): MatchBytes {
  return { indices: Uint16Array.from(map.keys()), dimmed: Uint8Array.from(map.values()) };
}

export class LiveState {
  since = 0;
  private excludedStories = new Set<string>();
  readonly epochMs: number;
  readonly stories = new Map<string, Story>();
  readonly links = new Map<string, Link>();
  private semanticStories = new Map<string, Story>();
  private removedStories = new Set<string>();
  private semanticRelations = new Map<string, NonNullable<WorkerPatch["relationChanges"]>[number]>();
  readonly wire = new Map<string, WireRow>();
  private readonly arrivals = new WireArrivals();
  private storySlots = new Map<string, number>();
  private linkSlots = new Map<string, number>();
  private freeStories: number[] = [];
  private freeLinks: number[] = [];
  private entries: LiveStory[] = [];
  private init!: FakeInit;
  private dirtyStories = new Set<number>();
  private dirtyGraphStories = new Set<number>();
  private storyOps = new Map<number, StoryPatch>();
  private linkOps = new Map<number, LinkPatch>();
  private dirtyWire = new Map<string, WireRow>();
  private alerts: WorkerPatch["alerts"] = [];
  private topology = false;
  private storyDims = new Map<number, number>();
  private linkDims = new Map<number, number>();
  private dimmedStories = new Set<number>();
  private dimmedLinks = new Set<number>();
  private pendingArrivals = new Map<string, { row: WireRow; receivedAt: number }>();
  private rippleUpdates = new Map<number, RippleSlotState>();
  private markerOwners = new Map<
    number,
    {
      lng: number;
      lat: number;
      articles: Map<string, WireRow>;
    }
  >();
  private readonly ripples = new RippleRingBuffer();
  private filters: WireFilters | null = null;
  private prompts: string[] = [];
  /** Positive story matches outlive display-ring eviction, bounded by live
   * stories × active prompts. Resync/expiry/prompt removal prune them. */
  private promptMatches = new Map<string, Set<string>>();
  private retainedMatches = new Map<string, Set<string>>();
  private pendingMatches = new Map<string, WireRow>();
  private filterKey = "";
  private promptKey = "";
  seq = 0;
  lastWireAt: number | null = null;
  lastArrivalAt: number | null = null;

  constructor(epochMs = Date.now()) {
    this.epochMs = epochMs;
  }

  snapshot(stories: Story[], links: Link[], recentWire: WireRow[], seq: number): WorkerInit {
    this.excludedStories = new Set(
      stories.filter((story) => Number(story.firstSeen) < this.since).map((story) => story.id),
    );
    stories = stories.filter((story) => !this.excludedStories.has(story.id));
    links = links.filter(
      (link) => !this.excludedStories.has(link.a) && !this.excludedStories.has(link.b),
    );
    const keptStories = new Set(stories.map((story) => story.id));
    recentWire =
      Date.now() < this.since * 1000
        ? []
        : recentWire.filter(
            (row) =>
              !this.excludedStories.has(row.storyId) &&
              (this.since <= 0 || keptStories.has(row.storyId) || Number(row.at) >= this.since),
          );
    this.stories.clear();
    this.links.clear();
    this.semanticStories.clear();
    this.removedStories.clear();
    this.semanticRelations.clear();
    this.wire.clear();
    this.dirtyStories.clear();
    this.dirtyGraphStories.clear();
    this.storyOps.clear();
    this.linkOps.clear();
    this.dirtyWire.clear();
    this.alerts = [];
    this.pendingArrivals.clear();
    this.rippleUpdates.clear();
    this.markerOwners.clear();
    this.ripples.clear();
    this.freeStories = [];
    this.freeLinks = [];
    this.dimmedStories.clear();
    this.dimmedLinks.clear();
    this.storyDims.clear();
    this.linkDims.clear();
    this.lastWireAt = null;
    this.promptMatches.clear();
    this.retainedMatches.clear();
    this.pendingMatches.clear();
    this.seq = seq;
    stories.forEach((story) => this.stories.set(story.id, story));
    links.forEach((link) => this.links.set(linkKey(link.a, link.b), link));
    const data = buildLiveGlobe(stories, links, this.epochMs);
    this.init = data.init;
    this.growStories(this.init.storyCapacity);
    this.growLinks(this.init.linkCapacity);
    this.init.now = Date.now();
    this.entries = data.stories;
    this.storySlots = data.storyById;
    this.linkSlots = data.linkByKey;
    for (const row of recentWire) {
      this.arrivals.accept(rowKey(row), Date.now(), true);
      this.remember(row);
    }
    this.dirtyWire.clear();
    this.topology = false;
    this.refreshMatches();
    // Copies are transferred; the worker keeps its authoritative typed arrays.
    return {
      type: "init",
      seq,
      init: structuredClone(this.init),
      summaries: structuredClone(this.entries),
      recentWire: [...this.wire.values()],
      relations: [...this.links.values()],
      storyMetadata: [...this.stories.values()],
      match: this.matchSummary(),
    };
  }

  setFilters(filters: WireFilters): boolean {
    const key = JSON.stringify({
      ...filters,
      categories: [...filters.categories].sort(),
      regions: [...filters.regions].sort(),
      sources: [...filters.sources].sort(),
      lang: [...filters.lang].sort(),
    });
    if (key === this.filterKey) return false;
    this.filters = filters;
    this.filterKey = key;
    if (this.init) this.refreshMatches();
    return true;
  }
  setPrompts(prompts: string[]): boolean {
    const key = JSON.stringify([...prompts].sort());
    if (key === this.promptKey) return false;
    this.prompts = [...prompts];
    this.promptKey = key;
    const active = new Set(prompts);
    for (const cache of [this.promptMatches, this.retainedMatches])
      for (const [id, matches] of cache) {
        for (const prompt of matches) if (!active.has(prompt)) matches.delete(prompt);
        if (!matches.size) cache.delete(id);
      }
    for (const row of this.wire.values())
      if (this.stories.has(row.storyId)) this.rememberMatches(row);
    if (this.init) this.refreshMatches();
    return true;
  }

  apply(delta: Delta): void {
    this.seq = Math.max(this.seq, Number(delta.seq));
    if (!this.init) return;
    switch (delta.body.case) {
      case "storyUpsert":
        this.upsertStory(delta.body.value);
        break;
      case "storyExpire":
        this.removeStory(delta.body.value);
        break;
      case "linkUpsert":
        this.upsertLink(delta.body.value);
        break;
      case "linkRemove":
        this.removeLink(linkKey(delta.body.value.a, delta.body.value.b));
        break;
      case "wire": {
        const next = delta.body.value;
        if (Date.now() < this.since * 1000 || this.excludedStories.has(next.storyId)) break;
        if (Number(next.at) < 0) {
          // Suppression tombstone: publish the removal to the UI without
          // counting it as a new arrival or spawning a globe ripple.
          this.remember(next);
          const key = rowKey(next);
          this.arrivals.accept(key, Date.now(), true);
          this.pendingArrivals.delete(key);
          this.removeMarkers((articles) => articles.has(key));
          break;
        }
        const now = Date.now();
        const key = rowKey(next);
        const arrived = this.arrivals.accept(key, now, false);
        // Advance the arrival clock only for a first-seen live receipt; a
        // metadata update, replay or known-history redelivery must not refresh
        // "arrival Ns ago".
        if (arrived) this.lastArrivalAt = now;
        const pending = this.pendingArrivals.get(key);
        const row = this.remember(pending ? mergeWireRow(pending.row, next) : next);
        if (arrived) this.pendingArrivals.set(key, { row, receivedAt: now });
        else if (pending) pending.row = row;
        // Later metadata can attach an article-only marker to its story for
        // expiry cleanup, without restarting its pulse or recent lifetime.
        for (const marker of this.markerOwners.values())
          if (marker.articles.has(key)) marker.articles.set(key, row);
        while (this.pendingArrivals.size > WIRE_LIMIT)
          this.pendingArrivals.delete(this.pendingArrivals.keys().next().value!);
        this.resolveArrivals(now);
        break;
      }
      case "alert":
        this.alerts.push(delta.body.value);
        if (this.alerts.length > 1000) this.alerts.shift();
        break;
    }
  }

  private removeMarkers(matches: (articles: Map<string, WireRow>) => boolean): void {
    for (const [slot, marker] of this.markerOwners)
      if (matches(marker.articles)) {
        // A merged cell is one marker. Clear it conservatively if any of its
        // articles is removed, rather than retaining suppressed geography.
        this.rippleUpdates.set(slot, this.ripples.remove(slot));
        this.markerOwners.delete(slot);
      }
  }

  private resolveArrivals(now: number): void {
    const nowSec = (now - this.epochMs) / 1000;
    for (const slot of this.ripples.expire(nowSec)) {
      this.rippleUpdates.set(slot.slot, slot);
      this.markerOwners.delete(slot.slot);
    }
    for (const [key, pending] of this.pendingArrivals) {
      if (now - pending.receivedAt >= PLACEMENT_WAIT_MS) {
        this.pendingArrivals.delete(key);
        continue;
      }
      const row = pending.row;
      const story = this.stories.get(row.storyId);
      const location = wireLocation(row) ?? (story ? storyLocation(story) : null);
      const index = this.storySlots.get(row.storyId);
      if (
        (index !== undefined && !this.storyMatches(this.entries[index]!)) ||
        !this.arrivalMatches(row, location)
      ) {
        this.pendingArrivals.delete(key);
        continue;
      }
      if (!location) continue;
      this.pendingArrivals.delete(key);
      for (const slot of this.ripples.spawn({
        ...location,
        category: Math.max(0, Math.min(10, row.category)),
        spawnAt: nowSec,
        storyIndex: this.storySlots.get(row.storyId) ?? -1,
      })) {
        let marker = this.markerOwners.get(slot.slot);
        if (!marker || marker.lng !== slot.lng || marker.lat !== slot.lat) {
          marker = { lng: slot.lng, lat: slot.lat, articles: new Map() };
          this.markerOwners.set(slot.slot, marker);
        }
        marker.articles.set(key, row);
        // Ownership, like placement and display, is bounded even in a burst
        // concentrated in a single cell. Clear rather than forget an owner.
        if (marker.articles.size > WIRE_LIMIT) {
          this.rippleUpdates.set(slot.slot, this.ripples.remove(slot.slot));
          this.markerOwners.delete(slot.slot);
        } else this.rippleUpdates.set(slot.slot, slot);
      }
    }
  }

  private remember(row: WireRow): WireRow {
    const key = rowKey(row);
    // A negative timestamp is a forward-only suppression tombstone. Keep it
    // out of the live wire and match caches, but publish it through dirtyWire
    // so the UI can remove the row it may already show.
    if (Number(row.at) < 0) {
      this.wire.delete(key);
      this.pendingMatches.delete(key);
      this.retainedMatches.delete(row.storyId);
      this.dirtyWire.set(key, row);
      while (this.dirtyWire.size > WIRE_LIMIT)
        this.dirtyWire.delete(this.dirtyWire.keys().next().value!);
      return row;
    }
    const old = this.wire.get(key);
    const merged = old ? mergeWireRow(old, row) : row;
    this.wire.set(key, merged);
    this.rememberMatches(merged);
    this.dirtyWire.set(key, merged);
    while (this.wire.size > WIRE_LIMIT) {
      const key = this.wire.keys().next().value!;
      const evicted = this.wire.get(key)!;
      if (this.stories.has(evicted.storyId))
        for (const prompt of this.prompts)
          if ((evicted.promptScores[prompt] ?? 0) >= 0.5) {
            let retained = this.retainedMatches.get(evicted.storyId);
            if (!retained) {
              retained = new Set();
              this.retainedMatches.set(evicted.storyId, retained);
            }
            retained.add(prompt);
          }
      this.wire.delete(key);
    }
    while (this.dirtyWire.size > WIRE_LIMIT)
      this.dirtyWire.delete(this.dirtyWire.keys().next().value!);
    this.lastWireAt = Math.max(this.lastWireAt ?? 0, Number(row.at));
    return merged;
  }

  private rememberMatches(row: WireRow): void {
    if (!this.stories.has(row.storyId)) {
      if (row.storyId) {
        this.pendingMatches.set(rowKey(row), row);
        while (this.pendingMatches.size > WIRE_LIMIT)
          this.pendingMatches.delete(this.pendingMatches.keys().next().value!);
      }
      return;
    }
    // A pending row can outlive the display ring while waiting for its story.
    // Promote it before consuming it so its positive evidence is retained.
    if (!this.wire.has(rowKey(row)))
      for (const prompt of this.prompts)
        if ((row.promptScores[prompt] ?? 0) >= 0.5) {
          let retained = this.retainedMatches.get(row.storyId);
          if (!retained) {
            retained = new Set();
            this.retainedMatches.set(row.storyId, retained);
          }
          retained.add(prompt);
        }
    // In-ring corrections can retract their contribution. Evicted positives
    // retain one aggregate bit per live story/prompt until expiry or reset.
    const rows = [...this.wire.values()].filter((candidate) => candidate.storyId === row.storyId);
    const matches = new Set<string>();
    for (const prompt of this.prompts)
      if (
        this.retainedMatches.get(row.storyId)?.has(prompt) ||
        rows.some((candidate) => (candidate.promptScores[prompt] ?? 0) >= 0.5)
      )
        matches.add(prompt);
    if (matches.size) this.promptMatches.set(row.storyId, matches);
    else this.promptMatches.delete(row.storyId);
  }

  private upsertStory(story: Story): void {
    if (Number(story.firstSeen) < this.since) {
      this.excludedStories.add(story.id);
      this.removeStory(story.id);
      return;
    }
    const wasKnown = this.stories.has(story.id);
    this.stories.set(story.id, story);
    this.semanticStories.set(story.id, story);
    this.removedStories.delete(story.id);
    if (!wasKnown)
      for (const [key, row] of this.pendingMatches)
        if (row.storyId === story.id) {
          this.rememberMatches(row);
          this.pendingMatches.delete(key);
        }
    const location = storyLocation(story);
    if (!location) {
      this.removeStorySlot(story.id);
      return;
    }
    let index = this.storySlots.get(story.id);
    if (index === undefined) {
      index = this.freeStories.pop() ?? this.init.storyCount++;
      if (index >= this.init.storyCapacity) this.growStories(index + 1);
      this.storySlots.set(story.id, index);
      this.topology = true;
    }
    const old = this.entries[index];
    const category = Math.max(0, Math.min(10, story.category));
    const color = [...categoryColor(category), 255] as LiveStory["color"];
    const entry: LiveStory = {
      index,
      lng: location.lng,
      lat: location.lat,
      place: location.place,
      category,
      color,
      story: {
        id: story.id,
        title: story.title,
        category: story.category,
        primary: story.primary,
        sourceCount: story.sourceCount,
        heat: story.heat,
        firstSeen: story.firstSeen,
        updatedAt: story.updatedAt,
        hazard: story.hazard,
        magnitude: story.magnitude,
        locations: story.locations.map(({ name, lat, lon, role, precision, placeId }) => ({
          name,
          lat,
          lon,
          role,
          precision,
          placeId,
        })),
      },
      parties: story.locations
        .filter((place) => place.role === 2)
        .slice(0, 6)
        .map((place) => ({ lng: place.lon, lat: place.lat, label: place.name })),
      partyTotal: story.locations.filter((place) => place.role === 2).length,
      degree: old?.degree ?? 0,
      strongestLink: old?.strongestLink ?? 0,
      strongestVerified: old?.strongestVerified ?? 0,
    };
    this.entries[index] = entry;
    const [x, y] = lngLatToMercator(entry.lng, entry.lat);
    const [hx, lx] = splitMercator(x);
    const [hy, ly] = splitMercator(y);
    const mercHi = new Float32Array([hx, hy]);
    const mercLo = new Float32Array([lx, ly]);
    const op: StoryPatch = {
      op: "add",
      reset: !old || this.storyOps.get(index)?.reset === true,
      index,
      lng: entry.lng,
      lat: entry.lat,
      category,
      sources: story.sourceCount,
      heat: story.heat,
      updatedAt: (Number(story.updatedAt) * 1000 - this.epochMs) / 1000,
      title: story.title,
      place: entry.place,
      color,
      summary: entry,
      mercHi,
      mercLo,
    };
    this.dirtyStories.add(index);
    if (
      !old ||
      old.lng !== entry.lng ||
      old.lat !== entry.lat ||
      old.category !== entry.category ||
      old.story.title !== entry.story.title ||
      JSON.stringify(old.story.locations) !== JSON.stringify(entry.story.locations)
    )
      this.storyOps.set(index, op);
    else if (this.storyOps.has(index)) {
      const previous = this.storyOps.get(index)!;
      this.storyOps.set(index, { ...op, reset: previous.reset });
    }
    const s = this.init.stories;
    s.lng[index] = entry.lng;
    s.lat[index] = entry.lat;
    s.mercHi.set(mercHi, index * 2);
    s.mercLo.set(mercLo, index * 2);
    s.category[index] = category;
    s.sources[index] = story.sourceCount;
    s.heat[index] = story.heat;
    s.updatedAt[index] = op.updatedAt;
    s.color.set(color, index * 4);
    s.title[index] = story.title;
    s.place[index] = entry.place;
    // Re-encode only incident arcs when a canonical position changed.
    if (!old || old.lng !== entry.lng || old.lat !== entry.lat) {
      for (const link of this.links.values())
        if (link.a === story.id || link.b === story.id) this.upsertLink(link, true);
    }
    this.resolveArrivals(Date.now());
  }

  private removeStory(id: string): void {
    // Only announce removal of a story the page could have seen; a story
    // excluded by the start-fresh cutoff was never sent.
    if (this.stories.delete(id)) this.removedStories.add(id);
    this.semanticStories.delete(id);
    for (const [key, link] of this.links) if (link.a === id || link.b === id) this.removeLink(key);
    this.promptMatches.delete(id);
    this.retainedMatches.delete(id);
    for (const [key, pending] of this.pendingArrivals)
      if (pending.row.storyId === id) this.pendingArrivals.delete(key);
    this.removeMarkers((articles) => [...articles.values()].some((row) => row.storyId === id));
    for (const [key, row] of this.pendingMatches)
      if (row.storyId === id) this.pendingMatches.delete(key);
    this.removeStorySlot(id);
  }
  private removeStorySlot(id: string): void {
    this.removeMarkers((articles) => [...articles.values()].some((row) => row.storyId === id));
    const index = this.storySlots.get(id);
    if (index === undefined) return;
    // A metadata correction may have reassigned an owner since spawn. Never
    // leave a marker sampling this slot after it is freed/reused.
    for (const slot of this.ripples.snapshot())
      if (slot.storyIndex === index) {
        this.rippleUpdates.set(slot.slot, this.ripples.remove(slot.slot));
        this.markerOwners.delete(slot.slot);
      }
    for (const [key, link] of this.links) if (link.a === id || link.b === id) this.removeLinkSlot(key);
    const old = this.entries[index]!;
    this.storyOps.set(index, {
      op: "remove",
      index,
      lng: old.lng,
      lat: old.lat,
      category: old.category,
      sources: 0,
      heat: 0,
      updatedAt: 0,
      title: "",
      place: "",
      color: [0, 0, 0, 0],
    });
    this.storySlots.delete(id);
    this.dirtyStories.delete(index);
    delete this.entries[index];
    this.freeStories.push(index);
    this.dimmedStories.delete(index);
    this.storyDims.set(index, 0);
    this.topology = true;
  }
  private upsertLink(link: Link, moved = false): void {
    const key = linkKey(link.a, link.b);
    this.links.set(key, link);
    if (!moved) this.semanticRelations.set(key, { op: "upsert", a: link.a, b: link.b, relation: link });
    const a = this.storySlots.get(link.a),
      b = this.storySlots.get(link.b);
    if (a === undefined || b === undefined || a === b) return;
    let index = this.linkSlots.get(key);
    const isNew = index === undefined;
    if (index === undefined) {
      index = this.freeLinks.pop() ?? this.init.linkCount++;
      if (index >= this.init.linkCapacity) this.growLinks(index + 1);
      this.linkSlots.set(key, index);
      this.topology = true;
    }
    const previous = this.linkOps.get(index);
    const l = this.init.links;
    if (!isNew) {
      this.dirtyGraphStories.add(l.a[index]!);
      this.dirtyGraphStories.add(l.b[index]!);
    }
    this.dirtyGraphStories.add(a);
    this.dirtyGraphStories.add(b);
    const geometryChanged =
      isNew || moved || l.a[index] !== a || l.b[index] !== b || l.type[index] !== link.type;
    const arcs = geometryChanged
      ? buildArcArrays([this.entries[a]!, this.entries[b]!], [0], [1], [link.type])
      : previous?.arcs;
    arcs?.link.fill(index);
    const distanceKm = arcs ? arcs.length[0]! / 1000 : (l.distanceKm?.[index] ?? 0);
    this.linkOps.set(index, {
      op: "add",
      relation: link,
      reset: isNew || previous?.reset === true,
      index,
      a,
      b,
      type: link.type,
      strength: link.strength,
      arcs,
      direction: link.dir,
      confidence: link.confidence,
      distanceKm,
      unverified: link.unverified,
    });
    l.a[index] = a;
    l.b[index] = b;
    l.type[index] = link.type;
    l.strength[index] = link.strength;
    l.width[index] = encodeArc(link.type, link.strength).widthPx;
    if (l.direction) l.direction[index] = link.dir;
    if (l.confidence) l.confidence[index] = link.confidence;
    if (l.distanceKm) l.distanceKm[index] = distanceKm;
    if (l.unverified) l.unverified[index] = link.unverified ? 1 : 0;
  }
  private removeLink(key: string): void {
    const relation = this.links.get(key);
    if (relation) this.semanticRelations.set(key, { op: "remove", a: relation.a, b: relation.b });
    this.links.delete(key);
    this.removeLinkSlot(key);
  }
  private removeLinkSlot(key: string): void {
    const index = this.linkSlots.get(key);
    if (index === undefined) return;
    const l = this.init.links;
    this.dirtyGraphStories.add(l.a[index]!);
    this.dirtyGraphStories.add(l.b[index]!);
    this.linkOps.set(index, {
      op: "remove",
      index,
      a: l.a[index]!,
      b: l.b[index]!,
      type: l.type[index]!,
      strength: 0,
    });
    this.linkSlots.delete(key);
    this.freeLinks.push(index);
    l.strength[index] = 0;
    this.dimmedLinks.delete(index);
    this.linkDims.set(index, 0);
    this.topology = true;
  }
  private growStories(required: number): void {
    const capacity =
      required > this.init.storyCapacity
        ? capacityFor(this.init.storyCapacity, required)
        : this.init.storyCapacity;
    this.init.storyCapacity = capacity;
    const s = this.init.stories;
    for (const key of Object.keys(s) as Array<keyof typeof s>) {
      const value = s[key];
      const stride = ["mercHi", "mercLo"].includes(key)
        ? 2
        : key === "color"
          ? 4
          : key.startsWith("party") && key !== "partyCount"
            ? 6
            : 1;
      if (ArrayBuffer.isView(value))
        (s as unknown as Record<string, Numeric>)[key] = growArray(value, capacity * stride);
    }
  }
  private growLinks(required: number): void {
    const capacity =
      required > this.init.linkCapacity
        ? capacityFor(this.init.linkCapacity, required)
        : this.init.linkCapacity;
    this.init.linkCapacity = capacity;
    const l = this.init.links;
    for (const key of Object.keys(l) as Array<keyof typeof l>) {
      const value = l[key];
      if (value)
        (l as unknown as Record<string, Numeric>)[key] = growArray(
          value,
          capacity * (key === "color" ? 4 : 1),
        );
    }
  }
  private adjacency(): AdjacencyArrays {
    const counts = new Uint32Array(this.init.storyCapacity + 1);
    for (const index of this.linkSlots.values()) {
      counts[this.init.links.a[index]!]!++;
      counts[this.init.links.b[index]!]!++;
    }
    const adjStart = new Uint32Array(counts.length);
    for (let i = 0; i < counts.length - 1; i++) adjStart[i + 1] = adjStart[i]! + counts[i]!;
    const adjList = new Uint16Array(adjStart[adjStart.length - 1]!);
    const adjLink = new Uint16Array(adjList.length);
    const cursor = adjStart.slice();
    for (const index of this.linkSlots.values()) {
      const a = this.init.links.a[index]!,
        b = this.init.links.b[index]!;
      const x = cursor[a]!,
        y = cursor[b]!;
      adjList[x] = b;
      adjLink[x] = index;
      adjList[y] = a;
      adjLink[y] = index;
      cursor[a] = x + 1;
      cursor[b] = y + 1;
    }
    for (const entry of this.entries)
      if (entry) {
        entry.degree = counts[entry.index]!;
        entry.strongestLink = 0;
        entry.strongestVerified = 0;
      }
    for (const index of this.linkSlots.values())
      for (const i of [this.init.links.a[index]!, this.init.links.b[index]!]) {
        const entry = this.entries[i]!;
        const strength = this.init.links.strength[index]!;
        entry.strongestLink = Math.max(entry.strongestLink, strength);
        if (!this.init.links.unverified?.[index]) {
          entry.strongestVerified = Math.max(entry.strongestVerified, strength);
        }
      }
    this.init.adjacency = { adjStart, adjList, adjLink };
    return this.init.adjacency;
  }
  private refreshGraphStats(): void {
    for (const i of this.dirtyGraphStories) {
      const entry = this.entries[i];
      if (entry) {
        entry.degree = 0;
        entry.strongestLink = 0;
        entry.strongestVerified = 0;
        this.dirtyStories.add(i);
      }
    }
    for (const index of this.linkSlots.values())
      for (const i of [this.init.links.a[index]!, this.init.links.b[index]!]) {
        if (!this.dirtyGraphStories.has(i)) continue;
        const entry = this.entries[i];
        if (entry) {
          entry.degree++;
          const strength = this.init.links.strength[index]!;
          entry.strongestLink = Math.max(entry.strongestLink, strength);
          if (!this.init.links.unverified?.[index]) {
            entry.strongestVerified = Math.max(entry.strongestVerified, strength);
          }
        }
      }
  }

  private matchSummary(): MatchSummary {
    const f = this.filters;
    const active =
      this.prompts.length > 0 ||
      (!!f &&
        (f.categories.length > 0 || f.regions.length > 0 || f.minSources > 0 || f.radiusKm > 0));
    let matched = 0;
    let total = 0;
    for (const entry of this.entries) {
      if (!entry) continue;
      total++;
      if (!this.dimmedStories.has(entry.index)) matched++;
    }
    return { active, matched, total };
  }

  private refreshMatches(): void {
    for (const entry of this.entries) {
      if (!entry) continue;
      const match = this.storyMatches(entry);
      const dim = match ? 0 : 1;
      if (this.dimmedStories.has(entry.index) !== Boolean(dim)) {
        this.storyDims.set(entry.index, dim);
        if (dim) this.dimmedStories.add(entry.index);
        else this.dimmedStories.delete(entry.index);
      }
    }
    for (const index of this.linkSlots.values()) {
      const dim =
        this.dimmedStories.has(this.init.links.a[index]!) ||
        this.dimmedStories.has(this.init.links.b[index]!);
      if (this.dimmedLinks.has(index) !== dim) {
        this.linkDims.set(index, dim ? 1 : 0);
        if (dim) this.dimmedLinks.add(index);
        else this.dimmedLinks.delete(index);
      }
    }
    // Article-only/mixed cells cannot read story match bytes. Re-encode their
    // safe sentinel on filter/metadata changes, keeping the original clock.
    for (const slot of this.ripples.active((Date.now() - this.epochMs) / 1000))
      if (slot.storyIndex < 0) this.rippleUpdates.set(slot.slot, { ...slot });
  }

  private storyMatches(entry: LiveStory): boolean {
    const f = this.filters;
    const story = entry.story;
    let match =
      (!this.prompts.length || Boolean(this.promptMatches.get(story.id)?.size)) &&
      (!f ||
        ((!f.categories.length || f.categories.includes(story.category)) &&
          story.sourceCount >= f.minSources));
    if (match && f?.regions.length)
      match = f.regions.some((region) =>
        story.locations.some((p) => p.name.toLowerCase().includes(region.toLowerCase())),
      );
    if (match && f && f.radiusKm > 0) {
      const rad = Math.PI / 180;
      const dlat = (entry.lat - f.lat) * rad,
        dlon = (entry.lng - f.lon) * rad;
      const a =
        Math.sin(dlat / 2) ** 2 +
        Math.cos(entry.lat * rad) * Math.cos(f.lat * rad) * Math.sin(dlon / 2) ** 2;
      match = 2 * 6371 * Math.asin(Math.min(1, Math.sqrt(a))) <= f.radiusKm;
    }
    return match;
  }

  private markerMatches(slot: RippleSlotState): boolean {
    const marker = this.markerOwners.get(slot.slot);
    if (!marker) return false;
    return [...marker.articles.values()].some((row) => this.arrivalMatches(row, slot));
  }

  private arrivalMatches(row: WireRow, location: { lat: number; lng: number } | null): boolean {
    const f = this.filters;
    if (location && f && f.radiusKm > 0) {
      const rad = Math.PI / 180;
      const a =
        Math.sin(((location.lat - f.lat) * rad) / 2) ** 2 +
        Math.cos(location.lat * rad) *
          Math.cos(f.lat * rad) *
          Math.sin(((location.lng - f.lon) * rad) / 2) ** 2;
      if (2 * 6371 * Math.asin(Math.min(1, Math.sqrt(a))) > f.radiusKm) return false;
    }
    const story = this.stories.get(row.storyId);
    if (
      this.prompts.length &&
      !this.prompts.some(
        (prompt) =>
          (row.promptScores[prompt] ?? 0) >= 0.5 ||
          this.promptMatches.get(row.storyId)?.has(prompt),
      )
    )
      return false;
    if (f?.categories.length && !f.categories.includes(row.category)) return false;
    if (f && (story?.sourceCount ?? 1) < f.minSources) return false;
    if (f?.regions.length) {
      const places = [row.place, row.country, ...(story?.locations.map((p) => p.name) ?? [])];
      if (
        !f.regions.some((region) =>
          places.some((place) => place.toLowerCase().includes(region.toLowerCase())),
        )
      )
        return false;
    }
    return true;
  }

  flush(now = Date.now()): WorkerPatch | null {
    if (!this.init) return null;
    this.resolveArrivals(now);
    if (
      !this.storyOps.size &&
      !this.dirtyStories.size &&
      !this.linkOps.size &&
      !this.dirtyWire.size &&
      !this.storyDims.size &&
      !this.linkDims.size &&
      !this.alerts.length &&
      !this.rippleUpdates.size
      && !this.semanticStories.size && !this.removedStories.size && !this.semanticRelations.size
    )
      return null;
    this.refreshMatches();
    const match = this.matchSummary();
    const adjacency = this.topology ? this.adjacency() : undefined;
    this.refreshGraphStats();
    const top = this.entries
      .filter(Boolean)
      .sort((a, b) => threadRankScore(b) - threadRankScore(a))
      .slice(0, 300);
    const stream = emptyStream(now);
    const changed = [...this.dirtyStories];
    stream.storyIndex = Uint16Array.from(changed);
    stream.sources = Uint16Array.from(changed, (i) => this.init.stories.sources[i]!);
    stream.heat = Float32Array.from(changed, (i) => this.init.stories.heat[i]!);
    stream.updatedAt = Float32Array.from(changed, (i) => this.init.stories.updatedAt[i]!);
    for (const slot of this.rippleUpdates.values()) {
      const [x, y] = lngLatToMercator(slot.lng, slot.lat);
      const [hx, lx] = splitMercator(x),
        [hy, ly] = splitMercator(y);
      stream.ripples.push({
        ...slot,
        // -2 is a dimmed article/mixed cell; neither sentinel reads a texel.
        storyIndex: slot.storyIndex < 0 && !this.markerMatches(slot) ? -2 : slot.storyIndex,
        mercHi: [hx, hy],
        mercLo: [lx, ly],
      });
    }
    const patch: WorkerPatch = {
      type: "patch",
      storyMetadata: [...this.semanticStories.values()],
      removedStoryIds: [...this.removedStories],
      relationChanges: [...this.semanticRelations.values()],
      seq: this.seq,
      storyCapacity: this.init.storyCapacity,
      linkCapacity: this.init.linkCapacity,
      storyCount: this.storySlots.size,
      linkCount: this.linkSlots.size,
      stories: structuredClone([...this.storyOps.values()]),
      summaries: structuredClone([...this.dirtyStories].map((i) => this.entries[i]!)),
      links: structuredClone([...this.linkOps.values()]),
      stream,
      storyStates: range(this.storyDims),
      linkStates: range(this.linkDims),
      match,
      ...(adjacency ? { adjacency: structuredClone(adjacency) } : {}),
      topStories: Uint16Array.from(top.map((entry) => entry.index)),
      wire: [...this.dirtyWire.values()],
      wireArrivals: this.arrivals.recent(now),
      alerts: this.alerts,
      bounds: {
        stories: this.stories.size,
        links: this.links.size,
        wire: this.wire.size,
        pendingWire: this.dirtyWire.size,
      },
    };
    this.dirtyStories.clear();
    this.dirtyGraphStories.clear();
    this.storyOps.clear();
    this.linkOps.clear();
    this.dirtyWire.clear();
    this.rippleUpdates.clear();
    this.semanticStories.clear();
    this.removedStories.clear();
    this.semanticRelations.clear();
    this.alerts = [];
    this.storyDims.clear();
    this.linkDims.clear();
    this.topology = false;
    return patch;
  }
}
