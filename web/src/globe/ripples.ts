/**
 * Fixed-capacity GPU ripple ring buffer.
 *
 * Twenty slots at most. Arrivals in the same geocell share a marker; a full
 * buffer evicts the oldest marker (slot order breaks ties). The GPU derives
 * pulse/halo age from the session epoch, never from a delayed render frame.
 */

export const RIPPLE_CAPACITY = 20;
export const RIPPLE_PULSE_SECONDS = 3;
/** Total recent-marker lifetime, with a static halo alongside the pulse. */
export const RIPPLE_LIFETIME_SECONDS = 60;
export const RIPPLE_FLASH_SECONDS = 0.35;
/** Off-thread ripples stay visible but are heavily muted while focused. */
export const RIPPLE_OFF_THREAD_DIM = 0.12;
/** Peak alpha of the white spawn flash. */
export const RIPPLE_FLASH_ALPHA = 0.9;
/** Coarse stand-in for an H3 cell: about 150 km at the equator. */
export const RIPPLE_MERGE_CELL_DEGREES = 1.5;

export type RippleSpawn = {
  lng: number;
  lat: number;
  category: number;
  /** Seconds since the session epoch, shared with the shader. */
  spawnAt: number;
  /** 0..1; merged ripples are brighter. */
  intensity?: number;
  storyIndex?: number;
};

export type RippleSlotState = {
  slot: number;
  lng: number;
  lat: number;
  category: number;
  spawnAt: number;
  intensity: number;
  storyIndex: number;
};

function cellKey(lng: number, lat: number): string {
  return `${Math.floor(lng / RIPPLE_MERGE_CELL_DEGREES)}:${Math.floor(
    lat / RIPPLE_MERGE_CELL_DEGREES,
  )}`;
}

export class RippleRingBuffer {
  readonly capacity: number;
  private readonly slots: RippleSlotState[];

  constructor(capacity: number = RIPPLE_CAPACITY) {
    this.capacity = Math.max(1, capacity);
    this.slots = Array.from({ length: this.capacity }, (_, slot) => ({
      slot,
      lng: 0,
      lat: 0,
      category: 0,
      spawnAt: Number.NEGATIVE_INFINITY,
      intensity: 0,
      storyIndex: -1,
    }));
  }

  /** Slots that changed for this spawn (usually exactly one). */
  spawn(ripple: RippleSpawn): RippleSlotState[] {
    const now = ripple.spawnAt;
    const live = this.active(now);
    const intensity = Math.min(1, Math.max(0.25, ripple.intensity ?? 0.5));
    const key = cellKey(ripple.lng, ripple.lat);
    const merge = live.find((s) => cellKey(s.lng, s.lat) === key);
    if (merge) {
      merge.spawnAt = now;
      merge.intensity = Math.min(1, merge.intensity + 0.25);
      merge.category = ripple.category;
      // A mixed-story cell must not inherit an unrelated story's focus bytes.
      if (merge.storyIndex !== (ripple.storyIndex ?? -1)) merge.storyIndex = -1;
      return [{ ...merge }];
    }

    const free = this.slots.find((s) => now - s.spawnAt >= RIPPLE_LIFETIME_SECONDS);
    const target = free ?? this.slots.reduce((oldest, slot) =>
      slot.spawnAt < oldest.spawnAt ? slot : oldest,
    );
    target.lng = ripple.lng;
    target.lat = ripple.lat;
    target.category = ripple.category;
    target.spawnAt = now;
    target.intensity = intensity;
    target.storyIndex = ripple.storyIndex ?? -1;
    return [{ ...target }];
  }

  /** Snapshot for tests and for the initial GPU upload. */
  snapshot(): RippleSlotState[] {
    return this.slots.map((slot) => ({ ...slot }));
  }

  active(now: number): RippleSlotState[] {
    return this.slots.filter((s) => s.intensity > 0 && now >= s.spawnAt &&
      now - s.spawnAt < RIPPLE_LIFETIME_SECONDS);
  }

  remove(index: number): RippleSlotState {
    const slot = this.slots[index]!;
    slot.spawnAt = Number.NEGATIVE_INFINITY;
    slot.intensity = 0;
    slot.storyIndex = -1;
    return { ...slot };
  }

  expire(now: number): RippleSlotState[] {
    return this.slots.filter((s) => s.intensity > 0 &&
      now - s.spawnAt >= RIPPLE_LIFETIME_SECONDS).map((s) => this.remove(s.slot));
  }

  clear(): void {
    for (const slot of this.slots) {
      slot.spawnAt = Number.NEGATIVE_INFINITY;
      slot.intensity = 0;
      slot.storyIndex = -1;
    }
  }
}
