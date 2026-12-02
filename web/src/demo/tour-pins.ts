export const TOUR_PINS_STORAGE_KEY = "dor.tour.pins.v1";
export const MAX_TOUR_PINS = 5;

function sanitizePins(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  const seen = new Set<string>();
  const pins: string[] = [];
  for (const item of value) {
    if (typeof item !== "string") continue;
    const id = item.trim();
    if (!id || seen.has(id)) continue;
    seen.add(id);
    pins.push(id);
    if (pins.length >= MAX_TOUR_PINS) break;
  }
  return pins;
}

/** Read pinned story ids from localStorage. Never throws (works in private windows). */
export function loadTourPins(): string[] {
  try {
    if (typeof localStorage === "undefined") return [];
    const raw = localStorage.getItem(TOUR_PINS_STORAGE_KEY);
    if (!raw) return [];
    return sanitizePins(JSON.parse(raw));
  } catch {
    return [];
  }
}

/** Persist pinned story ids to localStorage. Never throws (works in private windows). */
export function saveTourPins(pins: readonly string[]): void {
  try {
    if (typeof localStorage === "undefined") return;
    const clean = sanitizePins(pins);
    if (clean.length === 0) {
      localStorage.removeItem(TOUR_PINS_STORAGE_KEY);
    } else {
      localStorage.setItem(TOUR_PINS_STORAGE_KEY, JSON.stringify(clean));
    }
  } catch {
    // Storage unavailable or blocked; pins remain active in memory for this session.
  }
}

export type TogglePinResult = {
  readonly pins: string[];
  readonly pinned: boolean;
  readonly limitReached: boolean;
};

/** Toggle a story id in the ordered pin list (capped at MAX_TOUR_PINS). */
export function toggleTourPin(pins: readonly string[], storyId: string): TogglePinResult {
  const id = storyId.trim();
  if (!id) {
    return { pins: [...pins], pinned: false, limitReached: false };
  }
  if (pins.includes(id)) {
    return {
      pins: pins.filter((existing) => existing !== id),
      pinned: false,
      limitReached: false,
    };
  }
  if (pins.length >= MAX_TOUR_PINS) {
    return {
      pins: [...pins],
      pinned: false,
      limitReached: true,
    };
  }
  return {
    pins: [...pins, id],
    pinned: true,
    limitReached: false,
  };
}
