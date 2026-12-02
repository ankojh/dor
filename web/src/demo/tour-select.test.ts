import { describe, expect, it } from "vitest";
import { selectTourStops, TOUR_TAIL_CAP, type TourCandidate } from "./tour-select";

type CandidateOptions = {
  id: string;
  title?: string;
  category?: number;
  lng?: number;
  lat?: number;
  place?: string;
  degree?: number;
  updatedAt?: number;
};

const COORDS = {
  berlin: { lng: 13.405, lat: 52.52, place: "Berlin, Germany" }, // europe
  paris: { lng: 2.352, lat: 48.856, place: "Paris, France" }, // europe
  newYork: { lng: -74.006, lat: 40.713, place: "New York, United States" }, // americas
  tokyo: { lng: 139.692, lat: 35.689, place: "Tokyo, Japan" }, // asia
  cairo: { lng: 31.235, lat: 30.044, place: "Cairo, Egypt" }, // africa
  sydney: { lng: 151.209, lat: -33.869, place: "Sydney, Australia" }, // oceania
} as const;

function candidate(opts: CandidateOptions): TourCandidate {
  return {
    story: {
      id: opts.id,
      title: opts.title ?? `Headline ${opts.id}`,
      ...(opts.updatedAt !== undefined ? { updatedAt: opts.updatedAt } : {}),
    },
    lng: opts.lng ?? COORDS.berlin.lng,
    lat: opts.lat ?? COORDS.berlin.lat,
    place: opts.place ?? COORDS.berlin.place,
    category: opts.category ?? 1,
    degree: opts.degree ?? 0,
  };
}

describe("selectTourStops", () => {
  it("puts present pinned stories first in pin order and skips expired or duplicate pins", () => {
    const ranked: TourCandidate[] = [
      candidate({ id: "s1", category: 1, ...COORDS.berlin, degree: 3 }),
      candidate({ id: "s2", category: 2, ...COORDS.newYork, degree: 2 }),
      candidate({ id: "s3", category: 3, ...COORDS.tokyo, degree: 1 }),
      candidate({ id: "s4", category: 4, ...COORDS.cairo, degree: 0 }),
      candidate({ id: "s5", category: 5, ...COORDS.sydney, degree: 4 }),
      candidate({ id: "s6", category: 6, ...COORDS.paris, degree: 1 }),
    ];

    const result = selectTourStops(ranked, ["expired-a", "s5", "s2", "s5", "expired-b"], 5);

    expect(result.eligible).toBe(true);
    expect(result.reason).toBeNull();
    expect(result.stops.map((s) => s.storyId)).toEqual(["s5", "s2", "s1", "s3", "s4"]);
    expect(result.stops.slice(0, 2).every((s) => s.pinned)).toBe(true);
    expect(result.stops.slice(2).every((s) => !s.pinned)).toBe(true);
  });

  it("caps selection at max even when more valid pins are provided", () => {
    const ranked: TourCandidate[] = [
      candidate({ id: "s1", category: 1, ...COORDS.berlin }),
      candidate({ id: "s2", category: 2, ...COORDS.newYork }),
      candidate({ id: "s3", category: 3, ...COORDS.tokyo }),
      candidate({ id: "s4", category: 4, ...COORDS.cairo }),
      candidate({ id: "s5", category: 5, ...COORDS.sydney }),
      candidate({ id: "s6", category: 6, ...COORDS.paris }),
    ];

    const result = selectTourStops(ranked, ["s6", "s4", "s2", "s1", "s3", "s5"], 4);

    expect(result.eligible).toBe(true);
    expect(result.stops.map((s) => s.storyId)).toEqual(["s6", "s4", "s2", "s1"]);
  });

  it("prefers unused categories, then unused regions/places, then linked stories", () => {
    const ranked: TourCandidate[] = [
      candidate({ id: "unlinked-top", category: 1, ...COORDS.berlin, degree: 0 }),
      candidate({ id: "linked-eu-cat1", category: 1, ...COORDS.berlin, degree: 2 }),
      candidate({ id: "same-cat-new-region", category: 1, ...COORDS.newYork, degree: 5 }),
      candidate({ id: "new-cat-same-region", category: 2, ...COORDS.paris, degree: 3 }),
      candidate({ id: "new-cat-new-region-unlinked", category: 2, ...COORDS.tokyo, degree: 0 }),
      candidate({ id: "new-cat-new-region-linked", category: 2, ...COORDS.cairo, degree: 1 }),
      candidate({ id: "cat3-oceania", category: 3, ...COORDS.sydney, degree: 2 }),
    ];

    const result = selectTourStops(ranked, [], 4);

    expect(result.eligible).toBe(true);
    expect(result.reason).toBeNull();
    expect(result.stops.map((s) => s.storyId)).toEqual([
      "linked-eu-cat1",
      "new-cat-new-region-linked",
      "cat3-oceania",
      "same-cat-new-region",
    ]);
  });

  it("prefers a distinct place when categories and regions are already used", () => {
    const ranked: TourCandidate[] = [
      candidate({ id: "berlin-1", category: 1, ...COORDS.berlin, degree: 2 }),
      candidate({ id: "berlin-2", category: 1, ...COORDS.berlin, degree: 5 }),
      candidate({ id: "paris-1", category: 1, ...COORDS.paris, degree: 0 }),
    ];

    const result = selectTourStops(ranked, [], 3);

    expect(result.eligible).toBe(true);
    expect(result.stops.map((s) => s.storyId)).toEqual(["berlin-1", "paris-1", "berlin-2"]);
  });

  it("fills from ranked topStories before touching the tail, even when a tail story has a fresh category", () => {
    const ranked: TourCandidate[] = [
      candidate({ id: "r1", category: 1, ...COORDS.berlin, degree: 3 }),
      candidate({ id: "r2", category: 1, ...COORDS.berlin, degree: 2 }),
      candidate({ id: "r3", category: 1, ...COORDS.berlin, degree: 1 }),
    ];
    const tail: TourCandidate[] = [
      candidate({ id: "tail-diverse", category: 9, ...COORDS.sydney, degree: 0, updatedAt: 9999 }),
    ];

    const result = selectTourStops(ranked, [], 3, tail);

    expect(result.eligible).toBe(true);
    expect(result.stops.map((s) => s.storyId)).toEqual(["r1", "r2", "r3"]);
  });

  it("uses the capped tail ordered by degree then recency only when ranked cannot fill stops, and still honors pins in the tail", () => {
    const ranked: TourCandidate[] = [
      candidate({ id: "r1", category: 1, ...COORDS.berlin, degree: 3, updatedAt: 1000 }),
    ];
    // 20 higher-priority tail items (same category 1) + 1 low-priority tail item with fresh category 9
    // that falls outside TOUR_TAIL_CAP and must not be pulled in.
    const tail: TourCandidate[] = [
      candidate({
        id: "tail-pinned",
        category: 2,
        ...COORDS.newYork,
        degree: 0,
        updatedAt: 10,
      }),
      candidate({
        id: "tail-low-diverse",
        category: 9,
        ...COORDS.sydney,
        degree: 0,
        updatedAt: 1,
      }),
      ...Array.from({ length: TOUR_TAIL_CAP }, (_, i) =>
        candidate({
          id: `tail-strong-${i}`,
          category: 1,
          ...COORDS.berlin,
          degree: i === 0 ? 4 : 1,
          updatedAt: 500 + i,
        }),
      ),
    ];

    const result = selectTourStops(ranked, ["tail-pinned"], 4, tail);

    expect(result.eligible).toBe(true);
    // 1. tail-pinned (pinned from tail)
    // 2. r1 (only ranked story)
    // 3. tail-strong-0 (highest degree = 4 in capped tail)
    // 4. tail-strong-19 (degree = 1, most recent updatedAt = 519 in capped tail)
    expect(result.stops.map((s) => s.storyId)).toEqual([
      "tail-pinned",
      "r1",
      "tail-strong-0",
      "tail-strong-19",
    ]);
    expect(result.stops.some((s) => s.storyId === "tail-low-diverse")).toBe(false);
  });

  it("refuses with a reason when fewer than 3 located stories are eligible", () => {
    const empty = selectTourStops([], []);
    expect(empty.eligible).toBe(false);
    expect(empty.stops).toHaveLength(0);
    expect(empty.reason).toBeTruthy();

    const two = selectTourStops(
      [
        candidate({ id: "s1", category: 1, ...COORDS.berlin }),
        candidate({ id: "s2", category: 2, ...COORDS.tokyo }),
        candidate({ id: "s3-bad", category: 3, lng: Number.NaN, lat: 10 }),
        candidate({ id: "s4-oob", category: 4, lng: 240, lat: 10 }),
        candidate({ id: "s1", category: 5, ...COORDS.newYork }),
      ],
      ["s1"],
    );

    expect(two.eligible).toBe(false);
    expect(two.stops.map((s) => s.storyId)).toEqual(["s1", "s2"]);
    expect(two.reason).toContain("3");
  });
});
