import { describe, expect, it } from "vitest";
import { clusterHexRadiusPx, clusterMergeRadiusPx, clusterStories } from "./clusters";
import type { LiveStory } from "./live-data";

function makeStory(
  id: string,
  title: string,
  place: string,
  lng: number,
  lat: number,
  category = 4,
  updatedAt = 1_700_000_000,
): LiveStory {
  return {
    index: 0,
    lng,
    lat,
    place,
    category,
    story: {
      id,
      title,
      category,
      primary: 0,
      locations: [{ name: place, lat, lon: lng, precision: 2, role: 0, placeId: id }],
      sourceCount: 2,
      firstSeen: BigInt(updatedAt - 60),
      updatedAt: BigInt(updatedAt),
    } as unknown as LiveStory["story"],
  } as LiveStory;
}

describe("clusterStories organic soft hexagon zoom progression", () => {
  const sf = makeStory(
    "sf-1",
    "San Francisco transit update",
    "San Francisco, California, United States",
    -122.4194,
    37.7749,
    4,
    1_700_000_300,
  );
  const sf2 = makeStory(
    "sf-2",
    "San Francisco housing bill advances",
    "San Francisco, California, United States",
    -122.4194,
    37.7749,
    2,
    1_700_000_250,
  );
  const mv = makeStory(
    "mv-1",
    "Mountain View AI research announcement",
    "Mountain View, California, United States",
    -122.0839,
    37.3861,
    4,
    1_700_000_200,
  );
  const sj = makeStory(
    "sj-1",
    "San Jose semiconductor expansion",
    "San Jose, California, United States",
    -121.8863,
    37.3382,
    3,
    1_700_000_100,
  );

  it("merges San Francisco, Mountain View, and San Jose into one organic centroid hexagon when zoomed out", () => {
    const worldClusters = clusterStories([sf, sf2, mv, sj], 2.0);
    expect(worldClusters).toHaveLength(1);
    const bayArea = worldClusters[0]!;
    expect(bayArea.count).toBe(4);
    expect(bayArea.stories).toHaveLength(4);
    expect(bayArea.canSplitOnZoom).toBe(true);
    expect(bayArea.distinctPlaces).toEqual(["San Francisco", "Mountain View", "San Jose"]);
    expect(bayArea.hexRing).toHaveLength(7);
    expect(bayArea.midHexRing).toHaveLength(7);
    expect(bayArea.outerHexRing).toHaveLength(7);
    expect(bayArea.hexRing[0]).toEqual(bayArea.hexRing[6]);
    expect(bayArea.rotationRad).toBeGreaterThanOrEqual(0);
    expect(bayArea.rotationRad).toBeLessThan(Math.PI / 3);
  });

  it("separates San Francisco from South Bay at regional zoom", () => {
    const regional = clusterStories([sf, sf2, mv, sj], 6.5);
    expect(regional).toHaveLength(2);
    const sfCluster = regional.find((c) => c.distinctPlaces.includes("San Francisco"));
    const southBay = regional.find((c) => c.distinctPlaces.includes("San Jose"));
    expect(sfCluster?.count).toBe(2);
    expect(sfCluster?.canSplitOnZoom).toBe(false);
    expect(southBay?.count).toBe(2);
    expect(southBay?.distinctPlaces).toEqual(["Mountain View", "San Jose"]);
    expect(southBay?.canSplitOnZoom).toBe(true);
  });

  it("separates San Francisco, Mountain View, and San Jose into distinct rotated hexagons at metro zoom", () => {
    const metro = clusterStories([sf, sf2, mv, sj], 9.0);
    expect(metro).toHaveLength(3);
    const labels = metro.map((c) => c.label).sort();
    expect(labels).toEqual(["Mountain View", "San Francisco", "San Jose"]);
    const sfCluster = metro.find((c) => c.label === "San Francisco")!;
    const sjCluster = metro.find((c) => c.label === "San Jose")!;
    expect(sfCluster.count).toBe(2);
    expect(sfCluster.stories.map((s) => s.story.id)).toEqual(["sf-1", "sf-2"]);
    // Size reflects story count in that area (SF has 2 stories, SJ has 1)
    expect(sfCluster.radiusPx).toBeGreaterThan(sjCluster.radiusPx);
    // Distinct clusters receive distinct organic orientations
    const uniqueRotations = new Set(metro.map((c) => c.rotationRad));
    expect(uniqueRotations.size).toBe(3);
  });

  it("scales hexagon size by news volume and merge distance by zoom", () => {
    expect(clusterHexRadiusPx(1, 2)).toBeLessThan(clusterHexRadiusPx(5, 2));
    expect(clusterHexRadiusPx(5, 2)).toBeLessThan(clusterHexRadiusPx(40, 2));
    expect(clusterMergeRadiusPx(2)).toBeGreaterThan(clusterMergeRadiusPx(9));
    expect(clusterMergeRadiusPx(9)).toBeGreaterThan(clusterMergeRadiusPx(14));
  });
});
