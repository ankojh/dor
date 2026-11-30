import { describe, expect, it } from "vitest";
import {
  describeRelationship,
  groupLinksByStrength,
  relationshipStrengthTier,
} from "./links";

type Link = { id: string; strength: number };

function link(id: string, strength: number): Link {
  return { id, strength };
}

describe("groupLinksByStrength", () => {
  it("places links on the 0.75 / 0.5 boundaries in the correct tier", () => {
    const tiers = groupLinksByStrength([
      link("strong", 0.75),
      link("related-high", 0.749),
      link("related-low", 0.5),
      link("loose", 0.499),
    ]);
    expect(tiers.map((tier) => tier.label)).toEqual([
      "Strongly linked",
      "Related",
      "Loosely linked",
    ]);
    expect(tiers[0]!.links.map((entry) => entry.id)).toEqual(["strong"]);
    expect(tiers[1]!.links.map((entry) => entry.id)).toEqual(["related-high", "related-low"]);
    expect(tiers[2]!.links.map((entry) => entry.id)).toEqual(["loose"]);
  });

  it("drops tiers that have no links", () => {
    const strongAndRelated = groupLinksByStrength([link("a", 0.9), link("b", 0.6)]);
    expect(strongAndRelated.map((tier) => tier.label)).toEqual(["Strongly linked", "Related"]);

    const onlyLoose = groupLinksByStrength([link("c", 0.1)]);
    expect(onlyLoose.map((tier) => tier.label)).toEqual(["Loosely linked"]);
  });

  it("preserves input order inside a tier", () => {
    const tiers = groupLinksByStrength([
      link("a", 0.8),
      link("b", 0.95),
      link("c", 0.75),
      link("d", 0.6),
      link("e", 0.5),
    ]);
    expect(tiers[0]!.links.map((entry) => entry.id)).toEqual(["a", "b", "c"]);
    expect(tiers[1]!.links.map((entry) => entry.id)).toEqual(["d", "e"]);
  });

  it("returns no tiers for an empty input", () => {
    expect(groupLinksByStrength([])).toEqual([]);
  });
});

describe("relationshipStrengthTier & describeRelationship", () => {
  it("classifies strong, related, and partial link strengths", () => {
    expect(relationshipStrengthTier(0.72).id).toBe("strong");
    expect(relationshipStrengthTier(0.42).id).toBe("related");
    expect(relationshipStrengthTier(0.21).id).toBe("partial");
  });

  it("generates a readable explanation with shared topics and places", () => {
    const desc = describeRelationship({
      type: 1,
      direction: 0,
      strength: 0.5,
      confidence: 0.75,
      distanceKm: 505,
      aTitle: "Spain's People's Party wins regional election",
      bTitle: "Reaction to Spain's People's Party election win",
      aPlace: "Madrid",
      bPlace: "Barcelona",
      aCategory: "Politics",
      bCategory: "Politics",
    });
    expect(desc.tier.id).toBe("related");
    expect(desc.summary).toContain("reaction");
    expect(desc.summary).toContain("Madrid");
    expect(desc.summary).toContain("Barcelona");
    expect(desc.summary).toContain("75% model confidence");
    expect(desc.sharedTopics.map((t) => t.toLowerCase())).toContain("spain");
    expect(desc.sharedTopics.map((t) => t.toLowerCase())).toContain("election");
  });

  it("explains partial thematic connections clearly", () => {
    const desc = describeRelationship({
      type: 2,
      direction: 2,
      strength: 0.19,
      confidence: 0.62,
      distanceKm: 12,
      aTitle: "Premier-elect Jess Wilson sworn in after Victoria vote",
      bTitle: "Federal Labor reels after Victoria election defeat",
      aPlace: "Melbourne",
      bPlace: "Melbourne",
    });
    expect(desc.tier.id).toBe("partial");
    expect(desc.summary).toContain("partially related");
    expect(desc.summary).toContain("Melbourne");
    expect(desc.sharedTopics.map((t) => t.toLowerCase())).toContain("victoria");
  });
});
