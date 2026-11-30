import { linkLabel } from "../globe/encoding";

/** Strength tiers shared by the story panel and the mobile sheet (board M2). */
export type LinkTier<T> = {
  label: "Strongly linked" | "Related" | "Loosely linked";
  links: T[];
};

export function groupLinksByStrength<T extends { strength: number }>(
  links: readonly T[],
): Array<LinkTier<T>> {
  const tiers: Array<LinkTier<T>> = [
    { label: "Strongly linked", links: links.filter((link) => link.strength >= 0.75) },
    {
      label: "Related",
      links: links.filter((link) => link.strength >= 0.5 && link.strength < 0.75),
    },
    { label: "Loosely linked", links: links.filter((link) => link.strength < 0.5) },
  ];
  return tiers.filter((tier) => tier.links.length > 0);
}

export type RelationshipTier = {
  id: "strong" | "related" | "partial";
  label: "Strongly related" | "Related" | "Partially related";
  short: "Strong" | "Related" | "Partial";
  visualCue: string;
};

/**
 * Human-readable strength band aligned with real CombineRelate outputs:
 * - >= 0.55: direct / high-confidence strong connection
 * - 0.30..0.54: solid direct or moderate relationship
 * - < 0.30: indirect or partial relationship
 */
export function relationshipStrengthTier(strength: number): RelationshipTier {
  if (strength >= 0.55) {
    return {
      id: "strong",
      label: "Strongly related",
      short: "Strong",
      visualCue: "Solid bright arc with fast directional pulse",
    };
  }
  if (strength >= 0.3) {
    return {
      id: "related",
      label: "Related",
      short: "Related",
      visualCue: "Solid luminous arc with steady pulse",
    };
  }
  return {
    id: "partial",
    label: "Partially related",
    short: "Partial",
    visualCue: "Segmented / dashed softer arc",
  };
}

export type RelationshipDescribeInput = {
  type: number;
  direction: number;
  strength: number;
  confidence: number;
  distanceKm: number;
  unverified?: boolean;
  aTitle: string;
  bTitle: string;
  aPlace?: string;
  bPlace?: string;
  aCategory?: string;
  bCategory?: string;
};

export type RelationshipDescription = {
  tier: RelationshipTier;
  relationBadge: string;
  headline: string;
  summary: string;
  sharedTopics: string[];
};

const STOPWORDS = new Set([
  "about",
  "after",
  "against",
  "amid",
  "among",
  "around",
  "because",
  "before",
  "being",
  "between",
  "could",
  "during",
  "first",
  "from",
  "have",
  "into",
  "latest",
  "more",
  "most",
  "near",
  "news",
  "over",
  "report",
  "reports",
  "said",
  "says",
  "since",
  "some",
  "still",
  "story",
  "that",
  "their",
  "there",
  "these",
  "they",
  "this",
  "those",
  "through",
  "under",
  "update",
  "what",
  "when",
  "where",
  "which",
  "while",
  "will",
  "with",
  "without",
  "would",
]);

function extractTerms(text: string): Map<string, string> {
  const result = new Map<string, string>();
  for (const raw of text.split(/[^A-Za-z0-9'-]+/)) {
    const cleaned = raw.replace(/^['-]+|['-]+$/g, "").replace(/'s$/i, "");
    const lower = cleaned.toLowerCase();
    if (cleaned.length < 3 || STOPWORDS.has(lower) || /^\d+$/.test(cleaned)) continue;
    if (!result.has(lower)) result.set(lower, cleaned);
  }
  return result;
}

export function sharedHeadlineTopics(aTitle: string, bTitle: string): string[] {
  const aTerms = extractTerms(aTitle);
  const bTerms = extractTerms(bTitle);
  const shared: string[] = [];
  for (const [lower, display] of aTerms) {
    if (bTerms.has(lower)) shared.push(display);
  }
  return shared.slice(0, 5);
}

/**
 * Deterministic, plain-English relationship explanation used whenever an LLM
 * "why" explanation is unavailable or still loading.
 */
export function describeRelationship(input: RelationshipDescribeInput): RelationshipDescription {
  const tier = relationshipStrengthTier(input.strength);
  const typeText = linkLabel(input.type);
  const reversed = input.direction === 1;
  const directed = input.direction === 0 || input.direction === 1;
  const firstTitle = reversed ? input.bTitle : input.aTitle;
  const secondTitle = reversed ? input.aTitle : input.bTitle;
  const firstPlace = (reversed ? input.bPlace : input.aPlace)?.trim() || "";
  const secondPlace = (reversed ? input.aPlace : input.bPlace)?.trim() || "";
  const sharedTopics = sharedHeadlineTopics(input.aTitle, input.bTitle);
  const confPct = Math.round(Math.max(0, Math.min(1, input.confidence)) * 100);

  let relationBadge = `${typeText} · ${tier.label}`;
  let headline: string;
  let coreSentence: string;

  if (input.type === 0) {
    // Causal
    if (directed) {
      headline =
        tier.id === "partial"
          ? "Indirect causal connection"
          : "One event helped trigger or drive the other";
      coreSentence =
        tier.id === "partial"
          ? `"${firstTitle}" is partially linked as a contributing factor behind "${secondTitle}".`
          : `"${firstTitle}" appears to have directly triggered or led into "${secondTitle}".`;
    } else {
      headline =
        tier.id === "partial"
          ? "Partially linked causal developments"
          : "Linked cause-and-effect developments";
      coreSentence =
        tier.id === "partial"
          ? `"${firstTitle}" and "${secondTitle}" share an indirect causal thread, though the exact direction is still developing.`
          : `"${firstTitle}" and "${secondTitle}" belong to the same cause-and-effect chain with mutual or unfolding direction.`;
    }
  } else if (input.type === 1) {
    // Reaction
    if (directed) {
      headline =
        tier.id === "partial"
          ? "Partial reaction or downstream response"
          : "Direct reaction to the first story";
      coreSentence =
        tier.id === "partial"
          ? `"${secondTitle}" reflects a partial response or ripple effect following "${firstTitle}".`
          : `"${secondTitle}" reports a direct reaction, response, or fallout following "${firstTitle}".`;
    } else {
      headline = "Mutual reaction between developing stories";
      coreSentence = `"${firstTitle}" and "${secondTitle}" reflect back-and-forth reactions around the same unfolding event.`;
    }
  } else {
    // Thematic
    relationBadge = `Thematic · ${tier.label}`;
    headline =
      tier.id === "partial"
        ? "Partially related theme or broader context"
        : "Connected within the same broader theme";
    coreSentence =
      tier.id === "partial"
        ? `"${firstTitle}" and "${secondTitle}" are partially related by topic or broader context rather than a direct trigger.`
        : `"${firstTitle}" and "${secondTitle}" track parallel developments in the same broader topic or storyline.`;
  }

  const extras: string[] = [];
  if (sharedTopics.length > 0) {
    extras.push(`Shared focus: ${sharedTopics.join(", ")}.`);
  }
  if (firstPlace && secondPlace) {
    if (firstPlace.toLowerCase() === secondPlace.toLowerCase() || input.distanceKm < 25) {
      extras.push(`Both stories center around ${firstPlace}.`);
    } else {
      extras.push(
        `Connects ${firstPlace} and ${secondPlace} (${Math.round(input.distanceKm).toLocaleString()} km apart).`,
      );
    }
  } else if (input.distanceKm > 0) {
    extras.push(`Spans ${Math.round(input.distanceKm).toLocaleString()} km.`);
  }
  if (input.aCategory && input.bCategory && input.aCategory === input.bCategory) {
    extras.push(`Both fall under ${input.aCategory}.`);
  }
  if (input.unverified) {
    extras.push(
      `Similarity-only link (unverified; strength ${input.strength.toFixed(2)}).`,
    );
  } else {
    extras.push(
      `Assessed as ${tier.label.toLowerCase()} (strength ${input.strength.toFixed(2)}, ${confPct}% model confidence).`,
    );
  }

  return {
    tier,
    relationBadge,
    headline,
    summary: [coreSentence, ...extras].join(" "),
    sharedTopics,
  };
}
