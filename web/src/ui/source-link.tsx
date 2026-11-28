import { Show } from "solid-js";

/** Only explicit, absolute web URLs may become original-source actions. */
export function safeArticleURL(value: string | undefined): string | undefined {
  const url = value?.trim();
  // Reject control characters explicitly: URL parsing may otherwise normalize them.
  // eslint-disable-next-line no-control-regex
  if (!url || !/^https?:\/\//i.test(url) || /[\u0000-\u0020\u007f]/.test(url)) return;
  try {
    const parsed = new URL(url);
    if ((parsed.protocol === "http:" || parsed.protocol === "https:") && parsed.hostname) {
      return parsed.href;
    }
  } catch {
    // Missing, malformed and unsafe links remain honest unavailable states.
  }
}

export function SourceLink(props: {
  url: string | undefined;
  publisher: string;
  title?: string;
  original?: boolean;
  compact?: boolean;
}) {
  const label = () =>
    `${props.original ? "Read original" : "Read"} at ${props.publisher || "publisher"}`;
  const name = () => `${label()}${props.title ? `: ${props.title}` : ""} (opens in a new tab)`;
  return (
    <Show
      when={safeArticleURL(props.url)}
      fallback={
        <span
          class="source-unavailable"
          aria-disabled="true"
          aria-label={props.compact ? "Source link unavailable" : undefined}
          title={`No safe original article URL available for ${props.publisher || "this publisher"}`}
        >
          {props.compact ? "—" : "Source link unavailable"}
        </span>
      }
    >
      {(href) => (
        <a
          class="source-link"
          href={href()}
          target="_blank"
          rel="noopener noreferrer"
          aria-label={name()}
          title={name()}
        >
          <Show when={!props.compact}>{label()} </Show>
          <span aria-hidden="true">↗</span>
        </a>
      )}
    </Show>
  );
}
