import { children, Show, type JSX } from "solid-js";

type AppHeaderProps = {
  status?: "ok" | "warn" | "danger";
  statusLabel?: string;
  active: "globe" | "processing" | "evolution";
  globeHref: string;
  processingHref: string;
  evolutionHref: string;
  onProcessing?: () => void;
  onEvolution?: () => void;
  children?: JSX.Element;
};

/** Shared route navigation; each page keeps ownership of its selection URLs. */
export function AppHeader(props: AppHeaderProps) {
  const controls = children(() => props.children);
  return (
    <header class="app-header">
      <a class="brand" href={props.globeHref} aria-label="Dor · Globe">
        <span class="mark" />
        <span class="word">DOR</span>
      </a>
      <nav class="app-nav" aria-label="Sections">
        <a href={props.globeHref} aria-current={props.active === "globe" ? "page" : undefined}>
          Globe
        </a>
        <a
          href={props.processingHref}
          onClick={props.onProcessing}
          aria-current={props.active === "processing" ? "page" : undefined}
        >
          Processing
        </a>
        <a
          href={props.evolutionHref}
          onClick={props.onEvolution}
          aria-current={props.active === "evolution" ? "page" : undefined}
        >
          Story evolution
        </a>
      </nav>
      <Show when={props.status}><span class={`app-status-dot app-status-dot--${props.status}`} role="img" aria-label={props.statusLabel || "Connection status"} title={props.statusLabel} /></Show>
      <Show when={controls()}>
        <div class="app-header-controls">{controls()}</div>
      </Show>
    </header>
  );
}
