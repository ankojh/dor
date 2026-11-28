import { Show } from "solid-js";

type StatePanelProps = {
  kind: "empty" | "loading" | "error" | "offline";
  title: string;
  message: string;
  detail?: string | null;
  action?: string;
  onAction?: () => void;
  href?: string;
};

/** One reader-facing explanation, with diagnostic evidence available on demand. */
export function StatePanel(props: StatePanelProps) {
  return (
    <section class={`state-panel state-panel--${props.kind}`} role="status">
      <h2>{props.title}</h2>
      <p>{props.message}</p>
      <Show when={props.action}>
        <Show when={props.href} fallback={<button type="button" class="chip" onClick={props.onAction}>{props.action}</button>}>
          <a class="chip" href={props.href}>{props.action}</a>
        </Show>
      </Show>
      <Show when={props.detail}>
        <details><summary>Technical details</summary><p>{props.detail}</p></details>
      </Show>
    </section>
  );
}
