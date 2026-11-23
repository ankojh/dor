/**
 * Ordering for the live feed. Pure and deterministic so the "live arrivals
 * ahead of publication-sorted history" rule is testable without the app.
 *
 * History (cold-start snapshot rows) stays publication-sorted. Live arrivals
 * sit ahead of it, ordered by first receipt descending, with a monotonic
 * ordinal breaking same-millisecond ties. Metadata updates to a known row must
 * reuse the row's existing first receipt and ordinal so a clean → placed →
 * scored lifecycle never reorders or re-"New"s it.
 */
import type { WireRow } from "../gen/dor/v1/dor_pb";
import { wirePublishMs } from "./wire-display";

export type ArrivalItem = {
  row: WireRow;
  key: string;
  /** Wall-clock ms of the first receipt of this unique article id. */
  receivedAt: number;
  /** Monotonic arrival ordinal; breaks same-millisecond receipt ties. */
  ordinal: number;
  /** True for snapshot history, false for a live first receipt. */
  hydrated: boolean;
};

/**
 * Live arrivals sort ahead of history. Among live arrivals, newest first
 * receipt first, ordinal descending on ties. History stays publication-sorted
 * (newest publish time first), matching `sortWireItems`.
 */
export function compareArrivals(a: ArrivalItem, b: ArrivalItem): number {
  if (a.hydrated !== b.hydrated) return a.hydrated ? 1 : -1;
  if (!a.hydrated) {
    if (a.receivedAt !== b.receivedAt) return b.receivedAt - a.receivedAt;
    if (a.ordinal !== b.ordinal) return b.ordinal - a.ordinal;
    return a.key.localeCompare(b.key);
  }
  const delta = wirePublishMs(b.row, b.receivedAt) - wirePublishMs(a.row, a.receivedAt);
  if (delta !== 0) return delta;
  if (a.receivedAt !== b.receivedAt) return b.receivedAt - a.receivedAt;
  return a.key.localeCompare(b.key);
}

export function sortArrivals<T extends ArrivalItem>(items: readonly T[]): T[] {
  return [...items].sort(compareArrivals);
}
