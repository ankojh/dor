/** Rolling client receipts, independent of the publish-sorted presentation ring. */
const WINDOW_MS = 60_000;

/**
 * Recent identity bound for the worker's arrival dedupe. Far larger than the
 * display/pending caps (1000) and far larger than the rolling minute, so a
 * long session cannot grow this set without bound while late updates to known
 * ids stay deduped. Evicting an id means a later redelivery of it is treated
 * as a fresh arrival again — the documented cost of a bounded identity.
 */
export const RECENT_IDENTITY_LIMIT = 16_384;

export class WireArrivals {
  // Wire deltas do not distinguish a new article from a metadata update. Keep
  // identities for the worker session (bounded) so late updates are not
  // counted again.
  private readonly seen = new Set<string>();
  private times: number[] = [];
  private start = 0;

  /**
   * Returns true only when `key` was a first-seen live receipt. History
   * (hydrated) and already-seen keys return false, so callers can advance a
   * wall-clock arrival stamp only for a genuinely new live article.
   */
  accept(key: string, at: number, hydrated: boolean): boolean {
    this.prune(at);
    if (this.seen.has(key)) return false;
    this.seen.add(key);
    while (this.seen.size > RECENT_IDENTITY_LIMIT) {
      const oldest = this.seen.values().next().value;
      if (oldest === undefined) break;
      this.seen.delete(oldest);
    }
    if (hydrated) return false;
    this.times.push(at);
    return true;
  }

  recent(now: number): number[] {
    this.prune(now);
    return this.times.slice(this.start);
  }

  private prune(now: number): void {
    while (this.start < this.times.length && this.times[this.start]! < now - WINDOW_MS)
      this.start++;
    if (this.start > 1024 && this.start * 2 >= this.times.length) {
      this.times = this.times.slice(this.start);
      this.start = 0;
    }
  }
}

export function arrivalRate(times: readonly number[], now: number): number {
  return times.filter((at) => at >= now - WINDOW_MS && at <= now).length;
}

export function arrivalBars(times: readonly number[], now: number): number[] {
  const cutoff = now - WINDOW_MS;
  const bins = [0, 0, 0, 0, 0];
  for (const at of times) {
    if (at < cutoff || at > now) continue;
    const index = Math.min(4, Math.floor((at - cutoff) / 12_000));
    bins[index] = bins[index]! + 1;
  }
  const max = Math.max(1, ...bins);
  return bins.map((value) => Math.max(12, Math.round((value / max) * 100)));
}
