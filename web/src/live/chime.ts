/**
 * Subtle Discord-inspired Web Audio chime played on live news arrivals.
 *
 * Uses zero external assets: synthesises a warm two-note harmonic bell/marimba
 * dyad through a gentle low-pass filter, auto-unlocks on the first user
 * gesture, coalesces rapid bursts so streams never clip, and persists the
 * user's mute choice in localStorage.
 */

const STORAGE_KEY = "dor.chime.muted";
export const MIN_CHIME_GAP_MS = 360;

/** Subtle musical base frequencies (Hz) around B4–E5 for category variety. */
const CATEGORY_ROOTS_HZ: readonly number[] = [
  523.25, // 0 Other: C5
  493.88, // 1 Conflict: B4
  523.25, // 2 Politics: C5
  587.33, // 3 Economy: D5
  659.25, // 4 Tech: E5
  587.33, // 5 Climate: D5
  440.0, // 6 Disaster: A4
  523.25, // 7 Health: C5
  659.25, // 8 Science: E5
  587.33, // 9 Sports: D5
  523.25, // 10 Culture: C5
];

type AudioCtxCtor = new () => AudioContext;

function resolveAudioContextCtor(): AudioCtxCtor | null {
  if (typeof globalThis === "undefined") return null;
  const scope = globalThis as unknown as {
    AudioContext?: AudioCtxCtor;
    webkitAudioContext?: AudioCtxCtor;
  };
  return scope.AudioContext ?? scope.webkitAudioContext ?? null;
}

export function readStoredChimeMuted(): boolean {
  try {
    return typeof localStorage !== "undefined" && localStorage.getItem(STORAGE_KEY) === "1";
  } catch {
    return false;
  }
}

export function writeStoredChimeMuted(muted: boolean): void {
  try {
    if (typeof localStorage !== "undefined") {
      localStorage.setItem(STORAGE_KEY, muted ? "1" : "0");
    }
  } catch {
    // Ignore storage failures (private mode / quota).
  }
}

export class NewsChime {
  private ctx: AudioContext | null = null;
  private muted: boolean;
  private lastPlayedAt = Number.NEGATIVE_INFINITY;
  private unlockInstalled = false;
  private readonly now: () => number;

  constructor(options?: { muted?: boolean; now?: () => number }) {
    this.muted = options?.muted ?? readStoredChimeMuted();
    this.now = options?.now ?? (() => Date.now());
  }

  isMuted(): boolean {
    return this.muted;
  }

  setMuted(muted: boolean): void {
    this.muted = muted;
    writeStoredChimeMuted(muted);
    if (!muted) this.unlock();
  }

  /** Attach one-time user gesture listeners so browsers unlock Web Audio seamlessly. */
  installAutoUnlock(): void {
    if (this.unlockInstalled || typeof window === "undefined") return;
    this.unlockInstalled = true;
    const onGesture = (): void => {
      this.unlock();
      if (this.ctx && this.ctx.state === "running") {
        window.removeEventListener("pointerdown", onGesture, true);
        window.removeEventListener("keydown", onGesture, true);
        window.removeEventListener("touchstart", onGesture, true);
      }
    };
    window.addEventListener("pointerdown", onGesture, true);
    window.addEventListener("keydown", onGesture, true);
    window.addEventListener("touchstart", onGesture, true);
  }

  unlock(): void {
    const ctx = this.ensureContext();
    if (!ctx) return;
    if (ctx.state === "suspended") {
      void ctx.resume().catch(() => {});
    }
  }

  /**
   * Play the two-note arrival chime unless muted or inside the burst-coalesce
   * window. Returns true when a chime was scheduled.
   */
  play(category = 0, options?: { force?: boolean }): boolean {
    if (this.muted) return false;
    const now = this.now();
    if (!options?.force && now - this.lastPlayedAt < MIN_CHIME_GAP_MS) {
      return false;
    }
    const ctx = this.ensureContext();
    if (!ctx) return false;
    if (ctx.state === "suspended") {
      void ctx.resume().catch(() => {});
      // Still schedule if the browser is transitioning out of suspended on a gesture,
      // otherwise skip so queued chimes do not burst loudly later on first click.
      if (!options?.force) return false;
    }
    this.lastPlayedAt = now;
    const baseHz = CATEGORY_ROOTS_HZ[Math.max(0, Math.min(CATEGORY_ROOTS_HZ.length - 1, category))] ?? 523.25;
    this.scheduleNotes(ctx, baseHz);
    return true;
  }

  private ensureContext(): AudioContext | null {
    if (this.ctx) return this.ctx;
    const Ctor = resolveAudioContextCtor();
    if (!Ctor) return null;
    try {
      this.ctx = new Ctor();
    } catch {
      return null;
    }
    return this.ctx;
  }

  private scheduleNotes(ctx: AudioContext, baseHz: number): void {
    const t0 = ctx.currentTime + 0.005;
    const filter = ctx.createBiquadFilter();
    filter.type = "lowpass";
    filter.frequency.setValueAtTime(3400, t0);
    filter.Q.setValueAtTime(0.7, t0);

    const master = ctx.createGain();
    master.gain.setValueAtTime(0.16, t0);
    filter.connect(master);
    master.connect(ctx.destination);

    // Note 1: warm root pop (e.g. C5)
    this.voice(ctx, filter, baseHz, t0, 0.19, 0.9);
    // Note 2: ascending perfect fourth (Discord-style bright uplifting chime)
    this.voice(ctx, filter, baseHz * 1.3348, t0 + 0.072, 0.27, 1.0);
  }

  private voice(
    ctx: AudioContext,
    target: AudioNode,
    freq: number,
    start: number,
    duration: number,
    level: number,
  ): void {
    const env = ctx.createGain();
    env.gain.setValueAtTime(0.0001, start);
    env.gain.linearRampToValueAtTime(level, start + 0.006);
    env.gain.exponentialRampToValueAtTime(0.0001, start + duration);
    env.connect(target);

    const fundamental = ctx.createOscillator();
    fundamental.type = "sine";
    fundamental.frequency.setValueAtTime(freq, start);
    fundamental.connect(env);
    fundamental.start(start);
    fundamental.stop(start + duration + 0.02);

    // Gentle bell-like harmonic shimmer (soft 2nd harmonic)
    const shimmerGain = ctx.createGain();
    shimmerGain.gain.setValueAtTime(0.16, start);
    shimmerGain.gain.exponentialRampToValueAtTime(0.001, start + duration * 0.65);
    shimmerGain.connect(env);

    const harmonic = ctx.createOscillator();
    harmonic.type = "triangle";
    harmonic.frequency.setValueAtTime(freq * 2, start);
    harmonic.connect(shimmerGain);
    harmonic.start(start);
    harmonic.stop(start + duration + 0.02);
  }
}

export const newsChime = new NewsChime();
