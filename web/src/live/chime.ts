/**
 * Subtle, soothing submarine-sonar Web Audio pulse played once per live news arrival.
 *
 * Uses zero external assets: synthesises a warm, low-register underwater sonar
 * beep with a soft sub-octave cushion and faint distant echo through a gentle
 * low-pass filter. Every arriving news item produces one distinct beep; when
 * multiple items arrive in the same moment (e.g. 10 in a batch), they are
 * micro-staggered on AudioContext time so all 10 play cleanly in sequence
 * without clipping or overlapping into noise.
 */

const STORAGE_KEY = "dor.chime.muted";
/** Stagger between consecutive submarine beeps when multiple news items arrive together. */
export const SONAR_STAGGER_S = 0.115;

/**
 * Calm, warm underwater sonar tones (Hz) in the low-mid register (B3–E4) so
 * even a rhythmic sequence of beeps feels pleasant rather than piercing.
 */
const CATEGORY_ROOTS_HZ: readonly number[] = [
  293.66, // 0 Other: D4
  261.63, // 1 Conflict: C4 (deep, calm)
  293.66, // 2 Politics: D4
  311.13, // 3 Economy: Eb4
  329.63, // 4 Tech: E4
  293.66, // 5 Climate: D4
  246.94, // 6 Disaster: B3 (deepest)
  293.66, // 7 Health: D4
  329.63, // 8 Science: E4
  311.13, // 9 Sports: Eb4
  293.66, // 10 Culture: D4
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
  private nextSlotTime = 0;
  private unlockInstalled = false;

  constructor(options?: { muted?: boolean }) {
    this.muted = options?.muted ?? readStoredChimeMuted();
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
   * Schedule one subtle submarine-sonar beep for an arriving news item.
   * Multiple calls at the same moment are cleanly staggered by SONAR_STAGGER_S
   * so N arrivals produce N distinct, musical beeps.
   */
  play(category = 0, options?: { force?: boolean }): boolean {
    if (this.muted) return false;
    const ctx = this.ensureContext();
    if (!ctx) return false;
    if (ctx.state === "suspended") {
      void ctx.resume().catch(() => {});
      if (!options?.force) return false;
    }
    const baseHz =
      CATEGORY_ROOTS_HZ[Math.max(0, Math.min(CATEGORY_ROOTS_HZ.length - 1, category))] ?? 293.66;
    const earliest = ctx.currentTime + 0.008;
    const startAt = Math.max(earliest, this.nextSlotTime);
    this.nextSlotTime = startAt + SONAR_STAGGER_S;
    this.scheduleSonarPulse(ctx, baseHz, startAt);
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

  private scheduleSonarPulse(ctx: AudioContext, baseHz: number, t0: number): void {
    // Warm underwater acoustic low-pass filter so there is zero metallic harshness.
    const filter = ctx.createBiquadFilter();
    filter.type = "lowpass";
    filter.frequency.setValueAtTime(760, t0);
    filter.Q.setValueAtTime(1.1, t0);

    const master = ctx.createGain();
    master.gain.setValueAtTime(0.052, t0);
    filter.connect(master);
    master.connect(ctx.destination);

    // 1. Primary liquid submarine beep: soft rounded attack, crisp smooth decay.
    this.sonarVoice(ctx, filter, baseHz, t0, 0.016, 0.34, 0.85, baseHz * 0.992);

    // 2. Subtle warm sub-octave body for velvet depth.
    this.sonarVoice(ctx, filter, baseHz * 0.5, t0, 0.022, 0.24, 0.32, baseHz * 0.5);

    // 3. Faint distant acoustic echo (~150 ms later).
    this.sonarVoice(ctx, filter, baseHz, t0 + 0.15, 0.02, 0.28, 0.16, baseHz * 0.99);
  }

  private sonarVoice(
    ctx: AudioContext,
    target: AudioNode,
    startHz: number,
    start: number,
    attack: number,
    duration: number,
    level: number,
    endHz: number,
  ): void {
    const env = ctx.createGain();
    env.gain.setValueAtTime(0.0001, start);
    env.gain.linearRampToValueAtTime(level, start + attack);
    env.gain.exponentialRampToValueAtTime(0.0001, start + duration);
    env.connect(target);

    const osc = ctx.createOscillator();
    osc.type = "sine";
    osc.frequency.setValueAtTime(startHz, start);
    if (endHz !== startHz) {
      osc.frequency.exponentialRampToValueAtTime(endHz, start + duration);
    }
    osc.connect(env);
    osc.start(start);
    osc.stop(start + duration + 0.025);
  }
}

export const newsChime = new NewsChime();
