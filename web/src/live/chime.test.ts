import { afterEach, describe, expect, it, vi } from "vitest";
import { NewsChime, SONAR_STAGGER_S } from "./chime";

class FakeParam {
  setValueAtTime = vi.fn();
  linearRampToValueAtTime = vi.fn();
  exponentialRampToValueAtTime = vi.fn();
}

class FakeNode {
  connect = vi.fn();
  gain = new FakeParam();
  frequency = new FakeParam();
  Q = new FakeParam();
  type = "";
  start = vi.fn();
  stop = vi.fn();
}

const createdContexts: FakeAudioContext[] = [];

class FakeAudioContext {
  state: AudioContextState = "running";
  currentTime = 1.0;
  destination = new FakeNode();
  oscillators: FakeNode[] = [];
  constructor() {
    createdContexts.push(this);
  }
  resume = vi.fn(async () => {
    this.state = "running";
  });
  createBiquadFilter = vi.fn(() => new FakeNode());
  createGain = vi.fn(() => new FakeNode());
  createOscillator = vi.fn(() => {
    const osc = new FakeNode();
    this.oscillators.push(osc);
    return osc;
  });
}

describe("NewsChime", () => {
  const originalAudioContext = (globalThis as Record<string, unknown>).AudioContext;

  afterEach(() => {
    createdContexts.length = 0;
    if (originalAudioContext === undefined) {
      delete (globalThis as Record<string, unknown>).AudioContext;
    } else {
      (globalThis as Record<string, unknown>).AudioContext = originalAudioContext;
    }
  });

  it("plays one staggered submarine sonar beep for every arriving news item", () => {
    (globalThis as Record<string, unknown>).AudioContext = FakeAudioContext;

    const chime = new NewsChime({ muted: false });
    // 10 news items arriving in the same moment -> 10 distinct staggered sonar pulses
    for (let i = 0; i < 10; i++) {
      expect(chime.play(i % 6)).toBe(true);
    }
    const fakeCtx = createdContexts[0];
    expect(fakeCtx).toBeDefined();
    // 10 pulses × 3 pure-sine voices (primary + sub-octave + soft echo) = 30 oscillators
    expect(fakeCtx!.oscillators.length).toBe(30);
    expect(fakeCtx!.oscillators.every((osc) => osc.type === "sine")).toBe(true);

    // Each primary voice starts SONAR_STAGGER_S after the previous one
    const firstStart = fakeCtx!.oscillators[0]!.start.mock.calls[0]![0] as number;
    const secondStart = fakeCtx!.oscillators[3]!.start.mock.calls[0]![0] as number;
    const tenthStart = fakeCtx!.oscillators[27]!.start.mock.calls[0]![0] as number;
    expect(secondStart - firstStart).toBeCloseTo(SONAR_STAGGER_S, 4);
    expect(tenthStart - firstStart).toBeCloseTo(SONAR_STAGGER_S * 9, 4);
  });

  it("stays silent when muted and resumes cleanly when unmuted", () => {
    (globalThis as Record<string, unknown>).AudioContext = FakeAudioContext;
    const chime = new NewsChime({ muted: true });
    expect(chime.play(0)).toBe(false);
    chime.setMuted(false);
    expect(chime.isMuted()).toBe(false);
    expect(chime.play(0)).toBe(true);
  });
});
