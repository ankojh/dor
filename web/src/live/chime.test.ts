import { afterEach, describe, expect, it, vi } from "vitest";
import { MIN_CHIME_GAP_MS, NewsChime } from "./chime";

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

  it("plays a two-note chime when unmuted and coalesces rapid bursts", () => {
    (globalThis as Record<string, unknown>).AudioContext = FakeAudioContext;

    let clock = 10_000;
    const chime = new NewsChime({ muted: false, now: () => clock });
    expect(chime.play(1)).toBe(true);
    const fakeCtx = createdContexts[0];
    expect(fakeCtx).toBeDefined();
    // 2 notes × (fundamental + shimmer harmonic) = 4 oscillators
    expect(fakeCtx!.oscillators.length).toBe(4);

    // Inside burst-coalesce window: suppressed
    clock += MIN_CHIME_GAP_MS - 10;
    expect(chime.play(2)).toBe(false);
    expect(fakeCtx!.oscillators.length).toBe(4);

    // Past burst-coalesce window: plays again
    clock += 20;
    expect(chime.play(3)).toBe(true);
    expect(fakeCtx!.oscillators.length).toBe(8);
  });

  it("stays silent when muted and resumes cleanly when unmuted", () => {
    (globalThis as Record<string, unknown>).AudioContext = FakeAudioContext;
    let clock = 20_000;
    const chime = new NewsChime({ muted: true, now: () => clock });
    expect(chime.play(0)).toBe(false);
    chime.setMuted(false);
    expect(chime.isMuted()).toBe(false);
    clock += MIN_CHIME_GAP_MS;
    expect(chime.play(0)).toBe(true);
  });
});
