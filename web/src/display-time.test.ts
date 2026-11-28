import { describe, expect, it } from "vitest";
import { compactTime } from "./display-time";

describe("compact history times", () => {
  const at = new Date(2026, 10, 28, 14, 52, 54).getTime();
  const clock = new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit" }).format(at);

  it("shows only a minute-precision clock on the same local day", () => {
    expect(compactTime(at, new Date(2026, 10, 28, 23, 59).getTime())).toBe(clock);
  });

  it("adds day and month across local midnight", () => {
    const month = new Intl.DateTimeFormat(undefined, { month: "short" }).format(at);
    expect(compactTime(at, new Date(2026, 10, 29, 0, 1).getTime())).toBe(`28 ${month}, ${clock}`);
  });

  it("keeps unknown times unknown", () => {
    expect(compactTime(0, at)).toBe("—");
    expect(compactTime(Number.NaN, at)).toBe("—");
  });
});
