/** Display-only local time. Epochs, API ISO fields, ordering and TTLs stay unchanged. */
type DisplayFormatters = {
  key: string;
  timeZone: string;
  clock: Intl.DateTimeFormat;
  compactClock: Intl.DateTimeFormat;
  compactDate: Intl.DateTimeFormat;
  date: Intl.DateTimeFormat;
  dateWithYear: Intl.DateTimeFormat;
  day: Intl.DateTimeFormat;
  full: Intl.DateTimeFormat;
  zone: Intl.DateTimeFormat;
};

let cached: DisplayFormatters | undefined;

/** Re-read the browser environment on focus/visibility, never on every row. */
export function refreshDisplayTimeEnvironment(): boolean {
  const locales = typeof navigator === "undefined" ? undefined : [...navigator.languages];
  const resolved = new Intl.DateTimeFormat(locales).resolvedOptions();
  const timeZone = resolved.timeZone;
  const key = JSON.stringify([locales, resolved.locale, timeZone]);
  if (cached?.key === key) return false;
  const format = (options: Intl.DateTimeFormatOptions) =>
    new Intl.DateTimeFormat(locales, { ...options, timeZone });
  cached = {
    key,
    timeZone,
    compactClock: format({ hour: "numeric", minute: "2-digit" }),
    compactDate: format({ day: "numeric", month: "short" }),
    clock: format({ hour: "2-digit", minute: "2-digit", second: "2-digit" }),
    date: format({ month: "short", day: "numeric" }),
    dateWithYear: format({ year: "numeric", month: "short", day: "numeric" }),
    // A calendar-day key must use this zone too; UTC slices miss local midnight.
    day: format({ year: "numeric", month: "numeric", day: "numeric" }),
    full: format({
      year: "numeric",
      month: "long",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      timeZoneName: "short",
    }),
    zone: format({ timeZoneName: "short" }),
  };
  return true;
}

function formatters(): DisplayFormatters {
  if (!cached) refreshDisplayTimeEnvironment();
  return cached!;
}

/** Zero is the protocol's unknown time, not a request to display January 1970. */
function validTime(ms: number): boolean {
  return Number.isFinite(ms) && ms > 0 && ms <= 8.64e15;
}

export function localClock(ms: number): string {
  return validTime(ms) ? formatters().clock.format(ms) : "—";
}

/** Compact local time, with a local date whenever the instant isn't today. */
export function localTime(ms: number, referenceMs = Date.now()): string {
  if (!validTime(ms)) return "—";
  const f = formatters();
  const clock = f.clock.format(ms);
  if (validTime(referenceMs) && f.day.format(ms) === f.day.format(referenceMs)) return clock;
  const year = (at: number) => f.day.formatToParts(at).find((part) => part.type === "year")?.value;
  const date = validTime(referenceMs) && year(ms) === year(referenceMs) ? f.date : f.dateWithYear;
  return `${date.format(ms)} · ${clock}`;
}

/** Includes the date-specific DST abbreviation/offset and the resolved IANA zone. */
export function localDateTime(ms: number): string {
  if (!validTime(ms)) return "Time unavailable";
  const f = formatters();
  return `${f.full.format(ms)} (${f.timeZone})`;
}

export function localZone(ms: number): string {
  if (!validTime(ms)) return "Local";
  const f = formatters();
  return f.zone.formatToParts(ms).find((part) => part.type === "timeZoneName")?.value ?? f.timeZone;
}

/** Minute precision for history rows; zone belongs in the surrounding header. */
export function compactTime(ms: number, referenceMs = Date.now()): string {
  if (!validTime(ms)) return "—";
  const f = formatters();
  const clock = f.compactClock.format(ms);
  if (validTime(referenceMs) && f.day.format(ms) === f.day.format(referenceMs)) return clock;
  const parts = f.compactDate.formatToParts(ms);
  const day = parts.find((part) => part.type === "day")?.value;
  const month = parts.find((part) => part.type === "month")?.value;
  return `${day} ${month}, ${clock}`;
}
