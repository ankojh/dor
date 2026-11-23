import type { WireRow } from "../gen/dor/v1/dor_pb";

export function validCoordinates(lng: number, lat: number): boolean {
  return Number.isFinite(lng) && Number.isFinite(lat) &&
    lng >= -180 && lng <= 180 && lat >= -90 && lat <= 90;
}

/** Protobuf's absent doubles are zero; only located makes them authoritative. */
export function wireLocation(row: WireRow): { lng: number; lat: number } | null {
  return row.located && validCoordinates(row.lon, row.lat)
    ? { lng: row.lon, lat: row.lat }
    : null;
}
