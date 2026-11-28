import type { ConnectionState } from "../worker/messages";

/** Short status copy shared by the topbar chip and the reconnect pill. */
export function connectionLabel(state: ConnectionState): string {
  switch (state) {
    case "online":
      return "LIVE";
    case "connecting":
      return "CONNECTING";
    case "reconnecting":
      return "RECONNECTING";
    default:
      return "OFFLINE";
  }
}

export type ConnectionStatusCopy = {
  title: string;
  body: string;
};

/** Empty-wire and empty-stage copy derived from the same connection label. */
export function connectionStatusCopy(state: ConnectionState): ConnectionStatusCopy {
  const label = connectionLabel(state).toLowerCase();
  switch (state) {
    case "online":
      return {
        title: "Listening",
        body: "Waiting for the first article. Articles appear as sources publish.",
      };
    case "connecting":
      return {
        title: `Connection to Dor ${label}`,
        body: "Connecting to Dor. Articles appear as sources publish.",
      };
    case "reconnecting":
      return {
        title: `Connection to Dor ${label}`,
        body: "The connection to Dor is reconnecting. Existing articles stay in place.",
      };
    default:
      return {
        title: `Connection to Dor ${label}`,
        body: "The connection to Dor is offline. Existing articles stay in place.",
      };
  }
}
