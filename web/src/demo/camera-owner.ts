export type CameraOwnerKind = "tour" | "follow";

type Claim = {
  readonly token: number;
  readonly owner: CameraOwnerKind;
  readonly onCancel: () => void;
};

/**
 * Shared camera-ownership arbiter for autopilot modes (tour and follow-arrival).
 * Only one autopilot owns the camera at a time: claiming ownership cancels the
 * previous owner before the new owner starts moving the camera.
 */
export type CameraOwner = {
  /** Current autopilot owner, or null when the user owns the camera. */
  current(): CameraOwnerKind | null;
  /**
   * Claim ownership for `owner`, cancelling any existing owner first.
   * Returns a release callback that clears ownership only if this claim is still active.
   */
  claim(owner: CameraOwnerKind, onCancel: () => void): () => void;
  /** Release ownership if `owner` currently holds it. */
  release(owner: CameraOwnerKind): void;
  /** Cancel whoever currently owns the camera, if any. */
  cancelCurrent(): void;
};

export function createCameraOwner(): CameraOwner {
  let active: Claim | null = null;
  let nextToken = 1;

  const current = (): CameraOwnerKind | null => active?.owner ?? null;

  const claim = (owner: CameraOwnerKind, onCancel: () => void): (() => void) => {
    const previous = active;
    const token = nextToken++;
    active = { token, owner, onCancel };
    if (previous) {
      previous.onCancel();
    }
    return () => {
      if (active?.token === token) {
        active = null;
      }
    };
  };

  const release = (owner: CameraOwnerKind): void => {
    if (active?.owner === owner) {
      active = null;
    }
  };

  const cancelCurrent = (): void => {
    const previous = active;
    active = null;
    if (previous) {
      previous.onCancel();
    }
  };

  return { current, claim, release, cancelCurrent };
}
