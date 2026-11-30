import { ARC_VISIBILITY_GLSL } from "../arc-hit";
/**
 * GLSL for the custom WebGL layer.
 *
 * Projection comes from MapLibre v5's `shaderData.vertexShaderPrelude` and
 * `defaultProjectionData`: `projectTile` / `projectTileWithElevation` handle
 * globe, mercator and the transition between them on the same sphere MapLibre
 * draws, so our pins cannot drift from the basemap.
 *
 * At street zoom the globe has already switched to mercator and the prelude
 * input is absolute mercator 0..1, which float32 cannot resolve to a pixel at
 * z 17+. There we use the anchor path instead: shader positions are split into
 * a coarse multiple of 1/8192 plus a residual, the camera anchor is split the
 * same way, and the difference is multiplied by a double-precision anchor
 * matrix. Nothing large is subtracted in float32, so pins stay sub-pixel.
 */

import {
  ARC_GLOW_WIDTH_SCALE,
  ARC_MIN_STRENGTH,
  ARC_OPACITY_MAX,
  ARC_OPACITY_MIN,
  ARC_PULSE_1,
  ARC_PULSE_2,
  ARC_SECOND_ALPHA_SCALE,
  ARC_SECOND_WIDTH_SCALE,
  ARC_WIDTH_MAX,
  ARC_WIDTH_MIN,
  DEFAULT_STRENGTH_FLOOR,
  DOT_GPU_BASE,
  DOT_GPU_SCALE,
  FOCUS_AMBIENT_ALPHA,
  FOCUS_FADE_SECONDS,
  FOCUS_FOCUSED_ALPHA,
  FOCUS_LINKED_ALPHA,
  FOCUS_OFF_THREAD_ALPHA,
  FOCUS_SECOND_ALPHA,
} from "../encoding";
import {
  RIPPLE_FLASH_ALPHA,
  RIPPLE_FLASH_SECONDS,
  RIPPLE_LIFETIME_SECONDS,
  RIPPLE_PULSE_SECONDS,
  RIPPLE_OFF_THREAD_DIM,
} from "../ripples";

/**
 * One source of truth for encoding literals used in GLSL. Changing the plan's
 * thresholds in encoding.ts changes the shaders too.
 */
export const GLSL_CONSTANTS = `#define DOR_FOCUS_FADE ${FOCUS_FADE_SECONDS.toFixed(3)}
#define DOR_MIN_STRENGTH ${ARC_MIN_STRENGTH.toFixed(3)}
#define DOR_FLOOR ${DEFAULT_STRENGTH_FLOOR.toFixed(3)}
#define DOR_FOCUSED_ALPHA ${FOCUS_FOCUSED_ALPHA.toFixed(3)}
#define DOR_LINKED_ALPHA ${FOCUS_LINKED_ALPHA.toFixed(3)}
#define DOR_AMBIENT_ALPHA ${FOCUS_AMBIENT_ALPHA.toFixed(3)}
#define DOR_SECOND_ALPHA ${FOCUS_SECOND_ALPHA.toFixed(3)}
#define DOR_OFF_THREAD_ALPHA ${FOCUS_OFF_THREAD_ALPHA.toFixed(3)}
#define DOR_ARC_WIDTH_MIN ${ARC_WIDTH_MIN.toFixed(3)}
#define DOR_ARC_WIDTH_SPAN ${(ARC_WIDTH_MAX - ARC_WIDTH_MIN).toFixed(3)}
#define DOR_ARC_OPACITY_MIN ${ARC_OPACITY_MIN.toFixed(3)}
#define DOR_ARC_OPACITY_SPAN ${(ARC_OPACITY_MAX - ARC_OPACITY_MIN).toFixed(3)}
#define DOR_ARC_SECOND_WIDTH ${ARC_SECOND_WIDTH_SCALE.toFixed(3)}
#define DOR_ARC_SECOND_ALPHA ${ARC_SECOND_ALPHA_SCALE.toFixed(3)}
#define DOR_ARC_GLOW_WIDTH ${ARC_GLOW_WIDTH_SCALE.toFixed(3)}
#define DOR_DOT_BASE ${DOT_GPU_BASE.toFixed(3)}
#define DOR_DOT_SCALE ${DOT_GPU_SCALE.toFixed(3)}
#define DOR_PULSE_1 ${ARC_PULSE_1.toFixed(3)}
#define DOR_PULSE_2 ${ARC_PULSE_2.toFixed(3)}
#define DOR_RIPPLE_LIFE ${RIPPLE_LIFETIME_SECONDS.toFixed(3)}
#define DOR_RIPPLE_PULSE ${RIPPLE_PULSE_SECONDS.toFixed(3)}
#define DOR_RIPPLE_FLASH ${RIPPLE_FLASH_SECONDS.toFixed(3)}
#define DOR_RIPPLE_DIM ${RIPPLE_OFF_THREAD_DIM.toFixed(3)}
#define DOR_RIPPLE_FLASH_ALPHA ${RIPPLE_FLASH_ALPHA.toFixed(3)}
`;

export const COMMON_HEADER = /* glsl */ `#version 300 es
precision highp float;
precision highp sampler2D;
${GLSL_CONSTANTS}

uniform float uGlobe;
uniform float uZoom;
uniform mat4 uAnchorMatrix;
uniform vec2 uAnchorHi;
uniform vec2 uAnchorLo;
uniform vec2 uViewport;
uniform vec2 uCameraCenter;
uniform float uTime;
uniform float uFocusAt;
uniform float uStoryTexWidth;
uniform float uLinkTexWidth;
uniform float uHasFocus;
uniform float uFloor;
uniform float uDropGlow;
uniform float uDropPulses;
uniform float uDropThematic;
uniform float uHeatOn;

vec4 dorProject(vec2 hi, vec2 lo, float elevation) {
  if (uGlobe > 0.5) {
    return projectTileWithElevation(hi + lo, elevation);
  }
  // Mercator custom-layer z is conformal mercator units, not metres; the
  // surface lift only matters on the globe, so flatten it here.
  vec2 delta = (hi - uAnchorHi) + (lo - uAnchorLo);
  return uAnchorMatrix * vec4(delta, 0.0, 1.0);
}

ivec2 dorTexel(float index, float width) {
  int i = int(index);
  int w = max(1, int(width));
  return ivec2(i % w, i / w);
}

bool dorClipped(vec4 clip) {
  if (clip.w == 0.0) return true;
  if (uGlobe > 0.5) {
    float ndcZ = clip.z / clip.w;
    return ndcZ < -1.0 || ndcZ > 1.0;
  }
  return false;
}

float dorFocusOpacity(float state) {
  if (state > 1.5 && state < 2.5) return DOR_FOCUSED_ALPHA;
  if (state > 0.5 && state < 1.5) return DOR_LINKED_ALPHA;
  if (state > 2.5) return DOR_SECOND_ALPHA;
  // Ambient stories do not get a per-instance focus texel, so the global
  // off-thread dim must fade too (200 ms, plan §4). A focus toggle is the only
  // transition; switching story while focused leaves the level at its target.
  float target = uHasFocus;
  float start = 1.0 - target;
  float level = mix(start, target, clamp((uTime - uFocusAt) / DOR_FOCUS_FADE, 0.0, 1.0));
  return mix(1.0, DOR_AMBIENT_ALPHA, level);
}

${ARC_VISIBILITY_GLSL}
`;

export const DOT_VERT = /* glsl */ `${COMMON_HEADER}
layout(location = 0) in vec2 aMercHi;
layout(location = 1) in vec2 aMercLo;
layout(location = 2) in float aIndex;
layout(location = 3) in vec3 aColor;
layout(location = 4) in vec2 aCorner;

uniform sampler2D uStoryTex;
uniform sampler2D uFocusTex;

out vec2 vLocal;
out float vRadius;
out float vAlpha;
out float vHeat;
out float vPhase;
out float vFocused;
out float vLive;
out vec3 vColor;

void main() {
  vec4 story = texelFetch(uStoryTex, dorTexel(aIndex, uStoryTexWidth), 0);
  vec4 focus = texelFetch(uFocusTex, dorTexel(aIndex, uStoryTexWidth), 0);
  float state = focus.x;
  float prev = focus.y;
  float fade = clamp((uTime - focus.z) / DOR_FOCUS_FADE, 0.0, 1.0);
  float alpha = mix(dorFocusOpacity(prev), dorFocusOpacity(state), fade);
  alpha *= focus.w > 0.5 ? 0.12 : 1.0;

  float radius = (DOR_DOT_BASE + DOR_DOT_SCALE * story.x) *
    mix(0.64, 1.28, smoothstep(1.2, 8.0, uZoom));
  float focused = step(1.5, state) * step(state, 2.5);
  float quad = max(radius * 1.7 + 4.0, radius + focused * 18.0);
  // World view: keep the hot stories, fade the long tail so 5k dots do not
  // turn the globe into a white ball.
  float lowZoom = 1.0 - smoothstep(2.5, 6.0, uZoom);
  float heat = story.y * uHeatOn;
  alpha *= mix(1.0, 0.72 + 0.28 * smoothstep(0.15, 0.55, heat), lowZoom);
  // Stories cool slowly; a brand-new story fades in over ~1.2 s.
  float storyAge = max(0.0, uTime - story.z);
  alpha *= mix(0.72, 1.0, exp(-storyAge / 3600.0));
  alpha *= mix(0.25, 1.0, smoothstep(0.0, 1.2, storyAge));

  vec4 clip = dorProject(aMercHi, aMercLo, 4.0);
  // story.x is the size factor; a freed runtime slot is zero.
  if (story.x <= 0.001 || dorClipped(clip) || alpha < 0.004) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }
  vec2 ndc = clip.xy / clip.w;
  gl_Position = vec4(ndc + aCorner * quad * 2.0 / uViewport, clip.z / clip.w, 1.0);

  vLocal = aCorner * quad;
  vRadius = radius;
  vAlpha = alpha;
  vHeat = heat;
  vPhase = fract(sin(aIndex * 12.9898) * 43758.5453);
  vFocused = focused;
  vLive = exp(-max(0.0, uTime - story.z) / 6.0);
  vColor = aColor;
}
`;

export const DOT_FRAG = /* glsl */ `#version 300 es
precision highp float;
${GLSL_CONSTANTS}

uniform float uTime;
uniform float uDropGlow;

in vec2 vLocal;
in float vRadius;
in float vAlpha;
in float vHeat;
in float vPhase;
in float vFocused;
in float vLive;
in vec3 vColor;

out vec4 outColor;

void main() {
  float d = length(vLocal);
  float r = vRadius;
  float core = 1.0 - smoothstep(r - 1.0, r + 0.8, d);
  float white = 1.0 - smoothstep(0.0, r * 0.3, d);
  float glow = exp(-max(0.0, d - r) / (r * 0.45 + 1.4));
  float phase = fract(uTime * 0.45 + vPhase);
  float ringRadius = r + phase * (4.0 + 6.0 * vHeat);
  float ring = (1.0 - smoothstep(0.6, 1.6, abs(d - ringRadius))) * (1.0 - phase);

  float bracket = 0.0;
  if (vFocused > 0.5) {
    vec2 q = abs(vLocal);
    float b = r + 13.0;
    float horizontal =
      step(b - 9.0, q.x) * step(q.x, b) * step(b - 1.2, q.y) * step(q.y, b + 1.2);
    float vertical =
      step(b - 1.2, q.x) * step(q.x, b + 1.2) * step(b - 9.0, q.y) * step(q.y, b);
    bracket = max(horizontal, vertical);
  }

  float alpha =
    core * vAlpha * 0.98 +
    white * vAlpha * 0.88 +
    glow * 0.22 * vAlpha * (1.0 - uDropGlow) +
    ring * 0.26 * vLive * vAlpha +
    bracket * 0.92;
  if (alpha < 0.004) discard;

  vec3 color = mix(vColor, vec3(1.0), white * 0.9 + bracket * 0.9);
  // Additive-ish glow: keep the core opaque, let halo contribute light.
  outColor = vec4(color, min(1.0, alpha));
}
`;

export const ARC_VERT = /* glsl */ `${COMMON_HEADER}
layout(location = 0) in vec2 aStartHi;
layout(location = 1) in vec2 aStartLo;
layout(location = 2) in vec2 aEndHi;
layout(location = 3) in vec2 aEndLo;
layout(location = 4) in float aStartElev;
layout(location = 5) in float aEndElev;
layout(location = 6) in float aT0;
layout(location = 7) in float aT1;
layout(location = 8) in float aLink;
layout(location = 9) in float aType;
layout(location = 10) in vec2 aCorner;
layout(location = 11) in float aArcLength;

uniform sampler2D uArcFocusTex;
uniform sampler2D uArcDirTex;
uniform vec3 uLinkColors[3];
uniform vec2 uArrivalPulses[64];
uniform float uReducedMotion;
uniform float uHoverLink;

out float vSidePx;
out float vCorePx;
out float vT;
out float vAlpha;
out float vStrength;
out float vType;
out float vDashed;
out float vAnimate;
out float vArrivalAge;
out float vDirection;
out float vSeed;
out float vFocused;
out float vHovered;
out vec3 vColor;

void main() {
  vec4 focus = texelFetch(uArcFocusTex, dorTexel(aLink, uLinkTexWidth), 0);
  float direction = texelFetch(uArcDirTex, dorTexel(aLink, uLinkTexWidth), 0).x;
  float state = focus.x;
  float strength = abs(focus.w);
  float alpha = dorArcVisibility(aArcLength, aType, focus);
  float second = step(2.5, state);
  float focused = step(0.5, state) * (1.0 - second);
  // Keep visual focus on story points: dotted/thematic/partial arcs stay whisper-thin,
  // strong direct relationships read somewhat thicker, and hovering any arc boosts it boldly.
  float hovered = step(0.0, uHoverLink) * (1.0 - step(0.5, abs(aLink - uHoverLink)));
  float isDotted = max(step(1.5, aType), 1.0 - step(0.30, strength));
  float dottedWidth = mix(0.55, 0.95, focused);
  float strongWidth = mix(0.95, 1.85, smoothstep(0.30, 0.78, strength)) *
    mix(1.0, 1.28, focused);
  float baseWidth = mix(strongWidth, dottedWidth, isDotted) *
    mix(1.0, DOR_ARC_SECOND_WIDTH, second);
  float hoverWidth = max(baseWidth * 2.1, mix(3.1, 2.35, isDotted));
  float width = mix(baseWidth, hoverWidth, hovered);

  vec4 c0 = dorProject(aStartHi, aStartLo, aStartElev);
  vec4 c1 = dorProject(aEndHi, aEndLo, aEndElev);
  if (dorClipped(c0) || dorClipped(c1)) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }

  vec2 scr0 = (c0.xy / c0.w) * 0.5 * uViewport;
  vec2 scr1 = (c1.xy / c1.w) * 0.5 * uViewport;
  vec2 dir = scr1 - scr0;
  float len = length(dir);
  if (alpha < 0.004) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }
  vec2 normal = len > 0.001 ? vec2(-dir.y, dir.x) / len : vec2(0.0, 1.0);
  float baseGlowWidth = mix(
    max(width * 1.45 + 1.8, width + 3.2),
    width + 2.0,
    isDotted
  );
  float glowWidth = mix(baseGlowWidth, max(width * 2.4 + 4.5, 11.5), hovered);
  vec2 base = mix(scr0, scr1, aCorner.x);
  vec2 pos = base + normal * aCorner.y * glowWidth * 0.5;
  vec4 clip = mix(c0, c1, aCorner.x);
  gl_Position = vec4(pos / (0.5 * uViewport) * clip.w, clip.z, clip.w);

  vSidePx = aCorner.y * glowWidth * 0.5;
  vCorePx = width;
  vT = mix(aT0, aT1, aCorner.x);
  vAlpha = alpha;
  vStrength = strength;
  vType = aType;
  vDashed = step(1.5, aType);
  vDirection = direction;
  vFocused = focused;
  vHovered = hovered;
  vArrivalAge = -1.0;
  for (int eventIndex = 0; eventIndex < 64; eventIndex++) {
    if (uArrivalPulses[eventIndex].x == aLink) vArrivalAge = uTime - uArrivalPulses[eventIndex].y;
  }
  vAnimate = step(0.0, focus.w) * (1.0 - uDropPulses) * (1.0 - uReducedMotion);
  vSeed = fract(sin(aLink * 3.71) * 43758.5453);
  vColor = uLinkColors[int(aType)];
}
`;

export const ARC_FRAG = /* glsl */ `#version 300 es
precision highp float;
${GLSL_CONSTANTS}

uniform float uTime;
uniform float uDropGlow;

in float vSidePx;
in float vCorePx;
in float vT;
in float vAlpha;
in float vStrength;
in float vType;
in float vDashed;
in float vAnimate;
in float vArrivalAge;
in float vDirection;
in float vSeed;
in float vFocused;
in float vHovered;
in vec3 vColor;

out vec4 outColor;

void main() {
  float d = abs(vSidePx);
  float isDotted = max(vDashed, 1.0 - step(0.30, vStrength));
  float halfCore = max(0.28, vCorePx * 0.5);
  float feather = mix(mix(0.6, 0.45, isDotted), 0.75, vHovered);
  float core = 1.0 - smoothstep(max(0.0, halfCore - 0.35), halfCore + feather, d);
  float glowDecay = mix(halfCore + mix(1.8, 0.9, isDotted), halfCore + 3.4, vHovered);
  float glowStrength = mix(mix(0.24 + 0.28 * vStrength, 0.08, isDotted), 0.85, vHovered);
  float glow = exp(-max(0.0, d - halfCore) / glowDecay) * glowStrength * (1.0 - uDropGlow);

  // Keep points as the primary focal point: rest-state arcs stay quiet and unobtrusive
  // (especially dotted/thematic lines), stepping up when focused, and popping boldly on hover.
  float restScale = mix(
    mix(0.42, 0.64, smoothstep(0.30, 0.75, vStrength)),
    0.26,
    isDotted
  );
  float focusScale = mix(1.0, 0.76, isDotted);
  float visAlpha = mix(clamp(vAlpha * mix(restScale, focusScale, vFocused), 0.0, 1.0), 1.0, vHovered);
  float baseLine = (core * mix(0.92, 1.0, vHovered) + glow * mix(0.38, 0.78, vHovered)) * visAlpha;

  // Pattern encodes relationship kind & partial vs direct strength:
  // - Thematic (cyan): clean marching dashes
  // - Partial Causal/Reaction (< 0.30): softly segmented / dotted-bridge line
  // - Related / Strong Causal & Reaction (>= 0.30): continuous luminous arc
  float pattern = 1.0;
  float along = vDirection > 0.5 && vDirection < 1.5 ? 1.0 - vT : vT;
  if (vDashed > 0.5) {
    float march = vAnimate > 0.5 ? uTime * 0.32 : 0.0;
    float f = fract(along * 32.0 - march + vSeed);
    float dash = smoothstep(0.04, 0.14, f) * (1.0 - smoothstep(0.52, 0.62, f));
    pattern = dash;
  } else if (vStrength < 0.30) {
    // Partially related causal/reaction: unmistakable segmented rhythm with soft bridge.
    float drift = vAnimate > 0.5 ? uTime * 0.16 : 0.0;
    float f = fract(along * 26.0 - drift + vSeed);
    float seg = smoothstep(0.04, 0.14, f) * (1.0 - smoothstep(0.54, 0.66, f));
    pattern = mix(0.24, 1.0, seg);
  }

  float alpha = baseLine * pattern;

  // Tasteful continuous animation (off when reduced-motion or pulses dropped):
  float flow = 0.0;
  float shimmer = 0.0;
  if (vAnimate > 0.5) {
    if (vDashed < 0.5 && vDirection < 1.5) {
      // Directed Causal (amber) or Reaction (magenta): calm traveling light bead(s)
      float speed = vType < 0.5
        ? mix(0.18, 0.30, vStrength)
        : mix(0.22, 0.36, vStrength);
      float head1 = fract(uTime * speed + vSeed);
      float dist1 = fract(head1 - along);
      // Soft comet tail behind the traveling light head
      float tailLen = vType < 0.5 ? 0.11 : 0.15;
      float bead1 = exp(-dist1 / tailLen) * smoothstep(0.0, 0.015, dist1 + 0.008) * step(dist1, 0.24);
      float bead2 = 0.0;
      if (vStrength >= 0.45) {
        float head2 = fract(head1 + 0.5);
        float dist2 = fract(head2 - along);
        bead2 = exp(-dist2 / tailLen) * smoothstep(0.0, 0.015, dist2 + 0.008) * step(dist2, 0.24);
      }
      float bead = max(bead1, bead2);
      float radial = 1.0 - smoothstep(0.0, halfCore + 2.4, d);
      flow = bead * radial * mix(0.48, 0.92, smoothstep(0.15, 0.70, vStrength)) * visAlpha;
    } else {
      // Mutual / unclear direction or thematic: gentle breathing shimmer along the arc
      float wave = 0.5 + 0.5 * sin(vT * 11.0 - uTime * 1.45 + vSeed * 6.28318);
      shimmer = wave * core * 0.28 * visAlpha * pattern;
    }
  }

  // Brand-new link arrival sweep (2.2s highlight)
  float arrival = 0.0;
  if (vAnimate > 0.5 && vArrivalAge >= 0.0 && vArrivalAge <= 2.2) {
    float sweep = vArrivalAge / 2.2;
    float delta = abs(along - sweep);
    arrival = (1.0 - smoothstep(0.006, 0.045, delta)) *
      (1.0 - smoothstep(0.0, halfCore + 3.0, d)) * visAlpha;
  }

  float highlight = clamp(flow + shimmer + arrival, 0.0, 1.0);
  // Taper subtly right at endpoints so arcs seat cleanly into story dots
  float endFade = smoothstep(0.0, 0.03, vT) * smoothstep(1.0, 0.97, vT);
  float restHighlight = mix(0.42, 0.22, isDotted);
  float hlScale = mix(mix(restHighlight, 0.95, vFocused), 1.0, vHovered);
  alpha = max(alpha, highlight * hlScale) * endFade;
  if (alpha < 0.004) discard;

  vec3 highlightTint = vType < 0.5
    ? vec3(1.0, 0.96, 0.86)
    : vType < 1.5
      ? vec3(1.0, 0.90, 0.98)
      : vec3(0.88, 0.99, 1.0);
  vec3 color = mix(vColor, highlightTint, clamp(highlight * 0.85 + core * (0.18 + 0.36 * vHovered), 0.0, 0.96));
  outColor = vec4(color, min(1.0, alpha));
}
`;

export const RIPPLE_VERT = /* glsl */ `${COMMON_HEADER}
layout(location = 0) in vec2 aMercHi;
layout(location = 1) in vec2 aMercLo;
layout(location = 2) in float aCategory;
layout(location = 3) in float aSpawnAt;
layout(location = 4) in float aIntensity;
layout(location = 5) in vec2 aCorner;
layout(location = 6) in float aStoryIndex;

uniform vec3 uCategoryColors[11];
uniform sampler2D uFocusTex;
uniform float uReducedMotion;
uniform float uArrivalHover;

out vec2 vLocal;
out float vRadius;
out float vAge;
out float vIntensity;
out float vDim;
out float vZoomScale;
out float vFarSide;
out vec2 vOutward;
out vec3 vColor;

vec3 dorMercToUnit(vec2 m) {
  float lng = (m.x - 0.5) * 6.28318530718;
  float lat = 2.0 * atan(exp(3.14159265359 * (1.0 - 2.0 * clamp(m.y, 0.001, 0.999)))) - 1.57079632679;
  float cl = cos(lat);
  return vec3(cl * cos(lng), cl * sin(lng), sin(lat));
}

vec2 dorUnitToMerc(vec3 p) {
  float lng = atan(p.y, p.x);
  float lat = clamp(asin(clamp(p.z, -0.999, 0.999)), -1.4835, 1.4835);
  float mx = lng / 6.28318530718 + 0.5;
  float my = 0.5 - log(tan(0.78539816339 + lat * 0.5)) / 6.28318530718;
  return vec2(mx, clamp(my, 0.001, 0.999));
}

void main() {
  float age = uTime - aSpawnAt;
  if (aIntensity <= 0.0 || age < 0.0 || age >= DOR_RIPPLE_LIFE) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }
  // Zoom-aware scaling: bold and unmissable at globe view, crisp and proportional when zoomed in.
  float zoomScale = mix(1.42, 0.72, smoothstep(1.2, 11.0, uZoom));
  float k = clamp(age / DOR_RIPPLE_PULSE, 0.0, 1.0);
  float ease = 1.0 - pow(1.0 - k, 3.0);
  bool pulse = uReducedMotion < 0.5 && age < DOR_RIPPLE_PULSE;
  float radius = pulse
    ? (7.0 + ease * (48.0 + 22.0 * aIntensity)) * zoomScale
    : 15.0 * zoomScale;

  vec4 clip = dorProject(aMercHi, aMercLo, 2.0);
  float farSide = 0.0;
  vec2 outward = vec2(0.0, 1.0);
  vec2 anchorNdc = vec2(0.0);
  float anchorZ = 0.0;

  if (dorClipped(clip)) {
    if (uGlobe < 0.5) {
      gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
      return;
    }
    // Far-side arrival on the back hemisphere of the globe:
    // find the exact visible horizon limb along the great circle from camera center
    // toward the far-side event, and render an over-the-horizon atmospheric shockwave!
    vec3 P = dorMercToUnit(aMercHi + aMercLo);
    float cCosLat = cos(uCameraCenter.y);
    vec3 C = vec3(cCosLat * cos(uCameraCenter.x), cCosLat * sin(uCameraCenter.x), sin(uCameraCenter.y));
    vec3 tangent = P - dot(C, P) * C;
    float tLen = length(tangent);
    vec3 fallbackAxis = abs(C.z) < 0.9 ? vec3(0.0, 0.0, 1.0) : vec3(1.0, 0.0, 0.0);
    vec3 dirH = tLen > 1e-4 ? tangent / tLen : normalize(cross(C, fallbackAxis));

    float lo = 0.05;
    float hi = 1.55;
    for (int iter = 0; iter < 6; iter++) {
      float mid = 0.5 * (lo + hi);
      vec3 sMid = cos(mid) * C + sin(mid) * dirH;
      vec4 cMid = projectTileWithElevation(dorUnitToMerc(sMid), 2.0);
      if (dorClipped(cMid)) hi = mid;
      else lo = mid;
    }

    vec3 sLimb = cos(lo * 0.985) * C + sin(lo * 0.985) * dirH;
    vec3 sInner = cos(lo * 0.90) * C + sin(lo * 0.90) * dirH;
    vec4 cLimb = projectTileWithElevation(dorUnitToMerc(sLimb), 2.0);
    vec4 cInner = projectTileWithElevation(dorUnitToMerc(sInner), 2.0);
    if (dorClipped(cLimb)) {
      gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
      return;
    }
    anchorNdc = cLimb.xy / cLimb.w;
    anchorZ = cLimb.z / cLimb.w;
    vec2 innerNdc = cInner.xy / cInner.w;
    vec2 outPx = (anchorNdc - innerNdc) * 0.5 * uViewport;
    outward = length(outPx) > 0.001 ? normalize(outPx) : vec2(0.0, 1.0);
    farSide = 1.0;
    radius = pulse
      ? (12.0 + ease * (46.0 + 18.0 * aIntensity)) * zoomScale
      : 18.0 * zoomScale;
  } else {
    anchorNdc = clip.xy / clip.w;
    anchorZ = clip.z / clip.w;
  }

  float quad = max(20.0 * zoomScale, radius) + (farSide > 0.5 ? 24.0 : 14.0);
  gl_Position = vec4(anchorNdc + aCorner * quad * 2.0 / uViewport, anchorZ, 1.0);

  vLocal = aCorner * quad;
  vRadius = radius;
  vAge = age;
  vIntensity = aIntensity;
  vZoomScale = zoomScale;
  vFarSide = farSide;
  vOutward = outward;
  vDim = 1.0;
  if (aStoryIndex >= 0.0) {
    vec4 focus = texelFetch(uFocusTex, dorTexel(aStoryIndex, uStoryTexWidth), 0);
    if (focus.w > 0.5 || (uHasFocus > 0.5 && focus.x < 0.5)) vDim = DOR_RIPPLE_DIM;
  } else if (aStoryIndex < -1.5 || uHasFocus > 0.5) {
    // Article-only and mixed-story cells have no safe story texel to sample.
    vDim = DOR_RIPPLE_DIM;
  }
  vColor = uCategoryColors[int(aCategory)];
  if (aStoryIndex >= 0.0 && aStoryIndex == uArrivalHover) {
    vColor = mix(vColor, vec3(1.0), 0.7);
    vIntensity = max(vIntensity, 1.0);
    vDim = 1.0;
  }
}
`;

export const RIPPLE_FRAG = /* glsl */ `#version 300 es
precision highp float;
${GLSL_CONSTANTS}

in vec2 vLocal;
in float vRadius;
in float vAge;
in float vIntensity;
in float vDim;
in float vZoomScale;
in float vFarSide;
in vec2 vOutward;
in vec3 vColor;

uniform float uReducedMotion;
out vec4 outColor;

void main() {
  float k = clamp(vAge / DOR_RIPPLE_PULSE, 0.0, 1.0);
  float lifeFade = 1.0 - smoothstep(DOR_RIPPLE_LIFE * 0.55, DOR_RIPPLE_LIFE, vAge);
  float strengthScale = 0.68 + 0.32 * vIntensity;

  if (vFarSide > 0.5) {
    // Creative over-the-horizon atmospheric shockwave cresting around Earth's limb
    vec2 tanAxis = vec2(-vOutward.y, vOutward.x);
    float alongOut = dot(vLocal, vOutward);
    float alongTan = dot(vLocal, tanAxis);
    // Curve gently around the planet silhouette
    float curveOut = alongOut + (alongTan * alongTan) / max(95.0, 155.0 * vZoomScale);
    if (curveOut < -9.0) discard;

    float horizonMask = smoothstep(-7.5, 2.5, curveOut);
    float radialDist = length(vec2(max(0.0, curveOut), alongTan * 0.62));
    float waveWidth = max(1.6, 2.6 * vZoomScale);
    float crest1 = (1.0 - smoothstep(waveWidth * 0.55, waveWidth * 1.9, abs(radialDist - vRadius))) *
      (1.0 - k) * horizonMask;
    float k2 = clamp((vAge - 0.38) / (DOR_RIPPLE_PULSE - 0.38), 0.0, 1.0);
    float crest2Radius = vRadius * 0.64;
    float crest2 = vAge > 0.38
      ? (1.0 - smoothstep(waveWidth * 0.5, waveWidth * 1.6, abs(radialDist - crest2Radius))) *
        (1.0 - k2) * 0.72 * horizonMask
      : 0.0;

    // Warm horizon aurora bloom hugging the limb
    float tanSpread = max(14.0, (18.0 + 26.0 * (1.0 - k)) * vZoomScale);
    float aurora = exp(-max(0.0, curveOut) / max(6.0, (12.0 + 10.0 * (1.0 - k)) * vZoomScale)) *
      exp(-(alongTan * alongTan) / (2.0 * tanSpread * tanSpread)) *
      horizonMask * mix(0.26 * lifeFade, 0.72, 1.0 - k);

    // Crisp beacon on the exact horizon edge pointing toward the far-side event
    float beacon = exp(-length(vec2(curveOut * 1.2, alongTan * 0.5)) / max(3.5, 5.5 * vZoomScale)) *
      mix(0.35 * lifeFade, 0.95, 1.0 - k);

    float pulseAlpha = uReducedMotion < 0.5 ? max(crest1, crest2) : 0.0;
    float alpha = max(max(pulseAlpha, aurora), beacon) * strengthScale * vDim;
    vec3 color = mix(vColor, vec3(1.0), clamp(beacon * 0.72 + crest1 * 0.45, 0.0, 0.88));
    if (alpha < 0.004) discard;
    outColor = vec4(color, min(1.0, alpha));
    return;
  }

  // Front-side prominent zoom-scaled dual-wave ripple
  float d = length(vLocal);
  float ringThickness = max(1.3, 2.3 * vZoomScale);
  float ring1 = 1.0 - smoothstep(ringThickness * 0.5, ringThickness * 1.75, abs(d - vRadius));
  float ring1Glow = exp(-abs(d - vRadius) / max(3.0, 6.0 * vZoomScale)) * 0.42;

  // Secondary echo wave trailing the primary shockwave
  float echo = 0.0;
  if (uReducedMotion < 0.5 && vAge > 0.32 && vAge < DOR_RIPPLE_PULSE) {
    float k2 = clamp((vAge - 0.32) / (DOR_RIPPLE_PULSE - 0.32), 0.0, 1.0);
    float ease2 = 1.0 - pow(1.0 - k2, 3.0);
    float r2 = (5.0 + ease2 * (34.0 + 14.0 * vIntensity)) * vZoomScale;
    echo = (1.0 - smoothstep(ringThickness * 0.45, ringThickness * 1.5, abs(d - r2))) * (1.0 - k2) * 0.78;
  }

  // Soft radiant core aura during expansion
  float innerWash = (1.0 - smoothstep(0.0, max(1.0, vRadius), d)) * (1.0 - k) * 0.16;

  // Persistent soft beacon ring after the initial shockwave settles
  float haloRadius = 13.5 * vZoomScale;
  float halo = (1.0 - smoothstep(0.8, 2.1, abs(d - haloRadius))) * 0.48 * lifeFade;

  float pulse = uReducedMotion < 0.5 ? max((ring1 + ring1Glow) * (1.0 - k), echo) + innerWash : 0.0;
  float alpha = max(halo, pulse) * strengthScale * vDim;
  vec3 color = mix(vColor, vec3(1.0), clamp(ring1 * (1.0 - k) * 0.45, 0.0, 0.65));

  if (uReducedMotion < 0.5 && vAge < DOR_RIPPLE_FLASH) {
    float flash = (1.0 - smoothstep(0.0, DOR_RIPPLE_FLASH, vAge)) *
      (1.0 - smoothstep(0.0, 11.0 * vZoomScale, d));
    // The white spawn flash must respect the same off-thread muting as the
    // ring itself; otherwise a focused view flashes for every article.
    alpha = max(alpha, flash * DOR_RIPPLE_FLASH_ALPHA * vDim);
    color = mix(color, vec3(1.0), flash * vDim);
  }
  if (alpha < 0.004) discard;
  outColor = vec4(color, min(1.0, alpha));
}
`;

export const TETHER_VERT = /* glsl */ `${COMMON_HEADER}
layout(location = 0) in vec2 aStartHi;
layout(location = 1) in vec2 aStartLo;
layout(location = 2) in vec2 aEndHi;
layout(location = 3) in vec2 aEndLo;
layout(location = 4) in float aT0;
layout(location = 5) in float aT1;
layout(location = 6) in vec2 aCorner;

out float vSidePx;
out float vT;

void main() {
  vec4 c0 = dorProject(aStartHi, aStartLo, 3.0);
  vec4 c1 = dorProject(aEndHi, aEndLo, 3.0);
  if (dorClipped(c0) || dorClipped(c1)) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }
  vec2 scr0 = (c0.xy / c0.w) * 0.5 * uViewport;
  vec2 scr1 = (c1.xy / c1.w) * 0.5 * uViewport;
  vec2 dir = scr1 - scr0;
  float len = length(dir);
  vec2 normal = len > 0.001 ? vec2(-dir.y, dir.x) / len : vec2(0.0, 1.0);
  vec2 base = mix(scr0, scr1, aCorner.x);
  vec2 pos = base + normal * aCorner.y * 0.9;
  float z = mix(c0.z / c0.w, c1.z / c1.w, aCorner.x);
  gl_Position = vec4(pos / (0.5 * uViewport), z, 1.0);
  vSidePx = aCorner.y * 0.9;
  vT = mix(aT0, aT1, aCorner.x);
}
`;

export const TETHER_FRAG = /* glsl */ `#version 300 es
precision highp float;

in float vSidePx;
in float vT;

out vec4 outColor;

void main() {
  if (fract(vT * 52.0) > 0.42) discard;
  float edge = 1.0 - smoothstep(0.5, 1.0, abs(vSidePx));
  if (edge < 0.05) discard;
  outColor = vec4(0.93, 0.97, 1.0, 0.72 * edge);
}
`;

export const RING_VERT = /* glsl */ `${COMMON_HEADER}
layout(location = 0) in vec2 aHi;
layout(location = 1) in vec2 aLo;
layout(location = 2) in vec2 aCorner;

out vec2 vLocal;

void main() {
  vec4 clip = dorProject(aHi, aLo, 3.0);
  if (dorClipped(clip)) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }
  vec2 ndc = clip.xy / clip.w;
  gl_Position = vec4(ndc + aCorner * 9.0 * 2.0 / uViewport, clip.z / clip.w, 1.0);
  vLocal = aCorner * 9.0;
}
`;

export const RING_FRAG = /* glsl */ `#version 300 es
precision highp float;

in vec2 vLocal;

out vec4 outColor;

void main() {
  float d = length(vLocal);
  float ring = 1.0 - smoothstep(0.6, 1.5, abs(d - 6.4));
  float dot = 1.0 - smoothstep(0.0, 1.8, d);
  float alpha = max(ring, dot * 0.9);
  if (alpha < 0.004) discard;
  outColor = vec4(1.0, 1.0, 1.0, alpha * 0.95);
}
`;

export const FULLSCREEN_DOT_VERT = DOT_VERT;

export const PICK_VERT = /* glsl */ `${COMMON_HEADER}
layout(location = 0) in vec2 aMercHi;
layout(location = 1) in vec2 aMercLo;
layout(location = 2) in float aIndex;
layout(location = 4) in vec2 aCorner;

uniform sampler2D uStoryTex;

out vec2 vLocal;
out float vRadius;
out float vId;

void main() {
  vec4 story = texelFetch(uStoryTex, dorTexel(aIndex, uStoryTexWidth), 0);
  float radius = max(4.0, (DOR_DOT_BASE + DOR_DOT_SCALE * story.x) * 1.28);
  if (story.x <= 0.001) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }
  vec4 clip = dorProject(aMercHi, aMercLo, 0.0);
  if (dorClipped(clip)) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }
  vec2 ndc = clip.xy / clip.w;
  float quad = radius + 2.0;
  gl_Position = vec4(ndc + aCorner * quad * 2.0 / uViewport, clip.z / clip.w, 1.0);
  vLocal = aCorner * quad;
  vRadius = radius;
  vId = aIndex + 1.0;
}
`;

export const PICK_FRAG = /* glsl */ `#version 300 es
precision highp float;

in vec2 vLocal;
in float vRadius;
in float vId;

out vec4 outColor;

void main() {
  if (length(vLocal) > vRadius) discard;
  float id = vId;
  float r = mod(id, 256.0);
  float g = mod(floor(id / 256.0), 256.0);
  float b = floor(id / 65536.0);
  outColor = vec4(r / 255.0, g / 255.0, b / 255.0, 1.0);
}
`;

/**
 * Arc id pass. It mirrors the visible arc pass (same projection, width, focus
 * and floor rules) so focused links below the ambient floor stay clickable and
 * links hidden by the floor, quality level or street-zoom attenuation are not.
 */
export const PICK_ARC_VERT = /* glsl */ `${COMMON_HEADER}
layout(location = 0) in vec2 aStartHi;
layout(location = 1) in vec2 aStartLo;
layout(location = 2) in vec2 aEndHi;
layout(location = 3) in vec2 aEndLo;
layout(location = 4) in float aStartElev;
layout(location = 5) in float aEndElev;
layout(location = 6) in float aT0;
layout(location = 7) in float aT1;
layout(location = 8) in float aLink;
layout(location = 9) in float aType;
layout(location = 10) in vec2 aCorner;
layout(location = 11) in float aArcLength;

uniform sampler2D uArcFocusTex;

out float vSidePx;
out float vId;

void main() {
  vec4 focus = texelFetch(uArcFocusTex, dorTexel(aLink, uLinkTexWidth), 0);
  float state = focus.x;
  float strength = abs(focus.w);
  float second = step(2.5, state);
  float alpha = dorArcVisibility(aArcLength, aType, focus);
  if (alpha < 0.004) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }

  vec4 c0 = dorProject(aStartHi, aStartLo, aStartElev);
  vec4 c1 = dorProject(aEndHi, aEndLo, aEndElev);
  if (dorClipped(c0) || dorClipped(c1)) {
    gl_Position = vec4(2.0, 2.0, 2.0, 0.0);
    return;
  }

  vec2 scr0 = (c0.xy / c0.w) * 0.5 * uViewport;
  vec2 scr1 = (c1.xy / c1.w) * 0.5 * uViewport;
  vec2 dir = scr1 - scr0;
  float len = length(dir);
  vec2 normal = len > 0.001 ? vec2(-dir.y, dir.x) / len : vec2(0.0, 1.0);
  float width = max(1.15, (DOR_ARC_WIDTH_MIN + DOR_ARC_WIDTH_SPAN * strength) * 1.15) *
    mix(1.0, DOR_ARC_SECOND_WIDTH, second);
  // Generous click corridor so clicking any relationship arc feels effortless.
  float pickWidth = max(11.0, width + 10.0);
  vec2 base = mix(scr0, scr1, aCorner.x);
  vec2 pos = base + normal * aCorner.y * pickWidth * 0.5;
  vec4 clip = mix(c0, c1, aCorner.x);
  gl_Position = vec4(pos / (0.5 * uViewport) * clip.w, clip.z, clip.w);
  vSidePx = aCorner.y * pickWidth * 0.5;
  vId = aLink + 1.0;
}
`;

export const PICK_ARC_FRAG = /* glsl */ `#version 300 es
precision highp float;

in float vSidePx;
in float vId;

out vec4 outColor;

void main() {
  float id = vId;
  float r = mod(id, 256.0);
  float g = mod(floor(id / 256.0), 256.0);
  float b = floor(id / 65536.0);
  outColor = vec4(r / 255.0, g / 255.0, b / 255.0, 1.0);
}
`;
