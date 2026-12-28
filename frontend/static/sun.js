/* Subsolar point from the low-precision formulas of the Astronomical Almanac (good to about 0.01 degrees). Returns [longitude, latitude]. */
export function subsolar(ms = Date.now()) {
  const r = Math.PI / 180, d = ms / 864e5 - 10957.5, g = (357.529 + .98560028 * d) * r, q = 280.459 + .98564736 * d, l = (q + 1.915 * Math.sin(g) + .02 * Math.sin(2 * g)) * r, e = 23.439 * r;
  const ra = Math.atan2(Math.cos(e) * Math.sin(l), Math.cos(l)) / r, gmst = 280.46062 + 360.98564737 * d; return [((ra - gmst) % 360 + 540) % 360 - 180, Math.asin(Math.sin(e) * Math.sin(l)) / r];
}
