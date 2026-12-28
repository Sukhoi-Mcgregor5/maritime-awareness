/* The live picture: base map, ships, layers, tracks, sun, zone drawing and replay. */
import { $, S, on as listen, emit, api, maybe, guard, toast, dialog, BTNS, esc, css, num, utc, ago, plain, flag, now, setNow, store, feat, fc, path, opts, svg, alertName, TYPES, TNAME, ATYPE, SEV, GROUP, groupOf, phone, quiet, can } from "./core.js";
import { subsolar } from "./sun.js";
import { openShip } from "./file.js";
import { show, hide, openAlert, loadZones, addZone } from "./panels.js";

const ml = window.maplibregl; let map;
/* ---------------------------------------------------------------- fleet */
export const fleet = new Map(); let names = {}, namesKey = "", hidden = new Set(store.get("hidden", [])), onlyRisk = false, lastWorld = 0, lastBox = 0, boxKey = "", replay = null, busy = false;
export const nameOf = m => names[m];
async function pull(box, since) {
  const r = await api(`/live?since=${since}` + (box ? `&s=${box[1]}&w=${box[0]}&n=${box[3]}&e=${box[2]}` : ""), { raw: true }), d = new DataView(await r.arrayBuffer());
  const t = d.getUint32(0, true), n = d.getUint32(4, true); setNow(t);
  for (let i = 0, o = 8; i < n; i++, o += 20) {
    const sog = d.getUint16(o + 12, true), h = d.getUint16(o + 14, true), id = d.getUint32(o, true), old = fleet.get(id);
    const nv = { lat: d.getInt32(o + 4, true) / 1e5, lon: d.getInt32(o + 8, true) / 1e5, sog: sog === 65535 ? null : sog / 10, h: h === 65535 ? null : h, t: d.getUint8(o + 16), r: d.getUint8(o + 17), ts: t - d.getUint16(o + 18, true) * 60 };
    fleet.set(id, old && old.ts > nv.ts + 60 ? { ...old, t: nv.t, r: nv.r } : nv);
  }
  return t;
}
const bounds = () => { const b = map.getBounds(), w = Math.max(-180, b.getWest()), e = Math.min(180, b.getEast()); return [w, Math.max(-90, b.getSouth()), e, Math.min(90, b.getNorth())].map(x => +x.toFixed(3)) };
export async function tick(force) {
  if (document.hidden || busy || !map?.ready) return; busy = true;
  try {
    const k = S.pulse.slow ? 3 : 1, t = now(), z = map.getZoom();
    if (t - lastWorld >= (z < 5 ? 30 : 90) * k) { lastWorld = await pull(null, lastWorld ? lastWorld - 1 : 0); draw() }
    else if (z >= 5 && (t - lastBox >= 10 * k || force)) { const b = bounds(), key = b.join(), s = Math.max(lastWorld, key === boxKey ? lastBox : 0) - 1; lastBox = await pull(b, s); boxKey = key; draw() }
    if (z >= 8.5 && !replay) { const b = bounds(); if (namesKey !== b.join()) { Object.assign(names, await api(`/names?s=${b[1]}&w=${b[0]}&n=${b[3]}&e=${b[2]}`)); namesKey = b.join(); draw() } }
  } catch (e) { console.warn(e) } finally { busy = false }
}
const ahead = (lon, lat, brg, nm) => { const r = Math.PI / 180, la = Math.max(-89, Math.min(89, lat + nm / 60 * Math.cos(brg * r))); return [lon + nm / 60 * Math.sin(brg * r) / Math.max(.05, Math.cos(lat * r)), la] };
export function draw() {
  if (replay || !map?.getSource("ships")) return;
  const t = now(), cut = t - 86400, out = [], vec = [], n = { risk: 0, cargo: 0, tanker: 0, fishing: 0, rest: 0 }, near = map.getZoom() >= 7.5, b = near && bounds(), top = new Set(S.board.slice(0, 12).map(x => x.mmsi));
  for (const [m, v] of fleet) {
    if (v.ts < cut) { fleet.delete(m); continue }
    const g = groupOf(v.t); n[g]++; if (v.r >= 50) n.risk++;
    if (t - v.ts > 3600 && on.world && worldSeen.get(m) > v.ts) continue;   // the network heard it later, elsewhere
    if (onlyRisk ? v.r < 50 : hidden.has(g)) continue;
    out.push(feat(m, +v.lon.toFixed(5), +v.lat.toFixed(5), { m, g, r: v.r, h: v.h ?? 0, d: v.h == null || (v.sog ?? 0) < .5 ? 0 : 1, o: t - v.ts > 7200 ? 1 : 0, l: names[m] || "" }));
    if (v.h != null && v.sog >= .5 && t - v.ts < 3600) {
      if (m === S.sel || top.has(m)) vec.push(path([[v.lon, v.lat], ahead(v.lon, v.lat, v.h, v.sog)], { g, big: 1 }));
      else if (near && v.lon > b[0] && v.lon < b[2] && v.lat > b[1] && v.lat < b[3]) vec.push(path([[v.lon, v.lat], ahead(v.lon, v.lat, v.h, v.sog / 4)], { g }));
    }
  }
  map.getSource("ships").setData(fc(out)); map.getSource("vectors").setData(fc(vec)); legend(n); worldFilter(); mark(); ranked();
}
function legend(n) {
  const el = $("#legend"), was = document.activeElement?.closest?.("#legend button")?.dataset.g;
  el.innerHTML = Object.entries(GROUP).map(([k, [l, c]]) => `<button data-g="${k}" aria-pressed="${!hidden.has(k)}" title="${l} heard in the analysed areas in the last 24 hours. Select to show or hide them."><i style="--c:var(${c})"></i>${l}<span>${num(n[k])}</span></button>`).join("") +
    `<button data-g="risk" aria-pressed="${onlyRisk}" class="only" title="Ships in the analysed areas scoring 50 or more, heard in the last 24 hours. Select to show only these."><i class="ring"></i>${onlyRisk ? "High risk only" : "High risk"}<span>${num(n.risk)}</span></button>`;
  if (was) $(`[data-g=${was}]`, el)?.focus();
}
$("#legend").onclick = e => { const b = e.target.closest("button"); if (!b) return; const g = b.dataset.g; if (g === "risk") onlyRisk = !onlyRisk; else { hidden.has(g) ? hidden.delete(g) : hidden.add(g); store.set("hidden", [...hidden]) } draw() };
let selPos = null;
export function mark(p) { if (p !== undefined) selPos = p; const v = S.sel && fleet.get(S.sel), c = v ? [v.lon, v.lat] : selPos; map?.getSource("sel")?.setData(fc(S.sel && c && !replay ? [feat(1, ...c, {})] : [])) }
/* Names and rings for the ships at the top of the board, so the globe says who matters. */
function ranked() { map.getSource("ranked")?.setData(fc(replay ? [] : S.board.slice(0, 12).flatMap((b, i) => { const v = fleet.get(b.mmsi) || b; return v.lat == null ? [] : [feat(b.mmsi, v.lon, v.lat, { m: b.mmsi, l: b.name || String(b.mmsi), i })] }))) }

/* ---------------------------------------------------------------- base map */
const WORLD = "ships://ais.openwaters.io/v1/vessels/tiles.json?kind=vessel", LAND = "#1e2c38", SEA = "#0c1721";
/* The published style, recoloured: light land would fight the ships, so land is a quiet step above the sea and the coast is a fine line. */
function restyle(s) {
  s.layers = s.layers.filter(l => l.id !== "water_shadow");
  for (const l of s.layers) { const p = l.paint ??= {};
    if (l.type === "background") p["background-color"] = LAND; else if (l.id === "water") p["fill-color"] = SEA; else if (l.type === "fill") { p["fill-color"] = l.id.startsWith("building") ? "#1d2934" : LAND; delete p["fill-outline-color"] }
    else if (l.id === "waterway") p["line-color"] = "#0f1a23"; else if (l.id.startsWith("boundary_country")) { p["line-color"] = l.id.endsWith("inner") ? "#3a4d5b" : LAND; p["line-opacity"] = .8 } else if (l.id.startsWith("boundary")) p["line-color"] = "#24323d";
    else if (l.type === "line") p["line-color"] = /fill|path|rail/.test(l.id) ? "#263440" : "#1a2530";
    else if (l.type === "symbol") { p["text-color"] = /country|continent/.test(l.id) ? "#75899a" : /^water/.test(l.id) ? "#48606f" : "#8b9ba7"; p["text-halo-color"] = /^water/.test(l.id) ? SEA : LAND; p["text-halo-width"] = 1; p["icon-color"] = "#6d7f8c" } }
  const i = s.layers.findIndex(l => l.id === "water"), w = s.layers[i];
  if (w) s.layers.splice(i + 1, 0, { id: "coast", type: "line", source: w.source, "source-layer": w["source-layer"], filter: w.filter, paint: { "line-color": "#4a6e80", "line-width": ["interpolate", ["linear"], ["zoom"], 1, .4, 6, .9, 12, 1.2], "line-opacity": .8 } });
  return s;
}
const PROJ = () => ({ type: flat ? "mercator" : ["interpolate", ["linear"], ["zoom"], 5.5, "vertical-perspective", 7.5, "mercator"] });
const SKY = { "sky-color": "#0a1118", "horizon-color": "#1d3343", "fog-color": "#0a1118", "sky-horizon-blend": .6, "atmosphere-blend": ["interpolate", ["linear"], ["zoom"], 0, .75, 4, .55, 7, 0] };
let flat = store.get("flat", false);
const early = () => map?.ready ? false : (toast("The map is still loading"), true);
export function toggleGlobe() { if (early()) return; flat = !flat; store.set("flat", flat); map.setProjection(PROJ()); toolbar(); if (!flat && map.getZoom() > 5.5) toast("The globe shows when you zoom out") }

const KEY = [["ship", "Ship under way, pointing along its heading"], ["dot", "Ship not moving, or without a heading"], ["ring", "Risk score of 50 or more"], ["ring warn", "Radio number (MMSI) on a sanctions or watch list"], ["dia", "Alert: red is critical, orange high, amber medium, grey low"]];
export const LAYERS = { world: ["Ships worldwide", 1], alerts: ["Open alerts", 1], ranked: ["Ships of interest", 1], vectors: ["Course ahead (15 min, zoom in)", 1], areas: ["Analysed areas, tinted by activity", 1], night: ["Day and night", 1], zones: ["Monitored zones", 1], "space-": ["Satellite findings", 1], "signals-": ["News and incidents", 1], hazards: ["Storms and hazards", 1], interference: ["Suspected GNSS interference", 1], cables: ["Submarine cables (indicative)", 0], eez: ["Maritime boundaries (EEZ)", 0], seamarks: ["Sea marks (zoom in)", 0] };
const on = { ...Object.fromEntries(Object.entries(LAYERS).map(([k, v]) => [k, !!v[1]])), ...store.get("layers", {}) };
const image = (w, f) => { const k = document.createElement("canvas"); k.width = k.height = w; const x = k.getContext("2d"); x.translate(w / 2, w / 2); x.lineJoin = "round"; f(x); return x.getImageData(0, 0, w, w) };
const hull = c => image(44, x => { x.beginPath(); x.moveTo(0, -18); x.quadraticCurveTo(7, -8, 7, 2); x.lineTo(7, 15); x.lineTo(0, 11); x.lineTo(-7, 15); x.lineTo(-7, 2); x.quadraticCurveTo(-7, -8, 0, -18); x.fillStyle = c; x.strokeStyle = "#060a0e"; x.lineWidth = 2.5; x.stroke(); x.fill() });
const gem = c => image(28, x => { x.rotate(Math.PI / 4); x.fillStyle = c; x.strokeStyle = "#060a0e"; x.lineWidth = 3; x.strokeRect(-6, -6, 12, 12); x.fillRect(-6, -6, 12, 12) });
const reticle = () => image(96, x => { x.strokeStyle = "#fff"; x.lineWidth = 3.5; for (let i = 0; i < 4; i++) { x.rotate(Math.PI / 2); x.beginPath(); x.moveTo(-34, -20); x.lineTo(-34, -34); x.lineTo(-20, -34); x.stroke() } });

const fitGlobe = () => { const e = $("#map"); return Math.max(.6, Math.min(3.4, 2.25 + Math.log2(Math.min(e.clientWidth * .94, e.clientHeight * (phone.matches ? .46 : .9)) * .5 / 345))) };   // measured: radius 345 px at zoom 2.25, latitude 32
export async function initMap() {
  ml.addProtocol("ships", ask);
  let style; try { const r = await fetch("https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json", { signal: AbortSignal.timeout?.(9000) }); if (!r.ok) throw Error(r.status); style = restyle(await r.json()) }
  catch (e) { console.warn("base map", e); toast("The base map did not load. Ships are still shown."); style = { version: 8, sources: {}, glyphs: "https://tiles.basemaps.cartocdn.com/fonts/{fontstack}/{range}.pbf", layers: [{ id: "background", type: "background", paint: { "background-color": SEA } }] } }
  style.projection = PROJ(); style.sky = SKY; const sm = phone.matches;
  map = S.map = new ml.Map({ container: "map", style, center: [44, 30], zoom: fitGlobe(), minZoom: .6, maxZoom: 17, maxPitch: 0, hash: "map", dragRotate: false, pitchWithRotate: false, attributionControl: false, fadeDuration: quiet.matches ? 0 : 200 });
  map.setPadding({ bottom: sm ? $("#map").clientHeight * .54 : 40, top: sm ? 40 : 0, left: 0, right: 0 });
  map.touchZoomRotate.disableRotation(); map.keyboard.disableRotation(); map.getCanvas().setAttribute("aria-label", "Map of ships. Use the ships and alerts lists for a keyboard-friendly view.");
  map.addControl(new ml.AttributionControl({ compact: sm }), "bottom-right"); map.addControl(new ml.ScaleControl({ unit: "nautical", maxWidth: 90 }), "bottom-right");
  map.on("style.load", setup); map.on("error", e => { if (e.error?.message !== PAUSED) console.warn("map", e.error?.message) });
  toolbar(); wire();
}
const colour = g => ["match", g, ...Object.entries(GROUP).filter(([k]) => k !== "rest").flatMap(([k, v]) => [k, css(v[1])]), css("--rest")];
const zoomed = (...s) => ["interpolate", ["linear"], ["zoom"], ...s];
function setup() {
  if (map.ready) return; const src = (id, data = fc([]), extra = {}) => map.addSource(id, { type: "geojson", data, ...extra }), add = (id, type, source, paint, more = {}, before) => map.addLayer({ id, type, ...(typeof source === "string" ? { source } : source), paint, ...more }, before);
  const ls = map.getStyle().layers, label = ls.find(l => l.type === "symbol")?.id, glyph = ls.find(l => l.id === "place_town")?.layout["text-font"] || ["Montserrat Medium", "Open Sans Regular"], halo = { "text-halo-color": "#060a0e", "text-halo-width": 1.5 };
  for (const g in GROUP) map.addImage("s-" + g, hull(css(GROUP[g][1])), { pixelRatio: 2 });
  ["", "--ink3", "--warn", "--ser", "--crit"].forEach((c, i) => i && map.addImage("a-" + i, gem(css(c)), { pixelRatio: 2 })); map.addImage("reticle", reticle(), { pixelRatio: 2 });
  const raster = (id, tiles, tileSize, paint, min) => { map.addSource(id, { type: "raster", tileSize, tiles, ...(min ? { minzoom: min } : {}) }); add(id, "raster", id, paint, min ? { minzoom: min } : {}) };
  src("night"); add("night", "fill", "night", { "fill-color": "#010306", "fill-opacity": .08, "fill-antialias": false }, {}, label);
  src("areas"); add("areas", "fill", "areas", { "fill-color": ["case", [">", ["get", "d"], 0], css("--warn"), css("--act")], "fill-opacity": ["interpolate", ["linear"], ["zoom"], 5, ["case", ["==", ["get", "x"], 0], .03, ["interpolate", ["linear"], ["abs", ["get", "d"]], .25, .1, .6, .28]], 7, 0] }, {}, label);
  add("areas-l", "line", "areas", { "line-color": ["case", ["==", ["get", "x"], 0], css("--act"), [">", ["get", "d"], 0], css("--warn"), css("--act")], "line-width": 1, "line-opacity": ["case", ["==", ["get", "x"], 0], .35, .8] });
  raster("eez", ["https://geo.vliz.be/geoserver/MarineRegions/wms?service=WMS&version=1.1.1&request=GetMap&layers=MarineRegions:eez_boundaries&styles=&format=image/png&transparent=true&srs=EPSG:3857&width=512&height=512&bbox={bbox-epsg-3857}"], 512, { "raster-opacity": .45 });
  src("cables", on.cables ? "/cables.json" : fc([])); add("cables", "line", "cables", { "line-color": "#b7a5f5", "line-width": 1, "line-opacity": .5 });
  raster("seamarks", ["https://tiles.openseamap.org/seamark/{z}/{x}/{y}.png"], 256, {}, 7);
  src("zones"); add("zones", "fill", "zones", { "fill-color": css("--act"), "fill-opacity": .08 }); add("zones-l", "line", "zones", { "line-color": css("--act"), "line-width": 1.4, "line-dasharray": [3, 2] });
  src("interference"); add("interference", "circle", "interference", { "circle-color": css("--warn"), "circle-opacity": .13, "circle-stroke-color": css("--warn"), "circle-stroke-width": 1, "circle-radius": ["interpolate", ["exponential", 2], ["zoom"], 2, 7, 8, 160] });
  const aged = ["interpolate", ["linear"], ["get", "a"], 0, .1, 1, .9];
  src("itracks"); add("itracks", "line", "itracks", { "line-color": css("--crit"), "line-width": 1.2, "line-opacity": ["*", .6, aged] }, { layout: { "line-join": "round" } });
  src("track"); add("track", "line", "track", { "line-color": "#eef5fa", "line-width": zoomed(3, 1.6, 9, 2.4), "line-opacity": aged }, { filter: ["all", ["==", ["geometry-type"], "LineString"], ["!", ["has", "gap"]]], layout: { "line-join": "round" } });
  add("track-gap", "line", "track", { "line-color": css("--warn"), "line-width": 1.4, "line-opacity": .75, "line-dasharray": [2, 3] }, { filter: ["has", "gap"] });
  add("track-p", "circle", "track", { "circle-radius": 2.6, "circle-color": "#eef5fa", "circle-opacity": aged }, { minzoom: 7, filter: ["==", ["geometry-type"], "Point"] });

  /* Ships the server does not track come straight from Open Waters; the ones it does are hidden there (feature state "dup"). */
  map.addSource("world", { type: "vector", url: WORLD, promoteId: "mmsi" });
  worldGroup = ["let", "t", ["coalesce", ["get", "type"], 0], ["case", ["all", [">=", ["var", "t"], 70], ["<", ["var", "t"], 80]], "cargo", ["all", [">=", ["var", "t"], 80], ["<", ["var", "t"], 90]], "tanker", ["==", ["var", "t"], 30], "fishing", "rest"]];
  const W = { source: "world", "source-layer": "vessels" }, dup = ["boolean", ["feature-state", "dup"], false], vis = o => ["case", dup, 0, [">", ["coalesce", ["get", "age_s"], 0], 7200], o * .4, o], moving = ["all", [">=", ["coalesce", ["get", "sog"], 0], .5], ["has", "hdg"]];
  worldBase = { "w-glow": true, "w-dots": true, "w-still": ["!", moving], "w-arrows": moving };
  const size = zoomed(6, .5, 12, 1.05), core = zoomed(1, 1, 3, 1.6, 6, 2.9), halo2 = zoomed(1, 2.6, 3, 4, 6, 8), still = zoomed(6, 2.3, 12, 5), ring = zoomed(2, 4.5, 6, 9, 12, 15);
  add("w-glow", "circle", W, { "circle-color": colour(worldGroup), "circle-opacity": vis(.2), "circle-blur": 1, "circle-radius": halo2 }, { maxzoom: 6 });
  add("w-dots", "circle", W, { "circle-color": colour(worldGroup), "circle-opacity": vis(.9), "circle-radius": core }, { maxzoom: 6 });
  add("w-still", "circle", W, { "circle-color": colour(worldGroup), "circle-opacity": vis(.9), "circle-radius": still }, { minzoom: 6 });
  add("w-arrows", "symbol", W, { "icon-opacity": vis(.95) }, { minzoom: 6, layout: { "icon-image": ["concat", "s-", worldGroup], "icon-rotate": ["get", "hdg"], "icon-rotation-alignment": "map", "icon-allow-overlap": true, "icon-size": size } });
  add("w-listed", "circle", W, { "circle-color": "transparent", "circle-stroke-color": css("--warn"), "circle-stroke-width": 1.5, "circle-stroke-opacity": ["case", dup, 0, ["boolean", ["feature-state", "listed"], false], 1, 0], "circle-radius": ring });
  add("w-names", "symbol", W, { "text-color": "#b9c8d2", ...halo, "text-opacity": vis(1) }, { minzoom: 8.5, filter: ["has", "name"], layout: { "text-field": ["get", "name"], "text-font": glyph, "text-size": 11, "text-offset": [0, 1.3], "text-anchor": "top", "text-optional": true } });

  src("vectors"); add("vectors", "line", "vectors", { "line-color": colour(["get", "g"]), "line-width": ["case", ["has", "big"], 1.6, 1], "line-opacity": ["case", ["has", "big"], .9, .5] });
  src("ships"); const fade = k => ["case", ["==", ["get", "o"], 1], .35 * k, k];
  add("glow", "circle", "ships", { "circle-color": colour(["get", "g"]), "circle-opacity": fade(.24), "circle-blur": 1, "circle-radius": halo2 }, { maxzoom: 6 });
  add("dots", "circle", "ships", { "circle-color": colour(["get", "g"]), "circle-opacity": fade(.95), "circle-radius": core }, { maxzoom: 6 });
  add("risk", "circle", "ships", { "circle-color": "transparent", "circle-stroke-color": css("--crit"), "circle-stroke-width": zoomed(2, 1, 6, 1.5), "circle-stroke-opacity": .9, "circle-radius": ring }, { filter: [">=", ["get", "r"], 50] });
  add("still", "circle", "ships", { "circle-color": colour(["get", "g"]), "circle-opacity": fade(.95), "circle-stroke-color": "#060a0e", "circle-stroke-width": 1, "circle-radius": still }, { minzoom: 6, filter: ["==", ["get", "d"], 0] });
  add("arrows", "symbol", "ships", { "icon-opacity": fade(1) }, { minzoom: 6, filter: ["==", ["get", "d"], 1], layout: { "icon-image": ["concat", "s-", ["get", "g"]], "icon-rotate": ["get", "h"], "icon-rotation-alignment": "map", "icon-allow-overlap": true, "icon-size": size } });
  add("names", "symbol", "ships", { "text-color": "#dbe6ed", ...halo }, { minzoom: 8.5, filter: ["!=", ["get", "l"], ""], layout: { "text-field": ["get", "l"], "text-font": glyph, "text-size": 11, "text-offset": [0, 1.3], "text-anchor": "top", "text-optional": true } });
  src("hazards"); add("hazards", "circle", "hazards", { "circle-radius": 8, "circle-color": css("--ser"), "circle-opacity": .12, "circle-stroke-color": css("--ser"), "circle-stroke-width": 1.6 });
  src("alerts"); add("alerts", "symbol", "alerts", { "icon-opacity": zoomed(1, ["match", ["get", "s"], 4, 1, 3, .95, 2, .5, .25], 6, 1) }, { layout: { "icon-image": ["concat", "a-", ["to-string", ["get", "s"]]], "icon-allow-overlap": true, "icon-ignore-placement": true, "icon-offset": [9, -9], "symbol-sort-key": ["get", "s"], "icon-size": zoomed(1, ["match", ["get", "s"], 4, .7, 3, .6, .3], 6, ["match", ["get", "s"], 4, 1, 3, .9, .65], 10, 1) } });
  src("ranked"); add("ranked", "symbol", "ranked", { "text-color": "#ffd9d6", ...halo }, { maxzoom: 8.5, layout: { "text-field": ["get", "l"], "text-font": glyph, "text-size": 10.5, "text-variable-anchor": ["left", "right", "top", "bottom"], "text-radial-offset": .9, "symbol-sort-key": ["get", "i"] } });
  add("areas-n", "symbol", "areas", { "text-color": ["case", [">", ["get", "d"], 0], css("--warn"), css("--act")], ...halo }, { minzoom: 3.2, maxzoom: 7, filter: ["==", ["get", "x"], 1], layout: { "text-field": ["concat", ["get", "n"], "\n", ["get", "t"]], "text-font": glyph, "text-size": 10.5, "text-offset": [0, -.2], "text-anchor": "bottom" } });
  src("draw"); add("draw", "line", "draw", { "line-color": css("--act"), "line-width": 2 }); add("draw-p", "circle", "draw", { "circle-radius": 4, "circle-color": css("--act") });
  src("sel"); add("sel", "symbol", "sel", {}, { layout: { "icon-image": "reticle", "icon-allow-overlap": true, "icon-ignore-placement": true, "icon-size": zoomed(2, .6, 8, 1) } });
  src("cursor"); add("cursor", "circle", "cursor", { "circle-radius": 6, "circle-color": css("--cargo"), "circle-stroke-color": "#fff", "circle-stroke-width": 2 });
  if (phone.matches) $(".maplibregl-ctrl-attrib")?.classList.remove("maplibregl-compact-show");
  map.ready = true; sun(); syncLayers(); draw(); tick(); loadZones(); drawAlerts(); areas(); slowLayers();
  map.on("idle", dedupe); setInterval(() => { if (!document.hidden && on.world && !replay) map.refreshTiles("world") }, 30e3); setInterval(() => { if (!document.hidden) sun() }, 120e3); setInterval(() => { if (!document.hidden) slowLayers() }, 900e3);
  emit("map", map); if (hold()) wake(); if (then) { then(); then = null }
}
export const syncLayers = () => { for (const k in LAYERS) setLayer(k, on[k], true) };
const CARRY = { ranked: ["itracks"], alerts: [], areas: ["areas-n"] };   // layers that follow another one's switch
export function setLayer(k, v, quietly) {
  on[k] = v; if (!quietly) store.set("layers", on); if (!map?.ready) return; if (k === "world") { worldFilter(); emit("world", hold()) }
  const ids = k.endsWith("-") ? map.getStyle().layers.map(l => l.id).filter(i => i.startsWith(k)) : [k, k + "-l", ...(CARRY[k] || [])];
  if (k !== "world") for (const l of ids) if (map.getLayer(l)) map.setLayoutProperty(l, "visibility", v ? "visible" : "none");
  if (k === "cables" && v) map.getSource("cables").setData("/cables.json"); if (k === "alerts") pulses();
}
const slowLayers = guard(async () => {
  S.listed = new Set(await api("/layers/listed")); dedupe();
  map.getSource("hazards").setData(fc((await api("/layers/hazards")).map((h, i) => feat(i, h.lon, h.lat, { tip: `${h.kind}: ${h.name} (${h.level})` }))));
  map.getSource("interference").setData(fc((await api("/layers/interference")).map((h, i) => feat(i, h.lon + .5, h.lat + .5, { tip: `${h.n} ships with displaced positions in the last 6 h` }))));
});
listen("areas", areas);
function areas() { map?.getSource("areas")?.setData(fc(S.areas.map(({ name, box: [s, w, n, e], diff, off, text }) => ({ type: "Feature", properties: { n: name, d: diff || 0, x: off ? 1 : 0, t: text || "" }, geometry: { type: "Polygon", coordinates: [[[w, s], [e, s], [e, n], [w, n], [w, s]]] } })))) }
listen("board", async b => {
  draw(); const top = b.slice(0, 5).map(x => x.mmsi).filter(m => !tracks.has(m)); if (!map?.ready || S.pulse.slow) return;
  for (const m of top) tracks.set(m, ((await maybe(`/vessels/${m}/track?hours=48&local=true`))?.points || []));
  map.getSource("itracks").setData(fc(b.slice(0, 5).flatMap(x => x.mmsi === S.sel ? [] : aging(tracks.get(x.mmsi) || []))));
});
const tracks = new Map();

/* Everything asked of Open Waters passes through here. It refuses busy visitors with "Retry-After", and counts requests made
   during a refusal against them, so nothing is sent until that time has passed: tiles already fetched stay on the map meanwhile. */
const PAUSED = "Worldwide ships are paused", kept = new Map(), sent = []; let fails = 0, waking, good = 0;
const hold = () => { const h = store.get("worldHold", null); return h?.until > Date.now() && h.until < Date.now() + 75e5 ? h : null };
const lag = () => hold() && good ? (Date.now() - good) / 1000 : 0;      // how much older the ages in kept tiles have become
function wake() { clearTimeout(waking); const h = hold(); emit("world", h); waking = h ? setTimeout(wake, h.until - Date.now() + 500) : 0; if (!h && map?.ready && on.world) { const w = map.getSource("world"); w.tiles ? map.refreshTiles("world") : w.setUrl(WORLD) } }
function pause(sec, why) { store.set("worldHold", { until: Date.now() + sec * 1000, why }); wake() }
const wait = (ms, sig) => new Promise((ok, no) => { const t = setTimeout(ok, ms); sig.addEventListener("abort", () => { clearTimeout(t); no(new DOMException("", "AbortError")) }, { once: true }) });
async function ask({ url, type }, { signal }) {
  const real = url.replace("ships:", "https:"), json = type === "json", old = kept.get(real), give = d => ({ data: json ? d : d.slice(0) }), young = json ? 36e5 : map.getZoom() >= 6 ? 55e3 : 170e3;
  if (old && Date.now() - old.at < young) return give(old.d);
  const refuse = () => { if (!waking) wake(); if (old) return give(old.d); throw Error(PAUSED) }; if (hold()) return refuse();
  while (sent.length && Date.now() - sent[0] > 6e4) sent.shift();
  while (sent.length >= 80) { if (old) return give(old.d); await wait(Math.max(100, 6e4 - (Date.now() - sent[0])), signal); while (sent.length && Date.now() - sent[0] > 6e4) sent.shift(); if (hold()) return refuse() }   // under their 90 requests a minute
  sent.push(Date.now()); let r, d;
  try { r = await fetch(real, { signal }); if (r.ok) d = json ? await r.json() : await r.arrayBuffer() } catch (e) { if (signal.aborted) throw e }
  if (r?.status === 404) d = new ArrayBuffer(0);
  if (!d) { if (!hold()) { const a = r?.headers.get("retry-after"), s = /^\d+$/.test(a) ? +a : (Date.parse(a) - Date.now()) / 1000; r?.status === 429 ? pause(Math.min(7200, Math.max(30, s || 60 * 2 ** Math.min(4, fails++))) + 5, "asked") : pause(60 * 2 ** Math.min(4, fails++), "down") } return refuse() }
  fails = 0; good = Date.now(); if (json) d = { ...d, tiles: (d.tiles || []).map(t => t.replace(/^https:/, "ships:")) };
  kept.delete(real); kept.set(real, { at: good, d }); if (kept.size > 60) kept.delete(kept.keys().next().value); return give(d);
}
listen("world", h => { const el = $("#paused"); el.hidden = !h || !on.world; if (h) el.textContent = `${h.why === "asked" ? "The worldwide ship network asked for a pause" : "The worldwide ship network is not answering"}. Trying again at ${utc(h.until / 1000).slice(11, 16)} UTC.${S.pulse.lost || S.pulse.lag == null || S.pulse.lag >= 1500 ? "" : " The analysed areas still work."}` });

/* World tiles: hide ships the server also tracks, so each appears once. */
let worldGroup, worldBase; const worldSeen = new Map();
function dedupe() {
  if (!map.ready || !on.world) return; let ch = 0;
  for (const f of map.querySourceFeatures("world", { sourceLayer: "vessels" })) {
    const m = f.id, v = fleet.get(m), p = f.properties, ts = now() - (p.age_s || 0) - lag(); if (worldSeen.size > 60000) worldSeen.clear();
    if (!worldSeen.has(m) && v && now() - v.ts > 3600) ch = 1; worldSeen.set(m, ts);
    if (v && ts > v.ts + 60 && map.getZoom() >= 7) { const [lo, la] = f.geometry.coordinates; Object.assign(v, { lon: lo, lat: la, ts, sog: p.sog ?? v.sog, h: p.hdg ?? v.h }); ch = 1 } if (p.name) names[m] ??= p.name;
    const at = { source: "world", sourceLayer: "vessels", id: m }, st = { dup: !!v && (now() - v.ts <= 3600 || v.ts >= ts), listed: S.listed.has(m) }, o = map.getFeatureState(at);
    if (!!o.dup !== st.dup || !!o.listed !== st.listed) map.setFeatureState(at, st);
  } if (ch) draw();
}
function worldFilter() { if (!worldBase) return; const off = ["literal", [...hidden]]; for (const [l, b] of Object.entries(worldBase)) { const f = ["all", b === true ? ["literal", true] : b, ["!", ["in", worldGroup, off]]], k = JSON.stringify(f); if (worldFilter[l] !== k) { worldFilter[l] = k; map.setFilter(l, f) } } for (const l of [...Object.keys(worldBase), "w-names", "w-listed"]) { const v = on.world && !replay && (!onlyRisk || l === "w-listed") ? "visible" : "none"; if ((map.getLayoutProperty(l, "visibility") || "visible") !== v) map.setLayoutProperty(l, "visibility", v) } }

/* ---------------------------------------------------------------- alerts */
export const alerts = new Map(); let newest = 0;
/* Holds open alerts. After the first load only new ones are fetched; "fresh" reloads everything (after triage). */
export const loadAlerts = guard(async (fresh, late) => {
  if (fresh) newest = 0; const q = `/alerts?status=open&limit=500&after=${newest}`, first = !newest, got = await Promise.all([api(q), first ? api(q + "&min_severity=3") : { items: [] }]), a = got.flatMap(r => r.items); if (first) alerts.clear();   // the newest 500 may leave out older severe ones
  if (late && !a.some(x => x.id === late)) { const x = await maybe(`/alerts/${late}`); if (x?.status === "open") a.push(x) }      // satellite findings are dated when the picture was taken, not when they arrive
  for (const x of a) { alerts.set(x.id, x); newest = Math.max(newest, x.id) } drawAlerts(); emit("alerts", alerts);
});
function drawAlerts() { map?.getSource("alerts")?.setData(fc([...alerts.values()].filter(x => x.lat != null).map(x => feat(x.id, x.lon, x.lat, { a: x.id, s: x.severity, tip: `${ATYPE[x.type] || x.label}, ${(SEV[x.severity] || "").toLowerCase()} severity\n${alertName(x)}\n${plain(x.title)}` })))); pulses() }
let rings = [];
/* Only critical alerts move. DOM markers with CSS animation: the map itself is not redrawn for them. */
function pulses() {
  for (const r of rings) r.remove(); rings = !on.alerts || !map?.ready || replay ? [] : [...alerts.values()].filter(a => a.severity === 4 && a.lat != null).sort((a, b) => b.ts - a.ts).slice(0, 30).map(a => { const e = document.createElement("div"); e.className = "pulse"; e.append(document.createElement("i")); return new ml.Marker({ element: e, opacityWhenCovered: "0" }).setLngLat([a.lon, a.lat]).addTo(map) });
}

/* ---------------------------------------------------------------- tracks */
/* Splits a track into short pieces carrying their age (0 oldest, 1 newest). Silences of over two hours become separate "gap" lines. */
function aging(p) {
  const out = [], step = Math.max(2, Math.ceil(p.length / 40)); let cur = [], last = null, shift = 0; const end = i => { if (cur.length > 1) out.push(path(cur, { a: i / p.length })); cur = cur.slice(-1) };
  p.forEach((q, i) => { if (last && Math.abs(q[2] + shift - last[0]) > 180) shift += q[2] + shift > last[0] ? -360 : 360; const c = [q[2] + shift, q[1]];
    if (i && q[0] - p[i - 1][0] > 7200) { end(i); out.push(path([last, c], { gap: q[0] - p[i - 1][0], a: i / p.length })); cur = [] } cur.push(c); if (cur.length > step) end(i); last = c });
  end(p.length); return out;
}
export function drawTrack(p) { map?.getSource("track")?.setData(fc([...aging(p), ...p.map((a, i) => feat(i, a[2], a[1], { a: i / p.length, tip: `${utc(a[0])}${a[3] == null ? "" : `\n${a[3]} kn`}` }))])) }
export const cursor = c => map?.getSource("cursor")?.setData(fc(c ? [feat(1, c[1], c[0], {})] : []));
let then = null;      // where to go once the map exists
export const closer = z => Math.max(map?.getZoom() ?? 0, z);
export function fit(pts, pad = 70, maxZoom = 12) { if (!map) return then = () => fit(pts, pad, maxZoom); const b = new ml.LngLatBounds(); pts.forEach(c => b.extend(c)); map.fitBounds(b, { padding: phone.matches ? 30 : pad, maxZoom, duration: quiet.matches ? 0 : 900 }) }
export const fly = (lon, lat, zoom) => !map ? then = () => fly(lon, lat, zoom) : map.flyTo({ center: [lon, lat], zoom, duration: quiet.matches ? 0 : 1100, essential: false });

/* ---------------------------------------------------------------- sun */
/* Area where the sun is below alt degrees, as strips of longitude. */
function dark([lon, dec], alt) {
  const r = Math.PI / 180, s = Math.sin(alt * r), runs = []; let run = null;
  for (let x = -180; x <= 180; x += 2) {
    const a = Math.sin(dec * r), b = Math.cos(dec * r) * Math.cos((x - lon) * r), R = Math.hypot(a, b), f = Math.atan2(b, a), k = s / R, lit = y => a * Math.sin(y * r) + b * Math.cos(y * r) >= s; let lo = null, hi = null;
    const cut = Math.abs(k) >= 1 ? [] : [Math.asin(k) - f, Math.PI - Math.asin(k) - f].map(v => { v = (v / r % 360 + 540) % 360 - 180; return v }).filter(v => Math.abs(v) < 90).sort((p, q) => p - q);
    const e = [-90, ...cut, 90]; for (let i = 0; i < e.length - 1; i++) if (!lit((e[i] + e[i + 1]) / 2)) { lo ??= e[i]; hi = e[i + 1] }
    if (lo == null) run = null; else { if (!run) runs.push(run = []); run.push([x, Math.max(-89.9, lo), Math.min(89.9, hi)]) }
  }
  return runs.filter(q => q.length > 1).map(q => ({ type: "Feature", properties: {}, geometry: { type: "Polygon", coordinates: [[...q.map(p => [p[0], p[2]]), ...q.reverse().map(p => [p[0], p[1]]), [q.at(-1)[0], q.at(-1)[2]]]] } }));
}
/* The rim of the globe glows on the side the sun is on: MapLibre takes a light direction in spherical degrees, pointing away from the sun. */
function sun() { const p = subsolar(now() * 1000), r = Math.PI / 180, x = -Math.cos(p[1] * r) * Math.sin(p[0] * r), y = -Math.sin(p[1] * r), z = -Math.cos(p[1] * r) * Math.cos(p[0] * r); map.setLight({ anchor: "map", position: [1.5, (Math.atan2(y, x) / r + 270) % 360, Math.acos(z) / r] }); map.getSource("night").setData(fc([0, -6, -12, -18].flatMap(a => dark(p, a)))) }

/* ---------------------------------------------------------------- pointer */
let drawing = null; export const isDrawing = () => !!drawing;
const HIT = ["alerts", "arrows", "still", "dots", "w-arrows", "w-still", "w-dots", "track-p", "hazards", "interference"];
function wire() {
  const pop = new ml.Popup({ closeButton: false, closeOnClick: false, offset: 14, className: "hover" }); let wait;
  const hit = p => { if (!map.ready) return null; const k = matchMedia("(pointer:coarse)").matches ? 14 : 5; return map.queryRenderedFeatures([[p.x - k, p.y - k], [p.x + k, p.y + k]], { layers: HIT.filter(l => map.getLayoutProperty(l, "visibility") !== "none") }).filter(f => !f.state?.dup).sort((a, b) => far(a, p) - far(b, p))[0] };
  const far = (f, p) => { const q = map.project(f.geometry.coordinates); return Math.hypot(q.x - p.x, q.y - p.y) - (f.layer.id === "alerts" && f.properties.s > 2 ? 4 : 0) };
  const theirs = p => { const l = map.getStyle().layers.map(l => l.id).filter(i => /^(space|signals)-/.test(i)); return l.length > 0 && map.queryRenderedFeatures(p, { layers: l }).length > 0 };      // marks a module answers for itself
  map.on("mousemove", e => { clearTimeout(wait); wait = setTimeout(() => {
    if (map.ready && !drawing && theirs(e.point)) return pop.remove(); const f = hit(e.point); map.getCanvas().style.cursor = drawing ? "crosshair" : f ? "pointer" : ""; if (!f || drawing) return pop.remove();
    const p = f.properties; let h; if (p.mmsi) h = card(p.name || "MMSI " + p.mmsi, [flag(p.flag), p.sog != null && `${p.sog} kn`, `heard ${ago(now() - (p.age_s || 0) - lag())}`], S.listed.has(p.mmsi) && "MMSI is on a sanctions list. Open to confirm.");
    else if (p.m) { const v = fleet.get(p.m); h = card(names[p.m] || "MMSI " + p.m, [TNAME[TYPES[v?.t ?? 0]], v?.sog != null && `${v.sog} kn`, v && !replay && `heard ${ago(v.ts)}`], v?.r >= 20 && `Risk ${v.r}`) } else h = card(...String(p.tip).split("\n").reduce((o, x, i) => (i ? o[1].push(x) : o[0] = x, o), ["", []]));
    pop.setLngLat(f.geometry.coordinates).setHTML(h).addTo(map) }, 40) });
  map.on("mouseout", () => { clearTimeout(wait); pop.remove() });
  map.on("click", e => { if (!map.ready) return; if (drawing) return addPoint(e.lngLat); if (theirs(e.point)) return; const f = hit(e.point); if (!f) return; pop.remove(); const p = f.properties; if (p.a && f.layer.id === "alerts") { show("alerts"); openAlert(p.a) } else if (p.m || p.mmsi) openShip(p.m || p.mmsi) });
  map.on("dblclick", e => { if (drawing) { e.preventDefault(); finishDraw() } });
  let t; map.on("moveend", () => { clearTimeout(t); t = setTimeout(() => tick(true), 500) });
}
const card = (t, l, w) => `<b>${esc(t)}</b><span>${l.filter(Boolean).map(esc).join(", ")}</span>${w ? `<em>${esc(w)}</em>` : ""}`;

/* ---------------------------------------------------------------- drawing a zone */
const plot = f => map.getSource("draw").setData(fc(f));
export function startDraw() { if (early()) return; if (phone.matches) hide(); drawing = []; map.doubleClickZoom.disable(); $("#hint").hidden = false; $("#hint").innerHTML = `<span>Click the map to add corners</span><button data-done>Finish</button><button data-cancel>Cancel</button>`; map.getCanvas().style.cursor = "crosshair" }
export function stopDraw() { drawing = null; $("#hint").hidden = true; plot([]); setTimeout(() => map.doubleClickZoom.enable(), 300); map.getCanvas().style.cursor = "" }
function addPoint(l) { const c = [+l.lng.toFixed(4), +l.lat.toFixed(4)], q = drawing.at(-1); if (q && q[0] === c[0] && q[1] === c[1]) return; drawing.push(c); plot([...drawing.map((c, i) => feat(i, ...c, {})), ...(drawing.length > 1 ? [path(drawing.length > 2 ? [...drawing, drawing[0]] : drawing)] : [])]) }
export function finishDraw() {
  const ring = drawing; if (ring.length < 3) return toast("A zone needs at least three corners"); if (ring.some(c => Math.abs(c[0]) > 180)) { stopDraw(); return toast("Zones cannot cross the 180° meridian") } stopDraw();
  dialog(`<h2>New zone</h2><label>Name<input name="name" required maxlength="80" autocomplete="off"></label><label>Vessel types<select name="types" multiple size="5">${opts(TNAME, "")}</select><span class="dim sm">Select none for all types</span></label><label>Severity<select name="severity">${opts({ 1: "Low", 2: "Medium", 3: "High", 4: "Critical" }, 2)}</select></label><label class="c"><input type="checkbox" name="on_enter" checked>Alert on entry</label><label class="c"><input type="checkbox" name="on_exit">Alert on exit</label><label class="c"><input type="checkbox" name="listed_only">High risk vessels only</label>${BTNS("Create zone")}`,
    f => addZone({ name: f.get("name"), ring, types: f.getAll("types"), severity: +f.get("severity"), on_enter: f.has("on_enter"), on_exit: f.has("on_exit"), listed_only: f.has("listed_only") }));
}
$("#hint").onclick = e => { if ("done" in e.target.dataset) finishDraw(); if ("cancel" in e.target.dataset) stopDraw() };

/* ---------------------------------------------------------------- toolbar */
const T = { in: ["Zoom in", '<path d="M12 5v14M5 12h14"/>'], out: ["Zoom out", '<path d="M5 12h14"/>'], globe: ["Globe or flat map (G)", '<circle cx="12" cy="12" r="8.500"/><path d="M3.500 12h17M12 3.500c5 5 5 12 0 17M12 3.500c-5 5-5 12 0 17"/>'], layers: ["Map layers (L)", '<path d="M12 4l9 5-9 5-9-5zM4 13.500l8 4.500 8-4.500"/>'], replay: ["Replay past traffic (R)", '<path d="M4 12a8 8 0 1 0 2.500-5.800M4 4v4.500h4.500M12 8v4.500l3 2"/>'], focus: ["Focus on the map (F)", '<path d="M4 9V4h5M20 9V4h-5M4 15v5h5M20 15v5h-5"/>'] };
function toolbar() { $("#tools").innerHTML = Object.entries(T).map(([k, [l, d]]) => `<button data-t="${k}" title="${l}" aria-label="${l}" ${k === "globe" ? `aria-pressed="${!flat}"` : k === "layers" ? `aria-expanded="${!$("#layers").hidden}" aria-controls="layers"` : ""}>${svg(d)}</button>`).join("") }
$("#tools").onclick = e => { const k = e.target.closest("button")?.dataset.t; if (k === "in") map.zoomIn(); if (k === "out") map.zoomOut(); if (k === "globe") toggleGlobe(); if (k === "layers") toggleLayers(); if (k === "replay") toggleReplay(); if (k === "focus") emit("focus") };
export function toggleLayers(open = $("#layers").hidden) {
  if (open && early()) return;
  const p = $("#layers"); p.hidden = !open; $("[data-t=layers]")?.setAttribute("aria-expanded", open); if (!open) return $("[data-t=layers]")?.focus();
  const ids = map.getStyle().layers.map(l => l.id); p.innerHTML = `<h2>Map layers</h2>` + Object.entries(LAYERS).filter(([k]) => !k.endsWith("-") || ids.some(i => i.startsWith(k))).map(([k, [l]]) => `<label><input type="checkbox" data-l="${k}" ${on[k] ? "checked" : ""}>${l}</label>`).join("") + `<h2>Symbols</h2><ul class="key">${KEY.map(([c, t]) => `<li><i class="${c}"></i>${t}</li>`).join("")}</ul>`; $("input", p).focus();
}
$("#layers").onchange = e => setLayer(e.target.dataset.l, e.target.checked);

/* ---------------------------------------------------------------- replay */
export function toggleReplay() {
  if (early()) return;
  const el = $("#replay"); if (!el.hidden) return stopReplay(); el.hidden = false; $("#legend").hidden = true; const t = now() - 6 * 3600;
  el.innerHTML = `<label>From (UTC)<input type="datetime-local" id="r-t" value="${new Date(t * 1000).toISOString().slice(0, 16)}"></label><label>Length<select id="r-h">${opts({ 1: "1 hour", 3: "3 hours", 6: "6 hours", 12: "12 hours", 24: "24 hours" }, 6)}</select></label><button class="primary" id="r-go">Load this view</button><button id="r-x">Exit replay</button>`;
  $("#r-x").onclick = stopReplay; $("#r-t").focus();
  $("#r-go").onclick = guard(async e => {
    const s = Date.parse($("#r-t").value + "Z") / 1000 | 0, h = +$("#r-h").value, b = bounds(); if (!s) throw Error("Choose a start time"); if (b[3] - b[1] > 45 || b[2] - b[0] > 70) throw Error("Zoom in to the area you want to replay first"); e.target.disabled = true; e.target.textContent = "Loading";
    try { const r = await api(`/replay?s=${b[1]}&w=${b[0]}&n=${b[3]}&e=${b[2]}&start=${s}&end=${s + h * 3600}`); if (!r.vessels.length) throw Error("No stored traffic here for that period. Replay covers the analysed areas since this system started."); play(r, s, s + h * 3600) } finally { e.target.disabled = false; e.target.textContent = "Load this view" } });
}
function play(r, a, z) {
  clearInterval(replay?.timer); replay = { t: a, run: true, timer: null }; worldFilter(); pulses(); for (const l of ["vectors", "ranked", "itracks", "alerts"]) map.setLayoutProperty(l, "visibility", "none"); ranked();
  $("#r-ui")?.remove(); $("#replay").insertAdjacentHTML("beforeend", `<div id="r-ui"><button id="r-p">Pause</button><input type="range" id="r-s" min="${a}" max="${z}" step="30" aria-label="Replay time"><span class="mono" id="r-c"></span><select id="r-v" aria-label="Speed">${opts({ 60: "60×", 300: "300×", 900: "900×", 1800: "1800×" }, 300)}</select><span class="dim">${num(r.vessels.length)}${r.total > r.vessels.length ? " of " + num(r.total) : ""} ships</span></div>`);
  const frame = () => { const t = replay.t, out = []; for (const [m, ty, p] of r.vessels) { let i = 0; while (i + 3 < p.length && p[i + 3] <= t) i += 3; if (p[i] > t || (i + 3 >= p.length && t - p[i] > 3600)) continue; let la = p[i + 1], lo = p[i + 2], h = 0, d = 0; if (i + 3 < p.length && p[i + 3] - p[i] < 7200) { const k = (t - p[i]) / (p[i + 3] - p[i]), dy = p[i + 4] - la, dx = p[i + 5] - lo; if (Math.abs(dx) < 90) { if (Math.abs(dx) + Math.abs(dy) > .001) { d = 1; h = (Math.atan2(dx * Math.cos(la * Math.PI / 180), dy) * 180 / Math.PI + 360) % 360 } la += dy * k; lo += dx * k } } const v = fleet.get(m); out.push(feat(m, lo, la, { m, g: groupOf(ty), r: v?.r || 0, h, d, o: 0, l: names[m] || "" })) } map.getSource("ships").setData(fc(out)); $("#r-s").value = t; $("#r-c").textContent = utc(t) };
  const btn = $("#r-p"); btn.onclick = () => { replay.run = !replay.run; if (replay.run && replay.t >= z) replay.t = a; btn.textContent = replay.run ? "Pause" : "Play" }; $("#r-s").oninput = e => { replay.t = +e.target.value; frame() };
  replay.timer = setInterval(() => { if (!replay?.run || document.hidden) return; replay.t = Math.min(z, replay.t + $("#r-v").value / 8); frame(); if (replay.t >= z) { replay.run = false; btn.textContent = "Play again" } }, 125); mark(); frame(); btn.focus();
}
function stopReplay() { clearInterval(replay?.timer); replay = null; $("#replay").hidden = true; $("#legend").hidden = false; for (const l of ["vectors", "ranked", "alerts"]) setLayer(l, on[l], true); draw(); drawAlerts(); $("[data-t=replay]")?.focus() }
