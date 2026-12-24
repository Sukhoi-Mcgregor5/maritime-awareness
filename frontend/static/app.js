const $ = (s, r = document) => r.querySelector(s), $$ = (s, r = document) => [...r.querySelectorAll(s)];
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const TYPES = ["unknown", "cargo", "tanker", "passenger", "fishing", "tug", "military", "pleasure", "highspeed", "service", "other"];
const TNAME = { unknown: "Unknown", cargo: "Cargo", tanker: "Tanker", passenger: "Passenger", fishing: "Fishing", tug: "Tug", military: "Military / law enforcement", pleasure: "Pleasure / sail", highspeed: "High-speed craft", service: "Service craft", other: "Other" };
const ATYPE = { listed: "Sanctioned vessel present", dark: "AIS gap", sts: "Possible ship-to-ship transfer", loiter: "Loitering", jump: "Position anomaly", identity: "Identity change", zone: "Zone activity", cable: "Slow over cable corridor", distress: "Distress beacon", watch: "Watchlist movement" };
const SEV = ["", "Low", "Medium", "High", "Critical"], DISP = { confirmed: "Confirmed", benign: "Benign", false_positive: "False positive" };
const GROUP = { cargo: ["Cargo", "--cargo", [1]], tanker: ["Tankers", "--tanker", [2]], fishing: ["Fishing", "--fishing", [4]], rest: ["All others", "--rest", [0, 3, 5, 6, 7, 8, 9, 10]] };
const css = v => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const region = new Intl.DisplayNames(["en"], { type: "region" });
const flag = c => { try { return c ? region.of(c) : "Unknown flag" } catch { return c } };
const nf = new Intl.NumberFormat("en"), num = n => n == null ? "–" : nf.format(n);
const utc = t => t ? new Date(t * 1000).toISOString().slice(0, 16).replace("T", " ") + "Z" : "–";
const ago = t => { const s = Math.max(0, now() - t); return s < 60 ? "now" : s < 3600 ? `${s / 60 | 0} min ago` : s < 172800 ? `${s / 3600 | 0} h ago` : `${s / 86400 | 0} d ago` };
const pos = (a, o) => `${Math.abs(a).toFixed(4)}° ${a < 0 ? "S" : "N"}, ${Math.abs(o).toFixed(4)}° ${o < 0 ? "W" : "E"}`;
const band = r => r >= 70 ? 4 : r >= 50 ? 3 : r >= 20 ? 2 : 1, BAND = ["", "Low", "Elevated", "High", "Critical"], BCOL = ["", "--ink3", "--warn", "--ser", "--crit"];
const pip = r => `<span class="pip r${band(r)}">${r}</span>`;
let skew = 0; const now = () => Math.floor(Date.now() / 1000) + skew;
const store = { get: (k, d) => { try { return JSON.parse(localStorage[k]) ?? d } catch { return d } }, set: (k, v) => { try { localStorage[k] = JSON.stringify(v) } catch { } } };

let me, map, sel = null, view = null, pulse = {}, lastAlert = 0;
const can = r => ({ viewer: 0, analyst: 1, admin: 2 })[me.role] >= r;

async function api(path, opt = {}) {
  if (opt.json) opt = { ...opt, method: opt.method || "POST", body: JSON.stringify(opt.json), headers: { "Content-Type": "application/json" } };
  const r = await fetch("/api" + path, opt);
  if (r.status === 401 && path !== "/login") { location.reload(); throw Error("Signed out") }
  if (!r.ok) { const d = (await r.json().catch(() => ({}))).detail; throw Error(Array.isArray(d) ? d.map(x => `${x.loc?.at(-1)}: ${x.msg}`).join("; ") : d || `Request failed (${r.status})`) }
  return opt.raw ? r : r.json();
}
function toast(msg, fn) {
  const e = document.createElement(fn ? "button" : "div"); e.textContent = msg; $("#toasts").append(e);
  if (fn) e.onclick = () => { fn(); e.remove() }; setTimeout(() => e.remove(), fn ? 12000 : 5000);
}
const guard = f => async (...a) => { try { return await f(...a) } catch (e) { toast(e.message) } };
function dialog(html, submit) {
  const d = $("#dlg"); d.innerHTML = `<form class="stack">${html}<p class="err"></p></form>`; d.showModal();
  $("form", d).onsubmit = async e => { e.preventDefault(); if (e.submitter?.value === "cancel") return d.close(); try { await submit?.(new FormData(e.target)); d.close() } catch (x) { $(".err", d).textContent = x.message } };
}
const BTNS = l => `<div class="two"><button class="primary">${l}</button><button value="cancel" formnovalidate>Cancel</button></div>`;

/* ---------------------------------------------------------------- live picture */
const fleet = new Map(); let names = {}, hidden = new Set(store.get("hidden", [])), onlyRisk = false, lastWorld = 0, lastBox = 0, boxKey = "", replay = null;
const groupOf = t => t === 1 ? "cargo" : t === 2 ? "tanker" : t === 4 ? "fishing" : "rest";
async function pull(box, since) {
  const r = await api(`/live?since=${since}` + (box ? `&s=${box[1]}&w=${box[0]}&n=${box[3]}&e=${box[2]}` : ""), { raw: true }), d = new DataView(await r.arrayBuffer());
  const t = d.getUint32(0, true), n = d.getUint32(4, true); skew = t - Math.floor(Date.now() / 1000);
  for (let i = 0, o = 8; i < n; i++, o += 20) {
    const sog = d.getUint16(o + 12, true), h = d.getUint16(o + 14, true);
    const id = d.getUint32(o, true), old = fleet.get(id), nv = { lat: d.getInt32(o + 4, true) / 1e5, lon: d.getInt32(o + 8, true) / 1e5, sog: sog === 65535 ? null : sog / 10, h: h === 65535 ? null : h, t: d.getUint8(o + 16), r: d.getUint8(o + 17), ts: t - d.getUint16(o + 18, true) * 60 };
    fleet.set(id, old && old.ts > nv.ts + 60 ? { ...old, t: nv.t, r: nv.r } : nv);
  }
  return t;
}
const bounds = () => { const b = map.getBounds(), w = Math.max(-180, b.getWest()), e = Math.min(180, b.getEast()); return [w, Math.max(-90, b.getSouth()), e, Math.min(90, b.getNorth())].map(x => +x.toFixed(3)) };
let busy = false;
async function tick(force) {
  if (document.hidden || busy || !map) return; busy = true;
  try {
    const k = pulse.slow ? 3 : 1, t = now();
    if (t - lastWorld >= (map.getZoom() < 5 ? 30 : 90) * k) { lastWorld = await pull(null, lastWorld ? lastWorld - 1 : 0); draw() }
    else if (map.getZoom() >= 5 && (t - lastBox >= 10 * k || force)) { const b = bounds(), key = b.join(); const s = Math.max(lastWorld, key === boxKey ? lastBox : 0) - 1; lastBox = await pull(b, s); boxKey = key; draw() }
    if (map.getZoom() >= 8.5 && !replay) { const b = bounds(); names = await api(`/names?s=${b[1]}&w=${b[0]}&n=${b[3]}&e=${b[2]}`).then(x => namesKey === b.join() ? names : (namesKey = b.join(), x)); draw() }
  } catch (e) { console.warn(e) } finally { busy = false }
}
let namesKey = "";
const feat = (id, lon, lat, p) => ({ type: "Feature", id, geometry: { type: "Point", coordinates: [lon, lat] }, properties: p });
const fc = f => ({ type: "FeatureCollection", features: f });
function draw() {
  if (replay || !map?.getSource("ships")) return;
  const cut = now() - 86400, out = [], n = { risk: 0 };
  for (const [m, v] of fleet) {
    if (v.ts < cut) { fleet.delete(m); continue }
    if (now() - v.ts > 3600 && on.world && worldSeen.get(m) > v.ts) continue;   // the network heard it later, elsewhere
    const g = groupOf(v.t); if (v.r >= 50) n.risk++;
    if ((onlyRisk && v.r < 50) || (hidden.has(g) && v.r < 50) || (hidden.has(g) && !onlyRisk)) continue;
    out.push(feat(m, +v.lon.toFixed(5), +v.lat.toFixed(5), { m, g, r: v.r, h: v.h ?? 0, d: v.h == null || (v.sog ?? 0) < .5 ? 0 : 1, o: now() - v.ts > 7200 ? 1 : 0, l: names[m] || "" }));
  }
  map.getSource("ships").setData(fc(out)); legend(n); worldFilter(); mark();
}
function legend(n) {
  $("#legend").innerHTML = Object.entries(GROUP).map(([k, [l, c]]) => `<button data-g="${k}" class="${hidden.has(k) ? "off" : ""}" aria-pressed="${!hidden.has(k)}"><i style="background:var(${c})"></i>${l}</button>`).join("") +
    `<button data-risk aria-pressed="${onlyRisk}"><i class="ring"></i>${onlyRisk ? "Showing high risk only" : "High risk"} <span class="dim">${num(n.risk)}</span></button>`;
}
$("#legend").onclick = e => { const b = e.target.closest("button"); if (!b) return; if (b.dataset.g) { hidden.has(b.dataset.g) ? hidden.delete(b.dataset.g) : hidden.add(b.dataset.g); store.set("hidden", [...hidden]) } else onlyRisk = !onlyRisk; draw() };
let selPos = null; function mark() { const v = sel && fleet.get(sel), c = v ? [v.lon, v.lat] : selPos; map.getSource("sel")?.setData(fc(sel && c && !replay ? [feat(1, ...c, {})] : [])) }

const DSET = { us_ofac_sdn: "US OFAC SDN list", us_trade_csl: "US Consolidated Screening List", ua_war_sanctions: "Ukraine war sanctions register", eu_sanctions_map: "EU sanctions map", eu_journal_sanctions: "EU Official Journal", eu_fsf: "EU financial sanctions", ca_dfatd_sema_sanctions: "Canada SEMA", ch_seco_sanctions: "Switzerland SECO", gb_fcdo_sanctions: "UK sanctions list", un_1718_vessels: "UN 1718 (DPRK) vessels", mc_fund_freezes: "Monaco asset freezes", fr_tresor_gels_avoir: "France asset freezes", be_fod_sanctions: "Belgium sanctions", us_cbp_forced_labor: "US CBP forced labour", tokyo_mou_detention: "Tokyo MoU detention", black_sea_mou_detention: "Black Sea MoU detention", abuja_mou_detention: "Abuja MoU detention", paris_mou_banned: "Paris MoU ban" };
const dsets = s => s.split(";").map(d => DSET[d] || d.replace(/_/g, " ")).join(", ");
const SOURCES = [["Ship positions", "https://openwaters.io/ais/#license", "Open Waters AIS", "Volunteer database under ODbL 1.0. Personal, non-commercial use"], ["", "https://www.aishub.net", "AISHub contributors", "Positions may be displayed, not redistributed"], ["", "https://www.digitraffic.fi/en/marine-traffic/", "Fintraffic / digitraffic.fi", "CC BY 4.0"], ["", "https://www.barentswatch.no", "BarentsWatch, Norwegian Coastal Administration", "NLOD 2.0"], ["", "https://www.dma.dk", "Danish Maritime Authority", "Historical tracks"], ["Sanctions and detentions", "https://www.opensanctions.org", "OpenSanctions", "CC BY-NC 4.0, non-commercial"], ["Base map", "https://carto.com/attributions", "CARTO, OpenStreetMap contributors", "ODbL"], ["Sea marks", "https://www.openseamap.org", "OpenSeaMap", "CC BY-SA 2.0"], ["Submarine cables", "https://www.submarinecablemap.com", "TeleGeography", "CC BY-NC-SA, indicative routes"], ["Maritime boundaries", "https://www.marineregions.org", "Flanders Marine Institute", "CC BY 4.0"], ["Sign-in locations", "https://db-ip.com", "IP Geolocation by DB-IP", "CC BY 4.0, approximate"], ["Weather", "https://open-meteo.com", "Open-Meteo", "CC BY 4.0"], ["Hazards", "https://www.gdacs.org", "GDACS", "UN and European Commission"]];
function sources() { const d = $("#dlg"); d.innerHTML = `<div class="stack src"><h2>Data sources</h2><div>${SOURCES.map(([k, u, n, l]) => `${k ? `<h3>${k}</h3>` : ""}<p><a href="${u}" target="_blank" rel="noopener">${n}</a> <span class="dim sm">${l}</span></p>`).join("")}</div><p class="dim sm">Not for navigation. AIS can be wrong, missing or falsified.</p><div><button autofocus>Close</button></div></div>`; $("button[autofocus]", d).onclick = () => d.close(); d.showModal() }

/* ---------------------------------------------------------------- map */
const LAYERS = { world: ["Ships worldwide", 1], areas: ["Analysed areas", 1], alerts: ["Open alerts", 1], zones: ["Monitored zones", 1], cables: ["Submarine cables (indicative)", 0], eez: ["Maritime boundaries (EEZ)", 0], seamarks: ["Sea marks (zoom in)", 0], hazards: ["Storms and hazards", 1], interference: ["Suspected GNSS interference", 1] };
const on = store.get("layers", Object.fromEntries(Object.entries(LAYERS).map(([k, v]) => [k, !!v[1]])));
function arrow(c) { const k = document.createElement("canvas"); k.width = k.height = 40; const x = k.getContext("2d"); x.translate(20, 20); x.beginPath(); x.moveTo(0, -16); x.lineTo(9, 13); x.lineTo(0, 8); x.lineTo(-9, 13); x.closePath(); x.fillStyle = c; x.strokeStyle = "#0a0f14"; x.lineWidth = 2; x.fill(); x.stroke(); return x.getImageData(0, 0, 40, 40) }
function initMap() {
  map = new maplibregl.Map({ container: "map", style: "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json", center: [5, 40], zoom: 2.6, minZoom: 1.5, maxZoom: 17, hash: "map", attributionControl: { compact: false }, dragRotate: false });
  map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");
  map.addControl(new maplibregl.ScaleControl({ unit: "nautical" }), "bottom-right");
  map.addControl({ onAdd() { const e = this.e = document.createElement("div"); e.className = "maplibregl-ctrl srcbtn"; e.innerHTML = `<button class="link sm" data-sources>Data sources</button>`; return e }, onRemove() { this.e.remove() } }, "bottom-right");
  const col = ["match", ["get", "g"], ...Object.entries(GROUP).filter(([k]) => k !== "rest").flatMap(([k, v]) => [k, css(v[1])]), css("--rest")];
  map.on("load", () => {
    const src = (id, extra = {}) => map.addSource(id, { type: "geojson", data: fc([]), ...extra }), font = ["Montserrat Regular", "Open Sans Regular"];
    const glyph = map.getStyle().layers.find(l => l.layout?.["text-font"])?.layout["text-font"] || font;
    for (const g in GROUP) map.addImage("s-" + g, arrow(css(GROUP[g][1])), { pixelRatio: 2 });
    map.addSource("eez", { type: "raster", tileSize: 512, tiles: ["https://geo.vliz.be/geoserver/MarineRegions/wms?service=WMS&version=1.1.1&request=GetMap&layers=MarineRegions:eez_boundaries&styles=&format=image/png&transparent=true&srs=EPSG:3857&width=512&height=512&bbox={bbox-epsg-3857}"] });
    map.addLayer({ id: "eez", type: "raster", source: "eez", paint: { "raster-opacity": .45 } });
    src("cables", { data: on.cables ? "/cables.json" : fc([]) }); map.addLayer({ id: "cables", type: "line", source: "cables", paint: { "line-color": "#b7a5f5", "line-width": 1, "line-opacity": .5 } });
    map.addSource("seamarks", { type: "raster", tileSize: 256, minzoom: 7, tiles: ["https://tiles.openseamap.org/seamark/{z}/{x}/{y}.png"] }); map.addLayer({ id: "seamarks", type: "raster", source: "seamarks", minzoom: 7 });
    src("zones"); map.addLayer({ id: "zones", type: "fill", source: "zones", paint: { "fill-color": css("--act"), "fill-opacity": .08 } }); map.addLayer({ id: "zones-l", type: "line", source: "zones", paint: { "line-color": css("--act"), "line-width": 1.4, "line-dasharray": [3, 2] } });
    src("draw"); map.addLayer({ id: "draw", type: "line", source: "draw", paint: { "line-color": css("--act"), "line-width": 2 } }); map.addLayer({ id: "draw-p", type: "circle", source: "draw", paint: { "circle-radius": 4, "circle-color": css("--act") } });
    src("interference"); map.addLayer({ id: "interference", type: "circle", source: "interference", paint: { "circle-color": css("--warn"), "circle-opacity": .13, "circle-stroke-color": css("--warn"), "circle-stroke-width": 1, "circle-radius": ["interpolate", ["exponential", 2], ["zoom"], 2, 7, 8, 160] } });
    src("track"); map.addLayer({ id: "track", type: "line", source: "track", filter: ["==", ["geometry-type"], "LineString"], layout: { "line-join": "round" }, paint: { "line-color": "#e6edf2", "line-width": 1.8, "line-opacity": .85, } });
    map.addLayer({ id: "track-p", type: "circle", source: "track", minzoom: 7, filter: ["==", ["geometry-type"], "Point"], paint: { "circle-radius": 2.6, "circle-color": "#e6edf2" } });
    map.addSource("world", { type: "vector", url: "https://ais.openwaters.io/v1/vessels/tiles.json?kind=vessel", promoteId: "mmsi" });
    const grp = ["let", "t", ["coalesce", ["get", "type"], 0], ["case", ["all", [">=", ["var", "t"], 70], ["<", ["var", "t"], 80]], "cargo", ["all", [">=", ["var", "t"], 80], ["<", ["var", "t"], 90]], "tanker", ["==", ["var", "t"], 30], "fishing", "rest"]];
    const wcol = ["match", grp, ...Object.entries(GROUP).filter(([k]) => k !== "rest").flatMap(([k, v]) => [k, css(v[1])]), css("--rest")], vis = o => ["case", ["boolean", ["feature-state", "dup"], false], 0, [">", ["coalesce", ["get", "age_s"], 0], 7200], o * .45, o];
    const moving = ["all", [">=", ["coalesce", ["get", "sog"], 0], .5], ["has", "hdg"]]; worldGroup = grp; worldBase = { "w-arrows": moving, "w-still": ["!", moving], "w-dots": true };
    const W = { source: "world", "source-layer": "vessels" };
    map.addLayer({ id: "w-dots", type: "circle", ...W, maxzoom: 6, paint: { "circle-color": wcol, "circle-opacity": vis(.85), "circle-radius": ["interpolate", ["linear"], ["zoom"], 2, 1.2, 6, 2.8] } });
    map.addLayer({ id: "w-still", type: "circle", ...W, minzoom: 6, paint: { "circle-color": wcol, "circle-opacity": vis(.95), "circle-radius": ["interpolate", ["linear"], ["zoom"], 6, 2.5, 12, 5] } });
    map.addLayer({ id: "w-arrows", type: "symbol", ...W, minzoom: 6, layout: { "icon-image": ["concat", "s-", grp], "icon-rotate": ["get", "hdg"], "icon-rotation-alignment": "map", "icon-allow-overlap": true, "icon-size": ["interpolate", ["linear"], ["zoom"], 6, .5, 12, 1.05] }, paint: { "icon-opacity": vis(.95) } });
    map.addLayer({ id: "w-listed", type: "circle", ...W, paint: { "circle-color": "transparent", "circle-stroke-color": css("--warn"), "circle-stroke-width": 1.5, "circle-stroke-opacity": ["case", ["boolean", ["feature-state", "dup"], false], 0, ["boolean", ["feature-state", "listed"], false], 1, 0], "circle-radius": ["interpolate", ["linear"], ["zoom"], 2, 4, 6, 9, 12, 14] } });
    map.addLayer({ id: "w-names", type: "symbol", ...W, minzoom: 8.5, filter: ["has", "name"], layout: { "text-field": ["get", "name"], "text-font": glyph, "text-size": 11, "text-offset": [0, 1.3], "text-anchor": "top", "text-optional": true }, paint: { "text-color": "#cfdbe3", "text-halo-color": "#0a0f14", "text-halo-width": 1.4, "text-opacity": vis(1) } });
    map.on("idle", dedupe); setInterval(() => { if (!document.hidden && on.world && !replay) map.refreshTiles("world") }, 30e3);
    src("areas"); map.addLayer({ id: "areas", type: "line", source: "areas", paint: { "line-color": css("--act"), "line-width": 1, "line-opacity": .55 } });
    src("ships");
    const fade = ["case", ["==", ["get", "o"], 1], .4, .95], risky = [">=", ["get", "r"], 50];
    map.addLayer({ id: "risk", type: "circle", source: "ships", filter: risky, paint: { "circle-color": "transparent", "circle-stroke-color": css("--crit"), "circle-stroke-width": 1.6, "circle-radius": ["interpolate", ["linear"], ["zoom"], 2, 4, 6, 9, 12, 14] } });
    map.addLayer({ id: "dots", type: "circle", source: "ships", maxzoom: 6, paint: { "circle-color": col, "circle-opacity": fade, "circle-radius": ["interpolate", ["linear"], ["zoom"], 2, 1.3, 6, 3] } });
    map.addLayer({ id: "arrows", type: "symbol", source: "ships", minzoom: 6, filter: ["==", ["get", "d"], 1], layout: { "icon-image": ["concat", "s-", ["get", "g"]], "icon-rotate": ["get", "h"], "icon-rotation-alignment": "map", "icon-allow-overlap": true, "icon-size": ["interpolate", ["linear"], ["zoom"], 6, .5, 12, 1.05] }, paint: { "icon-opacity": fade } });
    map.addLayer({ id: "still", type: "circle", source: "ships", minzoom: 6, filter: ["==", ["get", "d"], 0], paint: { "circle-color": col, "circle-opacity": fade, "circle-stroke-color": "#0a0f14", "circle-stroke-width": 1, "circle-radius": ["interpolate", ["linear"], ["zoom"], 6, 2.5, 12, 5] } });
    map.addLayer({ id: "names", type: "symbol", source: "ships", minzoom: 8.5, filter: ["!=", ["get", "l"], ""], layout: { "text-field": ["get", "l"], "text-font": glyph, "text-size": 11, "text-offset": [0, 1.3], "text-anchor": "top", "text-optional": true }, paint: { "text-color": "#cfdbe3", "text-halo-color": "#0a0f14", "text-halo-width": 1.4 } });
    src("hazards"); map.addLayer({ id: "hazards", type: "circle", source: "hazards", paint: { "circle-radius": 8, "circle-color": "transparent", "circle-stroke-color": css("--ser"), "circle-stroke-width": 2.5 } });
    src("alerts"); map.addLayer({ id: "alerts", type: "circle", source: "alerts", paint: { "circle-radius": ["interpolate", ["linear"], ["zoom"], 2, 3.5, 8, 7], "circle-color": ["match", ["get", "s"], 4, css("--crit"), 3, css("--ser"), 2, css("--warn"), css("--ink3")], "circle-stroke-color": "#0a0f14", "circle-stroke-width": 1.5 } });
    src("sel"); map.addLayer({ id: "sel", type: "circle", source: "sel", paint: { "circle-radius": 15, "circle-color": "transparent", "circle-stroke-color": "#fff", "circle-stroke-width": 2 } });
    for (const k in LAYERS) setLayer(k, on[k]);
    map.ready = true; draw(); tick(); loadZones(); loadAlertsLayer(); slowLayers(); setInterval(slowLayers, 900e3);
    const v = new URLSearchParams(location.hash.slice(1)).get("v"); if (v) open(+v, true);
  });
  const pop = new maplibregl.Popup({ closeButton: false, closeOnClick: false, offset: 12 });
  const hit = p => map.ready ? map.queryRenderedFeatures([[p.x - 5, p.y - 5], [p.x + 5, p.y + 5]], { layers: ["alerts", "arrows", "still", "dots", "w-arrows", "w-still", "w-dots", "hazards", "interference"].filter(l => map.getLayoutProperty(l, "visibility") !== "none") }).find(f => !f.state?.dup) : null;
  let wait; map.on("mousemove", e => { clearTimeout(wait); wait = setTimeout(async () => {
    const f = hit(e.point); map.getCanvas().style.cursor = drawing ? "crosshair" : f ? "pointer" : ""; if (!f || drawing) return pop.remove();
    const p = f.properties; let h;
    if (p.mmsi) h = `<b>${esc(p.name || "MMSI " + p.mmsi)}</b><br>${esc(flag(p.flag))}${p.sog != null ? `, ${p.sog} kn` : ""}${listed.has(p.mmsi) ? "<br>MMSI is on a sanctions list, open to confirm" : ""}`; else if (p.m) { const v = fleet.get(p.m); h = `<b>${esc(names[p.m] || "MMSI " + p.m)}</b><br>${TNAME[TYPES[v?.t ?? 0]]}${v?.sog != null ? `, ${v.sog} kn` : ""}${v?.r >= 20 ? `, risk ${v.r}` : ""}` } else h = esc(p.tip);
    pop.setLngLat(f.geometry.coordinates).setHTML(h).addTo(map) }, 40) });
  map.on("click", e => { if (drawing) return addPoint(e.lngLat); const f = hit(e.point); if (!f) return; const p = f.properties; if (p.a) { show("alerts"); openAlert(p.a) } else if (p.m || p.mmsi) open(p.m || p.mmsi) });
  map.on("dblclick", e => { if (drawing) { e.preventDefault(); finishDraw() } });
  map.on("moveend", () => { clearTimeout(map.t); map.t = setTimeout(() => tick(true), 500) });
  map.on("error", e => console.warn("map", e.error?.message));
}
function setLayer(k, v) { on[k] = v; store.set("layers", on); if (k === "world") worldFilter(); for (const l of [k, k + "-l"]) if (map.getLayer(l)) map.setLayoutProperty(l, "visibility", v ? "visible" : "none"); if (k === "cables" && v) map.getSource("cables").setData("/cables.json") }
const slowLayers = guard(async () => {
  listed = new Set(await api("/layers/listed")); dedupe();
  map.getSource("areas").setData(fc((await api("/layers/areas")).map(({ box: [s, w, n, e] }) => ({ type: "Feature", properties: {}, geometry: { type: "Polygon", coordinates: [[[w, s], [e, s], [e, n], [w, n], [w, s]]] } }))));
  map.getSource("hazards").setData(fc((await api("/layers/hazards")).map((h, i) => feat(i, h.lon, h.lat, { tip: `${h.kind}: ${h.name} (${h.level})` }))));
  map.getSource("interference").setData(fc((await api("/layers/interference")).map((h, i) => feat(i, h.lon + .5, h.lat + .5, { tip: `${h.n} vessels with displaced positions in the last 6 h` }))));
});
/* World tiles come straight from Open Waters. Ships the server also tracks are hidden there, so each appears once. */
let worldGroup, worldBase, listed = new Set(); const worldSeen = new Map();
function dedupe() {
  if (!map.ready || !on.world) return; let ch = 0;
  for (const f of map.querySourceFeatures("world", { sourceLayer: "vessels" })) {
    const m = f.id, v = fleet.get(m), ts = now() - (f.properties.age_s || 0); if (worldSeen.size > 60000) worldSeen.clear(); if (!worldSeen.has(m) && v && now() - v.ts > 3600) ch = 1; worldSeen.set(m, ts); if (v && ts > v.ts + 60 && map.getZoom() >= 7) { const p = f.properties, [lo, la] = f.geometry.coordinates; Object.assign(v, { lon: lo, lat: la, ts, sog: p.sog ?? v.sog, h: p.hdg ?? v.h }); ch = 1 } if (f.properties.name) names[m] ??= f.properties.name;
    const st = { dup: !!v && (now() - v.ts <= 3600 || v.ts >= ts), listed: listed.has(m) }, o = map.getFeatureState({ source: "world", sourceLayer: "vessels", id: m });
    if (!!o.dup !== st.dup || !!o.listed !== st.listed) map.setFeatureState({ source: "world", sourceLayer: "vessels", id: m }, st);
  } if (ch) draw();
}
function worldFilter() { if (!worldBase) return; for (const [l, b] of Object.entries(worldBase)) map.setFilter(l, ["all", b === true ? ["literal", true] : b, ["!", ["in", worldGroup, ["literal", [...hidden]]]]]); for (const l of ["w-dots", "w-still", "w-arrows", "w-names", "w-listed"]) map.setLayoutProperty(l, "visibility", on.world && !replay && (!onlyRisk || l === "w-listed") ? "visible" : "none") }
const loadAlertsLayer = guard(async () => { const a = (await api("/alerts?status=open&limit=500")).items; map.getSource("alerts")?.setData(fc(a.filter(x => x.lat != null).map(x => feat(x.id, x.lon, x.lat, { a: x.id, s: x.severity, tip: `${x.label}: ${x.name}` })))) });
$("#b-layers").onclick = e => { const p = $("#layers"); p.hidden = !p.hidden; e.target.setAttribute("aria-expanded", !p.hidden); p.innerHTML = Object.entries(LAYERS).map(([k, [l]]) => `<label><input type="checkbox" data-l="${k}" ${on[k] ? "checked" : ""}>${l}</label>`).join("") };
$("#layers").onchange = e => setLayer(e.target.dataset.l, e.target.checked);

/* ---------------------------------------------------------------- vessel file */
const hash = () => { const h = new URLSearchParams(location.hash.slice(1)); sel ? h.set("v", sel) : h.delete("v"); history.replaceState(null, "", "#" + decodeURIComponent(h.toString())) };
const open = guard(async (m, fly) => {
  const f = $("#file"); sel = m; f.hidden = false; f.innerHTML = `<p class="empty">Loading vessel</p>`; hash(); setTimeout(() => map.resize(), 0);
  let v; try { v = await api(`/vessels/${m}`) } catch (e) { closeFile(); throw e } if (sel !== m) return;
  if (v.lat != null && v.analysed && !fleet.has(m) && v.ts > now() - 86400) fleet.set(m, { lat: v.lat, lon: v.lon, sog: v.sog, h: v.hdg ?? v.cog, t: TYPES.indexOf(v.type), r: v.risk, ts: v.ts });
  file(v); selPos = v.lat == null ? null : [v.lon, v.lat]; mark(); if (fly && v.lat != null) map.flyTo({ center: [v.lon, v.lat], zoom: Math.max(map.getZoom(), 9), duration: 900 }); track(m, 24); weather(v);
});
function closeFile() { sel = null; $("#file").hidden = true; map.getSource("track")?.setData(fc([])); mark(); hash(); setTimeout(() => map.resize(), 0) }
const row = (k, v) => v == null || v === "" ? "" : `<dt>${k}</dt><dd>${v}</dd>`;
function file(v) {
  const b = band(v.risk), L = v.listing;
  $("#file").innerHTML = `<div class="vh"><div class="row"><h2>${esc(v.name || "Unnamed vessel")}</h2><button class="ghost" data-x aria-label="Close vessel file">Close</button></div>
   <div class="dim">${esc(TNAME[v.type])}, ${esc(flag(v.flag))}</div>
   <div class="acts"><button data-fly ${v.lat == null ? "disabled" : ""}>Centre</button>${can(1) ? `<button data-watch>${v.watched ? "Stop watching" : "Watch"}</button><button data-askai>Ask analyst</button>` : ""}<button data-report>Report</button></div></div>
  <div class="scroll pad">
   <div class="risk"><strong>${v.risk}</strong><div class="meter"><i style="width:${Math.max(2, v.risk)}%;background:var(${BCOL[b]})"></i></div><span>${BAND[b]} risk</span></div>
   ${v.factors.length ? `<ul class="fac">${v.factors.map(([p, w]) => `<li><b class="mono">+${p}</b>${esc(w)}</li>`).join("")}</ul>` : `<p class="dim sm" style="margin-top:8px">No risk factors found.</p>`}${v.analysed ? "" : `<p class="dim sm" style="margin-top:8px">Outside the analysed areas, so behaviour is not monitored. Sanctions and identity checks still apply.</p>`}
   ${L ? `<div class="list ${L.match === "mmsi" ? "soft" : ""}"><b>${esc(L.name)}</b> <span class="tag">${{ imo: "IMO match", "mmsi+name": "MMSI and name match", mmsi: "MMSI only, unconfirmed" }[L.match]}</span><p class="sm" style="margin:5px 0">${esc(dsets(L.datasets))}</p><a href="${esc(L.url)}" target="_blank" rel="noopener noreferrer">Open source record</a></div>` : ""}
   <h3>Voyage</h3><dl>${row("Position", v.lat == null ? "Not received" : pos(v.lat, v.lon))}${row("Last heard", `${utc(v.ts)} (${ago(v.ts)})`)}${row("Speed / course", v.sog == null ? null : `${v.sog} kn${v.cog != null ? ` / ${Math.round(v.cog)}°` : ""}`)}${row("Status", esc(v.nav))}${row("Destination", esc(v.dest))}${row("ETA (crew)", esc(v.eta))}${row("Nearest port", v.port ? `${esc(v.port[0])}, ${v.port[1]} NM` : null)}${row("From land", v.shore_nm == null ? null : v.shore_nm >= 250 ? "Over 250 NM" : `${v.shore_nm} NM`)}</dl>
   <div id="wx"></div>
   <h3>Identity</h3><dl>${row("MMSI", v.mmsi)}${row("IMO", v.imo ? v.imo + (v.imo_valid ? "" : ` <span class="err">invalid check digit</span>`) : null)}${row("Call sign", esc(v.callsign))}${row("Size", v.length ? `${v.length} × ${v.beam || "?"} m` : null)}${row("Draught", v.draught ? v.draught + " m" : null)}${row("Built", v.built)}${row("AIS class", v.klass)}${row("Heard by", esc({ aishub: "AISHub", station: "Volunteer receiver", udp: "Volunteer receiver", digitraffic: "Finnish government", barentswatch: "Norwegian government" }[v.source] || v.source))}${row("First seen", utc(v.first_seen))}</dl>
   <h3>Track</h3><div class="two"><select id="hrs" style="width:auto">${[[6, "6 hours"], [24, "24 hours"], [72, "3 days"], [168, "7 days"], [336, "14 days"]].map(([h, l]) => `<option value="${h}" ${h === 24 ? "selected" : ""}>${l}</option>`).join("")}</select><button data-dl="csv">CSV</button><button data-dl="geojson">GeoJSON</button></div><div id="spd" class="chart" style="margin-top:10px"></div>
   ${v.alerts.length ? `<h3>Alerts</h3>${v.alerts.map(a => `<div class="note"><button class="link" data-al="${a.id}">${esc(a.label)}</button> <span class="dim sm">${utc(a.ts)}</span><br>${esc(a.title)}</div>`).join("")}` : ""}
   ${v.identity.length ? `<h3>Broadcast identity changes</h3>${v.identity.map(i => `<div class="note sm">${utc(i.ts)} ${esc(i.field)}: ${esc(i.old)} → ${esc(i.new)}</div>`).join("")}` : ""}
   ${can(1) || v.notes.length ? `<h3>Notes</h3>${v.notes.map(n => `<div class="note">${esc(n.body)}<br><span class="dim sm">${esc(n.user)}, ${utc(n.ts)}</span></div>`).join("")}` : ""}
   ${can(1) ? `<form id="vn" class="stack"><textarea name="body" rows="2" placeholder="Add a note" required maxlength="4000"></textarea><div><button>Save note</button></div></form>` : ""}</div>`;
  const f = $("#file");
  f.onclick = guard(async e => { const b = e.target.closest("button"); if (!b) return; const d = b.dataset;
    if ("x" in d) closeFile(); else if ("fly" in d) map.flyTo({ center: [v.lon, v.lat], zoom: Math.max(map.getZoom(), 10) });
    else if ("watch" in d) { await api(`/watch/${v.mmsi}`, v.watched ? { method: "DELETE" } : { method: "PUT", json: {} }); open(v.mmsi) }
    else if ("askai" in d) { show("analyst"); ask(`Assess ${v.name || "vessel"} (MMSI ${v.mmsi}): who it is, what it has been doing, and what deserves attention.`) }
    else if ("report" in d) window.open(`/report?mmsi=${v.mmsi}`, "_blank", "noopener"); else if (d.dl) location.href = `/api/vessels/${v.mmsi}/track?hours=${$("#hrs").value}&format=${d.dl}`;
    else if (d.al) { show("alerts"); openAlert(+d.al) } });
  $("#hrs").onchange = e => track(v.mmsi, +e.target.value, true);
  if ($("#vn")) $("#vn").onsubmit = guard(async e => { e.preventDefault(); await api(`/vessels/${v.mmsi}/notes`, { json: { body: new FormData(e.target).get("body") } }); open(v.mmsi) });
}
const track = guard(async (m, h, fit) => {
  const p = (await api(`/vessels/${m}/track?hours=${h}`)).points; if (sel !== m) return;
  const segs = []; let cur = []; p.forEach((a, i) => { const q = p[i - 1]; if (q && (a[0] - q[0] > 7200 || Math.abs(a[2] - q[2]) > 180)) { segs.push(cur); cur = [] } cur.push([a[2], a[1]]) }); segs.push(cur);
  map.getSource("track").setData(fc([...segs.filter(s => s.length > 1).map(s => ({ type: "Feature", properties: {}, geometry: { type: "LineString", coordinates: s } })), ...p.map((a, i) => feat(i, a[2], a[1], {}))]));
  if (fit && p.length > 1) { const b = new maplibregl.LngLatBounds(); p.forEach(a => b.extend([a[2], a[1]])); map.fitBounds(b, { padding: 70, maxZoom: 12 }) }
  const s = p.filter(a => a[3] != null).map(a => [a[0], a[3]]); if (s.length > 2) line($("#spd"), s, { label: "Speed", unit: " kn", h: 84 }); else $("#spd").innerHTML = `<p class="dim sm">${p.length ? "Not enough positions to chart speed yet." : "No positions stored in this period."}</p>`;
});
async function weather(v) {
  if (v.lat == null) return;
  try {
    const q = `latitude=${v.lat.toFixed(2)}&longitude=${v.lon.toFixed(2)}`, j = u => fetch(u).then(r => r.ok ? r.json() : {}).catch(() => ({}));
    const [a, b] = await Promise.all([j(`https://api.open-meteo.com/v1/forecast?${q}&current=wind_speed_10m,wind_gusts_10m,wind_direction_10m,visibility,temperature_2m&wind_speed_unit=kn`), j(`https://marine-api.open-meteo.com/v1/marine?${q}&current=wave_height,wave_period`)]);
    if (sel !== v.mmsi || !a.current) return; const c = a.current, w = b.current || {};
    $("#wx").innerHTML = `<h3>Weather there now</h3><dl>${row("Wind", `${Math.round(c.wind_speed_10m)} kn from ${c.wind_direction_10m}°, gusts ${Math.round(c.wind_gusts_10m)} kn`)}${row("Waves", w.wave_height == null ? null : `${w.wave_height} m, ${w.wave_period ?? "?"} s`)}${row("Visibility", c.visibility == null ? null : `${(c.visibility / 1852).toFixed(1)} NM`)}${row("Air", `${c.temperature_2m} °C`)}</dl>`;
  } catch { }
}

/* ---------------------------------------------------------------- charts */
function line(el, pts, { label, unit = "", h = 110 }) {
  if (!el) return; const W = 340, H = h, L = 30, B = 16, max = Math.max(1, ...pts.map(p => p[1])) * 1.08, a = pts[0][0], z = pts.at(-1)[0] || a + 1;
  const X = t => L + (W - L - 4) * (t - a) / Math.max(1, z - a), Y = v => 6 + (H - B - 6) * (1 - v / max);
  const d = t => new Date(t * 1000).toISOString().slice(...(z - a > 172800 ? [5, 10] : [11, 16]));
  el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(label)} over time"><line x1="${L}" x2="${W}" y1="${Y(0)}" y2="${Y(0)}" stroke="#243441"/><line x1="${L}" x2="${W}" y1="${Y(max / 1.08)}" y2="${Y(max / 1.08)}" stroke="#243441" stroke-dasharray="2 3"/><text x="${L - 5}" y="${Y(max / 1.08) + 4}" text-anchor="end">${num(Math.round(max / 1.08))}</text><text x="${L - 5}" y="${Y(0) + 3}" text-anchor="end">0</text><text x="${L}" y="${H - 2}">${d(a)}</text><text x="${W}" y="${H - 2}" text-anchor="end">${d(z)}</text>
   <polyline points="${pts.map(p => `${X(p[0]).toFixed(1)},${Y(p[1]).toFixed(1)}`).join(" ")}" fill="none" stroke="#338ced" stroke-width="2" stroke-linejoin="round"/><g class="c" visibility="hidden"><line y1="6" y2="${H - B}" stroke="#7d909e"/><circle r="4" fill="#338ced" stroke="#111a22" stroke-width="2"/></g></svg><div class="tip" hidden></div>`;
  const s = $("svg", el), c = $(".c", el), t = $(".tip", el);
  s.onpointermove = e => { const r = s.getBoundingClientRect(), x = (e.clientX - r.left) / r.width * W; const p = pts.reduce((m, q) => Math.abs(X(q[0]) - x) < Math.abs(X(m[0]) - x) ? q : m); c.setAttribute("visibility", "visible"); c.firstChild.setAttribute("x1", X(p[0])); c.firstChild.setAttribute("x2", X(p[0])); c.lastChild.setAttribute("cx", X(p[0])); c.lastChild.setAttribute("cy", Y(p[1])); t.hidden = false; t.textContent = `${num(p[1])}${unit}, ${utc(p[0])}`; t.style.left = Math.min(r.width - 75, Math.max(75, X(p[0]) / W * r.width)) + "px"; t.style.top = Y(p[1]) / H * r.height + "px" };
  s.onpointerleave = () => { c.setAttribute("visibility", "hidden"); t.hidden = true };
}
const bars = (rows, name = x => x) => { const m = Math.max(1, ...rows.map(r => r[1])); return rows.map(([k, n]) => `<div class="hb" title="${esc(name(k))}: ${num(n)}"><span>${esc(name(k))}</span><div style="display:grid"><i style="width:${n / m * 100}%"></i></div><b>${num(n)}</b></div>`).join("") };

/* ---------------------------------------------------------------- panels */
const I = { access: '<circle cx="9" cy="8" r="3.5"/><path d="M3 20c0-4 2.500-6 6-6s6 2 6 6M16 5a3.500 3.500 0 0 1 0 6.500M18 14.500c2 .8 3 2.700 3 5.500"/>', alerts: '<path d="M12 3a6 6 0 0 0-6 6c0 6-2 7-2 7h16s-2-1-2-7a6 6 0 0 0-6-6zM10 20h4"/>', vessels: '<path d="M3 14h18l-2.5 5h-13zM6 14V9h9l3 5M9 9V5h3v4"/>', zones: '<path d="M4 8l8-4 8 5-3 10H7z"/>', analytics: '<path d="M4 20V11M10 20V5M16 20v-6M21 20H3"/>', analyst: '<path d="M4 5h16v11H10l-4 4v-4H4zM8 9h8M8 12h5"/>', system: '<circle cx="12" cy="12" r="3"/><path d="M12 3v3M12 18v3M3 12h3M18 12h3M5.6 5.6l2.1 2.1M16.3 16.3l2.1 2.1M5.6 18.4l2.1-2.1M16.3 7.7l2.1-2.1"/>' };
const NAMES = { alerts: "Alerts", vessels: "Vessels", zones: "Zones", analytics: "Traffic", analyst: "Analyst", access: "Access", system: "System" }, P = {};
const head = (t, x = "") => `<div class="ph"><h2>${t}</h2>${x}<button class="ghost" data-close aria-label="Close panel">Close</button></div>`;
function rail() { $("#rail").innerHTML = Object.entries(NAMES).filter(([k]) => ["system", "access"].includes(k) ? can(2) : k === "analyst" ? can(1) : 1).map(([k, n]) => `<button data-p="${k}" class="${view === k ? "on" : ""}" ${view === k ? 'aria-current="page"' : ""}><svg viewBox="0 0 24 24" aria-hidden="true">${I[k]}</svg>${n}${k === "alerts" && pulse.high ? `<em aria-label="${pulse.high} high severity">${pulse.high > 99 ? "99+" : pulse.high}</em>` : ""}</button>`).join("") }
$("#rail").onclick = e => { const b = e.target.closest("button"); if (b) view === b.dataset.p ? hide() : show(b.dataset.p) };
function show(k) { view = k; const p = $("#panel"); p.hidden = false; p.className = ["vessels", "analytics", "access"].includes(k) ? "wide" : ""; p.onclick = p.onchange = p.oninput = null; if (innerWidth <= 820) $("#file").hidden = true; rail(); P[k](p); setTimeout(() => map.resize(), 0) }
function hide() { view = null; $("#panel").hidden = true; rail(); setTimeout(() => map.resize(), 0) }
$("#panel").addEventListener("click", e => { if (e.target.closest("[data-close]")) hide(); const v = e.target.closest("[data-v]"); if (v) { open(+v.dataset.v, true); if (innerWidth < 1250 && view !== "analyst" && view !== "alerts") hide() } });
const opts = (o, s, all) => (all ? `<option value="">${all}</option>` : "") + Object.entries(o).map(([k, v]) => `<option value="${k}" ${k === String(s) ? "selected" : ""}>${v}</option>`).join("");

const af = { status: "open", type: "", min_severity: 0 }; let aoff = 0;
P.alerts = p => {
  p.innerHTML = head("Alerts", `<button data-csv>Export CSV</button>`) + `<div class="bar"><select data-f="status" aria-label="Status">${opts({ open: "Open", ack: "In review", closed: "Closed", "": "All statuses" }, af.status)}</select><select data-f="min_severity" aria-label="Severity">${opts({ 0: "Any severity", 2: "Medium and up", 3: "High and up", 4: "Critical" }, af.min_severity)}</select><select data-f="type" aria-label="Type">${opts(ATYPE, af.type, "All types")}</select></div><div class="scroll" id="als"></div>`;
  p.onchange = e => { if (e.target.dataset.f) { af[e.target.dataset.f] = e.target.value; aoff = 0; listAlerts() } };
  p.onclick = e => { const b = e.target.closest("button"); if (!b) return; if (b.dataset.a) openAlert(+b.dataset.a); if ("csv" in b.dataset) location.href = `/api/alerts.csv?status=${af.status}&type=${af.type}`; if ("more" in b.dataset) { aoff += 100; listAlerts(true) } };
  aoff = 0; listAlerts();
};
const listAlerts = guard(async more => {
  const el = $("#als"); if (!el) return; const r = await api(`/alerts?${new URLSearchParams(af)}&offset=${more ? aoff : 0}`), h = r.items.map(a => `<button class="al s${a.severity}" data-a="${a.id}"><i title="${SEV[a.severity]} severity"></i><b>${esc(a.name)}</b><time>${ago(a.ts)}</time><span>${esc(a.label)}${a.severity >= 3 ? `, ${SEV[a.severity].toLowerCase()}` : ""}</span><span class="sm">${esc(a.title)}</span></button>`).join("");
  $("[data-more]", el)?.remove(); more ? el.insertAdjacentHTML("beforeend", h) : el.innerHTML = h || `<p class="empty">${af.status === "open" && !af.type && af.min_severity == 0 ? "No open alerts. Detection covers the outlined areas and needs one to four hours of tracking before most patterns show." : "No alerts match these filters."}</p>`;
  if (r.total > aoff + r.items.length) el.insertAdjacentHTML("beforeend", `<p class="empty"><button data-more>Show more (${num(r.total - aoff - r.items.length)})</button></p>`);
});
const DLBL = { shore_nm: "From land (NM)", distance_nm: "From route (NM)", implied_kn: "Implied speed (kn)", reports_before: "Reports before", with_risk: "Its risk score", with_type: "Its type", gap_hours: "Gap (h)", moved_nm: "Moved (NM)", last_seen: "Last seen", since: "Since", with: "Other vessel", risk: "Risk score then", sog: "Speed then (kn)" };
const openAlert = guard(async i => {
  const p = $("#panel"), a = await api(`/alerts/${i}`), d = Object.entries(a.details).filter(([k, v]) => v != null && v !== "" && !["note", "nav"].includes(k));
  const val = (k, v) => ["last_seen", "since"].includes(k) ? utc(v) : Array.isArray(v) ? pos(...v) : k === "datasets" ? dsets(v) : k.endsWith("type") ? TNAME[v] || v : v;
  p.innerHTML = head("Alert " + a.id, `<button data-back>All alerts</button>`) + `<div class="scroll pad"><h2>${esc(a.label)}</h2><p style="margin:5px 0 12px">${esc(a.title)}</p>
   <dl>${row("Vessel", `<button class="link" data-v="${a.mmsi}">${esc(a.name)}</button>`)}${a.mmsi2 ? row("Second vessel", `<button class="link" data-v="${a.mmsi2}">${esc(a.details.with || a.details.other_name || a.mmsi2)}</button>`) : ""}${row("Severity", SEV[a.severity])}${row("Raised", utc(a.ts))}${row("Ended", a.ended ? utc(a.ended) : null)}${row("Position", a.lat == null ? null : pos(a.lat, a.lon))}${row("Status", { open: "Open", ack: "In review", closed: "Closed" }[a.status])}${row("Finding", DISP[a.disposition])}${row("Handled by", esc(a.assignee))}${d.map(([k, v]) => row(DLBL[k] || (k[0].toUpperCase() + k.slice(1)).replace(/_/g, " "), esc(val(k, v)))).join("")}</dl>
   ${a.details.note ? `<p class="dim sm" style="margin-top:12px">${esc(a.details.note)}</p>` : ""}
   ${a.notes.length ? `<h3>Notes</h3>${a.notes.map(n => `<div class="note">${esc(n.body)}<br><span class="dim sm">${esc(n.user)}, ${utc(n.ts)}</span></div>`).join("")}` : ""}
   ${can(1) ? `<h3>Triage</h3><form class="stack" id="tri"><label>Finding<select name="disposition">${opts(DISP, a.disposition || "", "Not decided")}</select></label><label>Note<textarea name="note" rows="3" maxlength="4000"></textarea></label><div class="two">${a.status !== "closed" ? `<button class="primary" value="closed">Close alert</button>` : `<button value="open">Reopen</button>`}<button value="ack">${a.status === "ack" ? "Save" : "Take for review"}</button></div></form>` : ""}</div>`;
  p.onclick = e => { if (e.target.closest("[data-back]")) P.alerts(p) };
  if ($("#tri")) $("#tri").onsubmit = guard(async e => { e.preventDefault(); const f = new FormData(e.target), s = e.submitter?.value || "ack"; await api(`/alerts/${i}`, { json: { status: s, disposition: f.get("disposition"), note: f.get("note") } }); toast({ closed: "Alert closed", ack: "Alert saved for review", open: "Alert reopened" }[s]); loadAlertsLayer(); beat(); s === "closed" ? P.alerts(p) : openAlert(i) });
  if (a.lat != null) map.flyTo({ center: [a.lon, a.lat], zoom: Math.max(map.getZoom(), 7), duration: 800 });
});

const vf = { q: "", type: "", flag: "", dest: "", min_risk: 0, watched: false, sort: "risk", desc: true, offset: 0 };
P.vessels = p => {
  p.innerHTML = head("Vessels", `<button data-csv>Export CSV</button>`) + `<div class="bar"><input data-f="q" placeholder="Name or number" value="${esc(vf.q)}" aria-label="Name or number"><select data-f="type" aria-label="Type">${opts(TNAME, vf.type, "All types")}</select><input data-f="flag" placeholder="Flag (e.g. IE)" maxlength="2" value="${esc(vf.flag)}" aria-label="Flag code"><input data-f="dest" placeholder="Destination" value="${esc(vf.dest)}" aria-label="Destination"><select data-f="min_risk" aria-label="Risk">${opts({ 0: "Any risk", 20: "Elevated and up", 50: "High and up", 70: "Critical" }, vf.min_risk)}</select><label><input type="checkbox" data-f="watched" ${vf.watched ? "checked" : ""}>Watchlist</label></div><div class="scroll" id="vt"></div>`;
  let t; p.oninput = e => { const f = e.target.dataset.f; if (!f) return; vf[f] = e.target.type === "checkbox" ? e.target.checked : e.target.value; vf.offset = 0; clearTimeout(t); t = setTimeout(listVessels, 250) };
  p.onclick = e => { const b = e.target.closest("button"); if (!b) return; const d = b.dataset; if (d.sort) { vf.desc = vf.sort === d.sort ? !vf.desc : !["name", "type", "flag"].includes(d.sort); vf.sort = d.sort; vf.offset = 0; listVessels() } if (d.pg) { vf.offset += +d.pg; listVessels() } if ("csv" in d) { const { offset, ...q } = vf; location.href = "/api/vessels.csv?" + new URLSearchParams(q) } };
  listVessels();
};
const listVessels = guard(async () => {
  const r = await api("/vessels?" + new URLSearchParams(vf)), el = $("#vt"); if (!el) return;
  const th = (k, l, n) => `<th class="${n ? "n" : ""}" ${vf.sort === k ? `aria-sort="${vf.desc ? "descending" : "ascending"}"` : ""}><button data-sort="${k}">${l}${vf.sort === k ? (vf.desc ? " ↓" : " ↑") : ""}</button></th>`;
  el.innerHTML = r.total ? `<table><thead><tr>${th("risk", "Risk")}${th("name", "Name")}${th("type", "Type")}${th("flag", "Flag")}${th("length", "Length", 1)}${th("sog", "Speed", 1)}<th>Destination</th>${th("ts", "Heard")}</tr></thead><tbody>${r.items.map(v => `<tr data-v="${v.mmsi}" class="${v.mmsi === sel ? "on" : ""}"><td>${pip(v.risk)}</td><td class="t"><button class="link">${esc(v.name || v.mmsi)}</button></td><td>${TNAME[v.type].split(" /")[0]}</td><td title="${esc(flag(v.flag))}">${v.flag || "–"}</td><td class="n">${v.length ? v.length + " m" : "–"}</td><td class="n">${v.sog == null ? "–" : v.sog + " kn"}</td><td class="t">${esc(v.dest || "–")}</td><td>${ago(v.ts)}</td></tr>`).join("")}</tbody></table><p class="empty two">${vf.offset ? `<button data-pg="-50">Previous</button>` : ""}${vf.offset + 50 < r.total ? `<button data-pg="50">Next</button>` : ""}<span>${num(vf.offset + 1)} to ${num(Math.min(r.total, vf.offset + 50))} of ${num(r.total)}</span></p>` : `<p class="empty">No vessels heard in the last 24 hours match these filters.</p>`;
  el.scrollTop = 0;
});

let zones = [], drawing = null;
const loadZones = guard(async z => { zones = z || await api("/zones"); map.getSource("zones")?.setData(fc(zones.map(z => ({ type: "Feature", properties: {}, geometry: { type: "Polygon", coordinates: [[...z.ring, z.ring[0]]] } })))) });
P.zones = p => {
  p.innerHTML = head("Zones") + `<div class="bar">${can(1) ? `<button class="primary" data-new>Draw a zone</button>` : ""}</div><div class="scroll">${zones.map(z => `<div class="al" style="grid-template-columns:4px 1fr auto"><i></i><button class="link" data-z="${z.id}">${esc(z.name)}</button>${can(1) ? `<button class="ghost sm" data-del="${z.id}">Delete</button>` : ""}<span class="sm">Alerts on ${[z.on_enter && "entry", z.on_exit && "exit"].filter(Boolean).join(" and ") || "nothing"}, ${z.types ? z.types.split(",").map(t => TNAME[t].toLowerCase()).join(", ") : "all vessel types"}${z.listed_only ? ", high risk only" : ""}</span></div>`).join("") || `<p class="empty">No zones yet. Draw one to be alerted when vessels enter or leave an area.</p>`}<p class="dim sm pad">Zones raise alerts where they overlap the outlined analysed areas.</p></div>`;
  p.onclick = guard(async e => { const d = e.target.closest("button")?.dataset; if (!d) return; if ("new" in d) startDraw(); if (d.z) { const b = new maplibregl.LngLatBounds(); zones.find(z => z.id == d.z).ring.forEach(c => b.extend(c)); map.fitBounds(b, { padding: 80 }) } if (d.del) { const z = zones.find(z => z.id == d.del); dialog(`<h2>Delete zone</h2><p>${esc(z.name)} will stop raising alerts. Past alerts are kept.</p>${BTNS("Delete zone")}`, async () => { await loadZones(await api(`/zones/${d.del}`, { method: "DELETE" })); P.zones(p) }) } });
};
function startDraw() { if (innerWidth <= 820) hide(); drawing = []; map.doubleClickZoom.disable(); $("#hint").hidden = false; $("#hint").innerHTML = `Click the map to add corners <button data-done>Finish</button><button data-cancel>Cancel</button>`; map.getCanvas().style.cursor = "crosshair" }
function stopDraw() { drawing = null; $("#hint").hidden = true; map.getSource("draw").setData(fc([])); setTimeout(() => map.doubleClickZoom.enable(), 300); map.getCanvas().style.cursor = "" }
function addPoint(l) { const c = [+l.lng.toFixed(4), +l.lat.toFixed(4)], q = drawing.at(-1); if (q && q[0] === c[0] && q[1] === c[1]) return; drawing.push(c); map.getSource("draw").setData(fc([...drawing.map((c, i) => feat(i, ...c, {})), ...(drawing.length > 1 ? [{ type: "Feature", properties: {}, geometry: { type: "LineString", coordinates: drawing.length > 2 ? [...drawing, drawing[0]] : drawing } }] : [])])) }
function finishDraw() {
  const ring = drawing; if (ring.length < 3) return toast("A zone needs at least three corners"); if (ring.some(c => Math.abs(c[0]) > 180)) { stopDraw(); return toast("Zones cannot cross the 180° meridian") } stopDraw();
  dialog(`<h2>New zone</h2><label>Name<input name="name" required maxlength="80"></label><label>Vessel types<select name="types" multiple size="5">${opts(TNAME, "")}</select><span class="dim sm">Select none for all types</span></label><label>Severity<select name="severity">${opts({ 1: "Low", 2: "Medium", 3: "High", 4: "Critical" }, 2)}</select></label><label class="c"><input type="checkbox" name="on_enter" checked>Alert on entry</label><label class="c"><input type="checkbox" name="on_exit">Alert on exit</label><label class="c"><input type="checkbox" name="listed_only">High risk vessels only</label>${BTNS("Create zone")}`,
    async f => { await loadZones(await api("/zones", { json: { name: f.get("name"), ring, types: f.getAll("types"), severity: +f.get("severity"), on_enter: f.has("on_enter"), on_exit: f.has("on_exit"), listed_only: f.has("listed_only") } })); show("zones") });
}
$("#hint").onclick = e => { if ("done" in e.target.dataset) finishDraw(); if ("cancel" in e.target.dataset) stopDraw() };

let trend = "world";
P.analytics = guard(async p => {
  p.innerHTML = head("Traffic") + `<p class="empty">Loading traffic</p>`; const a = await api("/analytics?hours=72"); if (view !== "analytics") return;
  const R = Object.entries(a.regions);
  p.innerHTML = head("Traffic") + `<div class="scroll"><div class="pad"><p class="dim">Counts cover the analysed areas and depend on shore receivers. A low number can mean no coverage, not no ships.</p></div><table><thead><tr><th>Area, last hour</th><th class="n">Vessels</th><th class="n">Cargo</th><th class="n">Tankers</th><th class="n">Stopped</th><th class="n">High risk</th></tr></thead><tbody>${R.map(([k, r]) => `<tr data-region="${esc(k)}" class="${trend === k ? "on" : ""}"><td><button class="link">${esc(k)}</button></td><td class="n">${num(r.total)}</td><td class="n">${num(r.cargo)}</td><td class="n">${num(r.tanker)}</td><td class="n">${num(r.slow)}</td><td class="n">${num(r.listed)}</td></tr>`).join("")}</tbody></table>
   <div class="pad charts"><div><h3 id="tt"></h3><div class="chart" id="tr"></div><h3>Alerts, last 3 days</h3>${a.alerts.length ? bars(a.alerts.map(x => [x.type, x.n]), k => ATYPE[k]) : `<p class="dim">None raised.</p>`}</div><div><h3>Vessel types, last 24 hours</h3>${bars(a.types, k => TNAME[k])}</div><div><h3>Flag states, last 24 hours</h3>${bars(a.flags.slice(0, 10), flag)}</div><div><h3>Risk, last 24 hours</h3>${bars(a.risk.map((n, i) => [["Low (0–19)", "Elevated (20–49)", "High (50–69)", "Critical (70+)"][i], n]))}</div></div></div>`;
  const dr = () => { $("#tt").textContent = `${trend === "world" ? "World" : trend}, vessels per hour`; const s = a.series[trend] || []; s.length > 2 ? line($("#tr"), s, { label: trend, unit: " vessels" }) : $("#tr").innerHTML = `<p class="dim">History appears after about three hours of collection.</p>` }; dr();
  p.onclick = e => { const t = e.target.closest("[data-region]"); if (!t) return; trend = t.dataset.region; $$("[data-region]", p).forEach(x => x.classList.toggle("on", x === t)); dr(); const b = a.regions[trend].box; map.fitBounds([[b[1], b[0]], [b[3], b[2]]], { padding: 40 }) };
});

let chat = [], working = false;
const md = s => { // small, escaped-first Markdown
  const inl = x => esc(x).replace(/\[([^\]]+)\]\(vessel:(\d{9})\)/g, '<button class="link" data-v="$2">$1</button>').replace(/\*\*(.+?)\*\*/g, "<b>$1</b>").replace(/`([^`]+)`/g, "<code>$1</code>");
  const out = []; let l = null, tb = null; const end = () => { if (l) out.push(`</${l}>`); if (tb) out.push("</tbody></table>"); l = tb = null };
  for (const r of s.split("\n")) { let m;
    if (m = r.match(/^\s*\|(.+)\|\s*$/)) { if (/^[\s|:-]+$/.test(m[1])) continue; const c = m[1].split("|").map(x => inl(x.trim())); if (!tb) { end(); tb = 1; out.push(`<table><thead><tr>${c.map(x => `<th>${x}</th>`).join("")}</tr></thead><tbody>`) } else out.push(`<tr>${c.map(x => `<td>${x}</td>`).join("")}</tr>`) }
    else if (m = r.match(/^\s*(?:[-*]|(\d+)\.)\s+(.*)/)) { const t = m[1] ? "ol" : "ul"; if (l !== t) { end(); out.push(`<${t}>`); l = t } out.push(`<li>${inl(m[2])}</li>`) }
    else if (m = r.match(/^#+\s+(.*)/)) { end(); out.push(`<h4>${inl(m[1])}</h4>`) } else if (r.trim()) { end(); out.push(`<p>${inl(r)}</p>`) } else if (tb) end() } end(); return out.join("") };
P.analyst = p => {
  p.innerHTML = head("Analyst", chat.length ? `<button data-clear>New chat</button>` : "") + `<div class="chat" id="chat"></div><form class="ask"><textarea placeholder="Ask about vessels, alerts or areas" aria-label="Question" maxlength="4000"></textarea><button class="primary">Ask</button></form>`; talk();
  const t = $("textarea", p); $("form", p).onsubmit = e => { e.preventDefault(); if (t.value.trim() && !working) { ask(t.value.trim()); t.value = "" } }; t.onkeydown = e => { if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); $("form", p).requestSubmit() } };
  p.onclick = e => { const d = e.target.closest("button")?.dataset; if (!d) return; if ("s" in d) ask(e.target.textContent); if ("clear" in d && !working) { chat = []; P.analyst(p) } };
};
function talk() { const c = $("#chat"); if (!c) return; const stick = c.scrollHeight - c.scrollTop - c.clientHeight < 80;
  c.innerHTML = chat.map(m => m.role === "user" ? `<div class="me">${esc(m.content)}</div>` : `<div class="ai">${md(m.content)}${m.status ? `<p class="work">${esc(m.status)}</p>` : ""}${m.error ? `<p class="err">${esc(m.error)}</p>` : ""}</div>`).join("") || `<p class="dim">Answers come from live AIS data, alerts and sanctions records. Check anything important against the vessel file.</p><div class="sugg">${["Which sanctioned or shadow fleet tankers are moving right now?", "Summarise the most serious open alerts", "What is happening in the Irish Sea?", "Any suspicious activity near subsea cables?"].map(q => `<button data-s>${q}</button>`).join("")}</div>`; if (stick) c.scrollTop = 1e9 }
async function ask(q) {
  if (working) return toast("The analyst is still answering"); working = true; const hist = chat.filter(m => m.content && !m.error).slice(-10); while (hist[0]?.role === "assistant") hist.shift();
  const a = { role: "assistant", content: "", status: "Thinking" }; chat.push({ role: "user", content: q }, a); talk(); $("#chat").scrollTop = 1e9;
  try {
    const r = await api("/analyst", { json: { messages: [...hist.map(({ role, content }) => ({ role, content: content.slice(0, 12000) })), { role: "user", content: q }] }, raw: true }), rd = r.body.pipeThrough(new TextDecoderStream()).getReader(); let buf = "", ok;
    for (;;) { const { value, done } = await rd.read(); if (done) break; buf += value; const parts = buf.split("\n\n"); buf = parts.pop(); for (const x of parts) { const d = JSON.parse(x.slice(6)); if (d.text) { if (a.status && a.status !== "Thinking" && a.content) a.content += "\n\n"; a.content += d.text; a.status = "" } if (d.status) a.status = d.status; if (d.error) a.error = d.error; if (d.done) ok = 1 } talk() }
    if (!ok && !a.error) a.error = "The connection dropped before the answer finished."
  } catch (e) { a.error = e.message } a.status = ""; working = false; talk();
}

const xf = { user: "", event: "", offset: 0 }, EV = { login: "Signed in", return: "Came back", failed: "Wrong password", blocked: "Blocked" };
const stay = s => s < 60 ? "Under 1 min" : s < 3600 ? `${Math.round(s / 60)} min` : `${Math.floor(s / 3600)} h ${Math.round(s % 3600 / 60)} min`;
P.access = guard(async p => {
  const u = await api("/users"); xf.offset = 0;
  p.innerHTML = head("Access", `<button data-csv>Export CSV</button>`) + `<div class="scroll"><div class="pad" id="tg"></div><div class="bar"><select data-f="user" aria-label="User"></select><select data-f="event" aria-label="Event">${opts({ visits: "Visits", refused: "Refused sign-ins" }, xf.event, "All activity")}</select></div><div id="xl"></div>
   <div class="pad"><h3>Accounts</h3><p class="dim sm">Give each person their own account, so the log shows who it was.</p>${u.map(x => `<div class="note two" style="align-items:center"><span style="flex:1">${esc(x.name)} <span class="tag">${x.role}</span></span>${x.name !== me.name ? `<button class="ghost sm" data-out="${esc(x.name)}">Sign out</button><button class="ghost sm" data-rm="${esc(x.name)}">Remove</button>` : ""}</div>`).join("")}<button data-add style="margin-top:9px">Add user</button></div></div>`;
  p.onchange = e => { const f = e.target.dataset.f; if (f) { xf[f] = e.target.value; xf.offset = 0; visits() } };
  p.onclick = e => { const d = e.target.closest("button")?.dataset; if (!d) return; if ("csv" in d) location.href = `/api/access.csv?user=${encodeURIComponent(xf.user)}&event=${xf.event}`; if ("test" in d) api("/access/test", { method: "POST" }).then(() => toast("Test message sent"), x => toast(x.message)); if ("more" in d) { xf.offset += 100; visits(true) }
    if (d.out) dialog(`<h2>Sign out ${esc(d.out)}</h2><p>They will need their password to get back in.</p>${BTNS("Sign out")}`, async () => { await api(`/users/${encodeURIComponent(d.out)}/signout`, { method: "POST" }); P.access(p) }); if (d.rm) dialog(`<h2>Remove user</h2><p>${esc(d.rm)} will be signed out and lose access.</p>${BTNS("Remove user")}`, async () => { await api(`/users/${encodeURIComponent(d.rm)}`, { method: "DELETE" }); P.access(p) });
    if ("add" in d) dialog(`<h2>Add user</h2><label>Username<input name="name" required pattern="[a-z0-9._\\-]{2,32}" title="2 to 32 lowercase letters, digits, dots or dashes"></label><label>Role<select name="role">${opts({ viewer: "Viewer: read only", analyst: "Analyst: triage, zones, AI", admin: "Admin: everything" }, "analyst")}</select></label><label>Password (10 characters or more)<input name="password" type="password" required minlength="10" autocomplete="new-password"></label>${BTNS("Add user")}`, async f => { await api("/users", { json: Object.fromEntries(f) }); P.access(p) }) };
  visits();
});
const visits = guard(async more => {
  const r = await api("/access?" + new URLSearchParams(xf)), el = $("#xl"); if (!el) return;
  $("#tg").innerHTML = r.telegram ? `<p class="sm">Sign-ins are sent to you by Jarvis on Telegram. <button class="link" data-test>Send a test</button>${r.telegram_error ? ` <span class="err">Last message failed: ${esc(r.telegram_error)}</span>` : ""}</p>` : `<p class="err sm">Telegram is not set up on this server.</p>`;
  $("#panel [data-f=user]").innerHTML = opts(Object.fromEntries(r.users.map(x => [x, x])), xf.user, "Everyone");
  const h = r.items.map(v => `<tr><td>${utc(v.ts)}</td><td>${esc(v.user)}${v.online ? ` <span class="tag on">Online</span>` : ""}</td><td class="${["failed", "blocked"].includes(v.event) ? "err" : ""}">${EV[v.event]}</td><td>${esc(v.place || "Unknown")}</td><td>${["failed", "blocked"].includes(v.event) ? "–" : stay(v.last - v.ts)}</td><td>${esc(v.device)}</td><td>${esc(v.network || "–")}</td><td class="mono">${esc(v.ip)}</td></tr>`).join("");
  $("[data-more]", el)?.parentElement.remove(); more ? $("tbody", el).insertAdjacentHTML("beforeend", h) : el.innerHTML = h ? `<div style="overflow-x:auto"><table><thead><tr><th>Time (UTC)</th><th>User</th><th>Event</th><th>Approximate place</th><th>Stayed</th><th>Device</th><th>Network</th><th>IP address</th></tr></thead><tbody>${h}</tbody></table></div>` : `<p class="empty">Nothing recorded yet.</p>`;
  if (r.total > xf.offset + r.items.length) el.insertAdjacentHTML("beforeend", `<p class="empty"><button data-more>Show more</button></p>`);
});
P.system = guard(async p => {
  const [s, l] = await Promise.all([api("/system"), api("/audit")]), mb = b => b > 1e9 ? (b / 1e9).toFixed(2) + " GB" : (b / 1e6).toFixed(0) + " MB";
  p.innerHTML = head("System") + `<div class="scroll pad"><h3 style="margin-top:4px">Service</h3><dl>${Object.entries(s.feeds).map(([k, f]) => row(k + " feed", f.up ? `Connected, ${num(f.n)} messages` : `<span class="err">Down</span> ${esc(f.error)}`)).join("")}${row("Running since", utc(s.started))}${row("Vessels in memory", num(s.tracked))}${row("Peak memory", mb(s.peak_rss))}${row("Database", mb(s.db_bytes))}${row("Disk free", mb(s.disk_free))}${row("Own track history", `${s.track_days} days kept, oldest ${utc(s.oldest_track)}`)}${row("Sanctions list", `${num(s.listings)} vessels, updated ${utc(s.listings_updated)}`)}${row("Server traffic this month", `${mb(s.egress_bytes)} of ${mb(s.egress_budget)} free`)}${s.contact ? "" : row("Action needed", `<span class="err">Set AIS_CONTACT</span> in /etc/maritime.env before 1 February 2027. Open Waters will refuse this server without a contact address.`)}${row("Analyst", `${s.ai_today} of ${s.ai_limit} questions today, ${esc(s.ai_model)}`)}</dl>
   <h3>Audit log</h3>${l.map(x => `<div class="note sm"><span class="dim">${utc(x.ts)}</span> ${esc(x.user)}: ${esc(x.action.replace(/_/g, " "))} ${esc(x.detail)}</div>`).join("")}</div>`;
});

/* ---------------------------------------------------------------- replay */
$("#b-replay").onclick = () => {
  const el = $("#replay"); if (!el.hidden) return stopReplay(); el.hidden = false; $("#legend").hidden = true; const t = now() - 6 * 3600;
  el.innerHTML = `<label class="two" style="align-items:center">From (UTC)<input type="datetime-local" id="r-t" value="${new Date(t * 1000).toISOString().slice(0, 16)}"></label><select id="r-h" aria-label="Length">${opts({ 1: "1 hour", 3: "3 hours", 6: "6 hours", 12: "12 hours", 24: "24 hours" }, 6)}</select><button class="primary" id="r-go">Load this view</button><button id="r-x">Exit replay</button>`;
  $("#r-x").onclick = stopReplay;
  $("#r-go").onclick = guard(async e => {
    const s = Date.parse($("#r-t").value + "Z") / 1000 | 0, h = +$("#r-h").value, b = bounds(); if (!s) throw Error("Choose a start time"); e.target.disabled = true;
    try { const r = await api(`/replay?s=${b[1]}&w=${b[0]}&n=${b[3]}&e=${b[2]}&start=${s}&end=${s + h * 3600}`); if (!r.vessels.length) throw Error("No stored traffic here for that period. Replay covers the analysed areas since this system started."); play(r, s, s + h * 3600) } finally { e.target.disabled = false } });
};
function play(r, a, z) {
  stopTimer(); replay = { t: a, run: true, timer: null }; worldFilter(); $("#r-ui")?.remove(); $("#replay").insertAdjacentHTML("beforeend", `<div id="r-ui" class="two" style="flex:1 1 100%;align-items:center"><button id="r-p">Pause</button><input type="range" id="r-s" min="${a}" max="${z}" step="30" aria-label="Replay time"><span class="mono" id="r-c"></span><select id="r-v" aria-label="Speed">${opts({ 60: "60×", 300: "300×", 900: "900×", 1800: "1800×" }, 300)}</select><span class="dim">${num(r.vessels.length)}${r.total > r.vessels.length ? " of " + num(r.total) : ""} vessels</span></div>`);
  const frame = () => { const t = replay.t, out = []; for (const [m, ty, p] of r.vessels) { let i = 0; while (i + 3 < p.length && p[i + 3] <= t) i += 3; if (p[i] > t || (i + 3 >= p.length && t - p[i] > 3600)) continue; let la = p[i + 1], lo = p[i + 2], h = 0, d = 0; if (i + 3 < p.length && p[i + 3] - p[i] < 7200) { const k = (t - p[i]) / (p[i + 3] - p[i]), dy = p[i + 4] - la, dx = p[i + 5] - lo; if (Math.abs(dx) < 90) { if (Math.abs(dx) + Math.abs(dy) > .001) { d = 1; h = (Math.atan2(dx * Math.cos(la * Math.PI / 180), dy) * 180 / Math.PI + 360) % 360 } la += dy * k; lo += dx * k } } const v = fleet.get(m); out.push(feat(m, lo, la, { m, g: groupOf(ty), r: v?.r || 0, h, d, o: 0, l: names[m] || "" })) } map.getSource("ships").setData(fc(out)); $("#r-s").value = t; $("#r-c").textContent = utc(t) };
  $("#r-p").onclick = e => { replay.run = !replay.run; if (replay.run && replay.t >= z) replay.t = a; e.target.textContent = replay.run ? "Pause" : "Play" }; $("#r-s").oninput = e => { replay.t = +e.target.value; frame() };
  replay.timer = setInterval(() => { if (!replay.run) return; replay.t = Math.min(z, replay.t + $("#r-v").value / 8); frame(); if (replay.t >= z) { replay.run = false; $("#r-p").textContent = "Play again" } }, 125); mark(); frame();
}
function stopTimer() { if (replay?.timer) clearInterval(replay.timer) }
function stopReplay() { stopTimer(); replay = null; $("#replay").hidden = true; $("#legend").hidden = false; draw() }

/* ---------------------------------------------------------------- shell */
let st, sq = 0; $("#q").oninput = e => { clearTimeout(st); const q = e.target.value.trim(); if (q.length < 2) return $("#hits").hidden = true; st = setTimeout(guard(async () => { const n = ++sq, r = await api("/search?q=" + encodeURIComponent(q)); if (n !== sq) return; $("#hits").hidden = false; $("#hits").innerHTML = r.map((v, i) => `<button data-m="${v.mmsi}" class="${i ? "" : "on"}"><span>${esc(v.name || "Unnamed")}</span>${pip(v.risk)}<span class="dim sm">${TNAME[v.type]}, ${esc(flag(v.flag))}, MMSI ${v.mmsi}${v.imo ? `, IMO ${v.imo}` : ""}</span></button>`).join("") || `<p class="empty">No vessel found. Try the start of the name, or a full MMSI.</p>` }), 180) };
$("#q").onkeydown = e => { const b = $$("#hits button"), i = b.findIndex(x => x.classList.contains("on")); if (e.key === "ArrowDown" || e.key === "ArrowUp") { e.preventDefault(); const n = b[(i + (e.key === "ArrowDown" ? 1 : -1) + b.length) % b.length]; b[i]?.classList.remove("on"); n?.classList.add("on"); n?.scrollIntoView({ block: "nearest" }) } if (e.key === "Enter") b[i]?.click() };
$("#hits").onclick = e => { const b = e.target.closest("button"); if (b) { $("#hits").hidden = true; $("#q").value = ""; $("#q").blur(); open(+b.dataset.m, true) } };
document.addEventListener("click", e => { if (!e.target.closest(".search")) $("#hits").hidden = true; if (!e.target.closest("#tools")) $("#layers").hidden = true; if (!e.target.closest("#menu,#user")) $("#menu").hidden = true });
document.addEventListener("click", e => { if (e.target.closest("[data-sources]")) sources() });
document.addEventListener("keydown", e => { if (e.key === "/" && !/INPUT|TEXTAREA|SELECT/.test(document.activeElement.tagName) && me) { e.preventDefault(); $("#q").focus() } if (e.key === "Escape" && !$("#dlg").open) { if (drawing) stopDraw(); else if (!$("#hits").hidden) $("#hits").hidden = true; else if (sel) closeFile(); else if (view) hide() } if (e.key === "Enter" && drawing) finishDraw() });
$("#user").onclick = () => { const m = $("#menu"); m.hidden = !m.hidden; m.innerHTML = `<button class="ghost" data-n>${store.get("notify") ? "Turn off notifications" : "Turn on notifications"}</button><button class="ghost" data-pw>Change password</button><button class="ghost" data-out>Sign out</button>` };
$("#menu").onclick = guard(async e => { const d = e.target.dataset; $("#menu").hidden = true; if ("out" in d) { await api("/logout", { method: "POST" }); location.reload() }
  if ("n" in d) { const v = !store.get("notify"); if (v && (!window.Notification || await Notification.requestPermission() !== "granted")) return toast("The browser blocked notifications for this site"); store.set("notify", v); toast(v ? "You will be notified of high severity alerts while this page is open" : "Notifications off") }
  if ("pw" in d) dialog(`<h2>Change password</h2><label>Current password<input name="old" type="password" required autocomplete="current-password"></label><label>New password (10 characters or more)<input name="new" type="password" required minlength="10" autocomplete="new-password"></label>${BTNS("Change password")}`, async f => { await api("/password", { json: Object.fromEntries(f) }); toast("Password changed") }) });
async function beat() {
  if (document.hidden) return;
  try {
    const p = pulse = await api("/pulse"), ok = p.connected && p.lag != null && p.lag < 1500, f = $("#feed"); f.className = "feed " + (ok ? "ok" : "bad"); $("b", f).textContent = ok ? (p.down.length ? `Live, ${p.down.length} of 3 feeds down` : "Live") : p.lag == null ? "Waiting for feed" : `Feed down ${ago(p.now - p.lag)}`; f.title = $("b", f).textContent;
    $("#counts").textContent = `${num(p.active)} ships analysed`;
    if (lastAlert && p.last > lastAlert) { const n = (await api("/alerts?status=open&min_severity=3&limit=20")).items.filter(a => a.id > lastAlert); n.slice(0, 3).forEach(a => { toast(`${a.label}: ${a.name}`, () => { show("alerts"); openAlert(a.id) }); if (store.get("notify") && Notification.permission === "granted") try { new Notification(a.label, { body: `${a.name}: ${a.title}`, tag: "a" + a.id }) } catch { } }); if (map?.ready) loadAlertsLayer(); if (view === "alerts" && $("#als") && !aoff) listAlerts() }
    lastAlert = p.last; rail();
  } catch { const f = $("#feed"); f.className = "feed bad"; $("b", f).textContent = "Server unreachable" }
}
async function start() {
  const r = await fetch("/api/me"); if (r.status === 401) { $("#login").hidden = false; $("#login input").focus(); return }
  me = await r.json(); $("#login").hidden = true; $("#app").hidden = false; $("#user").textContent = me.name; rail(); initMap(); await beat(); if (innerWidth > 1100) show("alerts");
  setInterval(beat, 20e3); setInterval(tick, 5e3); setInterval(() => $("#clock").textContent = new Date().toISOString().slice(11, 19) + " UTC", 1000); document.addEventListener("visibilitychange", () => { if (!document.hidden) { beat(); tick() } });
}
$("#login-form").onsubmit = async e => { e.preventDefault(); const b = $("button", e.target); b.disabled = true; try { await api("/login", { json: Object.fromEntries(new FormData(e.target)) }); await start() } catch (x) { $(".err", e.target).textContent = x.message } b.disabled = false };
start();
