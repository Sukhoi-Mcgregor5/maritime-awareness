/* The vessel file: header, tabs, the built-in Details tab, deep links and width. */
import { $, $$, S, api, guard, download, say, toast, dialog, emit, esc, num, utc, ago, pos, band, BAND, BCOL, pip, flag, row, can, now, store, line, fc, feat, svg, link, dsets, TYPES, TNAME, opts, phone } from "./core.js";
import { tabs, cleanup, mount, skeleton, TABS } from "./tabs.js";
import { fleet, nameOf, mark, drawTrack, cursor, fit, fly as flyTo, closer } from "./map.js";
import { show, openAlert, ask, snap } from "./panels.js";

let life = new AbortController(), tab = "brief", strip = null, from = null, points = [];
export const context = (signal, arg) => ({ api: (p, o = {}) => api(p, o.json || (o.method && o.method !== "GET") ? o : { signal, ...o }), get map() { return S.map }, maplibregl: window.maplibregl, esc, num, utc, ago, pos, flag, can, toast, dialog, open: (m, fly = true) => openShip(+m, fly), show, row, pip, fc, feat, band, signal, arg });

/* Address bar: #map=zoom/lat/lon&v=MMSI&t=tab&p=panel. Opening a ship adds a history entry; changing tab or panel does not. */
export const params = () => new URLSearchParams(location.hash.slice(1));
export function address(push) {
  const h = params(); S.sel ? h.set("v", S.sel) : h.delete("v"); S.sel && tab !== "brief" ? h.set("t", tab) : h.delete("t"); S.view && S.view !== "overview" && S.view !== "entity" ? h.set("p", S.view) : h.delete("p");
  const u = "#" + decodeURIComponent(h.toString()); if (u !== location.hash) history[push ? "pushState" : "replaceState"](null, "", u);
}
export const shipLink = () => location.origin + "/#" + `v=${S.sel}${tab !== "brief" ? "&t=" + tab : ""}`;

export const openShip = guard(async (m, fly, { t, push = true, focus = true } = {}) => {
  const f = $("#file"), r = $("#right"), fresh = m !== S.sel; if (r.hidden) from = document.activeElement; if (t && TABS.some(x => x[0] === t)) tab = t;
  life.abort(); life = new AbortController(); const sig = life.signal; cleanup(); S.sel = m; points = []; drawTrack([]); cursor(null);
  const known = fleet.get(m); r.hidden = false; document.body.classList.add("has-file"); if (phone.matches && fresh) snap(r, "half");
  f.scrollTop = 0; f.innerHTML = `<header class="vh"><div class="who"><h2 tabindex="-1">${esc(nameOf(m) || "MMSI " + m)}</h2><button class="icon" data-x aria-label="Close vessel file">${X}</button></div></header><div class="scroll pad">${skeleton(9)}</div>`; f.onclick = e => { if (e.target.closest("[data-x]")) closeFile() };
  address(push && fresh); mark(known ? [known.lon, known.lat] : null); emit("ship", m); if (focus) $("h2", f).focus({ preventScroll: true });
  let v; try { v = await api(`/vessels/${m}`, { signal: sig }) } catch (e) { if (sig.aborted) return; f.lastElementChild.innerHTML = `<div class="empty"><b>${e.status === 404 ? "This ship is not known here" : "The vessel file could not be loaded"}</b><p class="dim">${esc(say(e))}</p><button data-again>Try again</button></div>`; $("[data-again]", f).onclick = () => openShip(m, fly, { push: false }); return } if (sig.aborted) return;
  if (v.lat != null && v.analysed && !fleet.has(m) && v.ts > now() - 86400) fleet.set(m, { lat: v.lat, lon: v.lon, sog: v.sog, h: v.hdg ?? v.cog, t: TYPES.indexOf(v.type), r: v.risk, ts: v.ts });
  mark(v.lat == null ? null : [v.lon, v.lat]); if (fly && v.lat != null) flyTo(v.lon, v.lat, closer(8)); recent(v); file(v, sig); track(v, 24, sig);
});
const recent = v => store.set("recent", [{ mmsi: v.mmsi, name: v.name, type: v.type, flag: v.flag }, ...store.get("recent", []).filter(x => x.mmsi !== v.mmsi)].slice(0, 6));
export function closeFile(push = true) {
  if (!S.sel) return; const inside = $("#right").contains(document.activeElement); life.abort(); cleanup(); S.sel = null; strip = null; $("#right").hidden = true; document.body.classList.remove("has-file"); drawTrack([]); cursor(null); mark(null); address(push); emit("ship", null);
  const row = from?.isConnected ? from : from && $$("button,[data-v]").find(e => e.dataset.v && e.dataset.v === from.dataset?.v && e.checkVisibility());      // the list may have been redrawn meanwhile
  if (inside) (row && row !== document.body ? row : S.map?.getCanvas())?.focus({ preventScroll: true });
}
export const step = d => { if (strip) { const i = TABS.findIndex(x => x[0] === strip.current); strip.select(TABS[(i + d + TABS.length) % TABS.length][0], true) } };
const X = svg('<path d="M6 6l12 12M18 6L6 18"/>');

/* Risk as an open dial: a glance gives the band by colour and the score by length. */
export function dial(r, size = 58) {
  const b = band(r), R = 24, c = 2 * Math.PI * R, k = c * .75; return `<svg class="dial" width="${size}" height="${size}" viewBox="0 0 58 58" role="img" aria-label="Risk ${r} of 100, ${BAND[b].toLowerCase()}"><g fill="none" stroke-width="5" transform="rotate(135 29 29)"><circle cx="29" cy="29" r="${R}" stroke="var(--s3)" stroke-dasharray="${k} ${c}"/>${r ? `<circle cx="29" cy="29" r="${R}" stroke="var(${BCOL[b]})" stroke-dasharray="${k * r / 100} ${c}"/>` : ""}</g><text x="29" y="34" text-anchor="middle">${r}</text><text class="u" x="29" y="51" text-anchor="middle">RISK</text></svg>`;
}
const MATCH = { imo: "IMO match", "mmsi+name": "MMSI and name match", mmsi: "MMSI only, unconfirmed", "imo?": "It sends this ship's IMO number but does not look like it" };
const firm = L => L.match === "imo" || L.match === "mmsi+name", listTitle = L => !firm(L) ? "Possible match, unconfirmed" : L.risk.split(";").includes("sanction") ? "On a sanctions list" : "On a watch list, not a sanctions list";
const records = L => (L.records?.length ? L.records : [L]).map(r => `<p class="sm"><b>${esc(r.name)}</b>, ${esc(dsets(r.datasets))}<br><a href="${link(r.url)}" target="_blank" rel="noopener noreferrer">Open source record</a></p>`).join("");
function file(v, sig) {
  const f = $("#file"), L = v.listing, quietFor = now() - v.ts, state = quietFor < 1800 ? "ok" : quietFor < 21600 ? "warn" : "bad", refocus = f.contains(document.activeElement);
  f.innerHTML = `<header class="vh"><div class="who">${dial(v.risk)}<div><h2 tabindex="-1">${esc(v.name || "Unnamed vessel")}</h2><p>${esc(TNAME[v.type])}, ${esc(flag(v.flag))}${v.length ? `, ${v.length} m` : ""}</p><p class="ids"><span>MMSI ${v.mmsi}</span>${v.imo ? `<span>IMO ${v.imo}</span>` : ""}</p></div><button class="icon" data-x aria-label="Close vessel file">${X}</button></div>
   ${L ? `<button class="banner ${firm(L) ? "" : "soft"}" data-listing><b>${listTitle(L)}</b><span>${MATCH[L.match]}. ${esc(dsets(L.datasets))}</span></button>` : ""}
   <p class="now"><i class="dot ${state}"></i><span>Heard ${ago(v.ts)}</span>${v.sog == null ? "" : `<span>${v.sog} kn${v.cog != null ? `, ${String(Math.round(v.cog)).padStart(3, "0")}°` : ""}</span>`}${v.nav ? `<span>${esc(v.nav)}</span>` : ""}</p>
   <div class="acts"><button data-fly ${v.lat == null ? "disabled" : ""}>Centre</button>${can(1) ? `<button data-watch aria-pressed="${v.watched}">${v.watched ? "Watching" : "Watch"}</button><button data-askai>Ask analyst</button>` : ""}<button data-report>Report</button><button data-link>Copy link</button></div></header>
   <div class="tabs" id="tabs" aria-label="Vessel file sections"></div><div class="scroll pad" id="panes"></div>`;
  if (refocus) $("h2", f).focus({ preventScroll: true });
  f.onclick = guard(async e => { const b = e.target.closest("button"); if (!b) return; const d = b.dataset;
    if ("x" in d) closeFile(); else if ("fly" in d) flyTo(v.lon, v.lat, closer(10)); else if ("listing" in d) { strip.select("details"); $(".list")?.scrollIntoView({ block: "center" }) }
    else if ("watch" in d) { b.disabled = true; try { await api(`/watch/${v.mmsi}`, v.watched ? { method: "DELETE" } : { method: "PUT", json: {} }); v.watched = !v.watched; b.textContent = v.watched ? "Watching" : "Watch"; b.setAttribute("aria-pressed", v.watched); toast(v.watched ? "You will get an alert when this ship moves" : "No longer watching this ship") } finally { b.disabled = false } }
    else if ("askai" in d) { show("analyst"); ask(`Assess ${v.name || "vessel"} (MMSI ${v.mmsi}): who it is, what it has been doing, and what deserves attention.`) }
    else if ("report" in d) window.open(`/report?mmsi=${v.mmsi}`, "_blank", "noopener"); else if ("link" in d) { try { await navigator.clipboard.writeText(shipLink()); toast("Link copied") } catch { dialog(`<h2>Link to this file</h2><input value="${esc(shipLink())}" readonly aria-label="Link"><div><button value="cancel">Close</button></div>`) } }
    else if (d.dl) await download(`/vessels/${v.mmsi}/track?hours=${$("#hrs").value}&format=${d.dl}`); else if (d.al) { show("alerts"); openAlert(+d.al) } });
  f.onchange = e => { if (e.target.id === "hrs") track(v, +e.target.value, sig, true) };
  f.onsubmit = guard(async e => { if (e.target.id !== "vn") return; e.preventDefault(); const body = new FormData(e.target).get("body").trim(); if (!body) return; await api(`/vessels/${v.mmsi}/notes`, { json: { body } }); v.notes.unshift({ body, user: S.me.name, ts: now() }); e.target.reset(); $("#notes").innerHTML = notes(v); toast("Note saved") });
  const ctx = context(sig); strip = tabs($("#tabs"), $("#panes"), v, ctx, el => { el.innerHTML = details(v); chart(); weather(v, sig) }, tab, t => { tab = t; address(); const y = $("#panes").offsetTop - $("#tabs").offsetHeight; if (phone.matches && f.scrollTop > y) f.scrollTop = y }); hint();
}
export const notes = v => v.notes.map(n => `<div class="note">${esc(n.body)}<br><span class="dim sm">${esc(n.user)}, ${utc(n.ts)}</span></div>`).join("");
const HEARD = { aishub: "AISHub", station: "Volunteer receiver", udp: "Volunteer receiver", digitraffic: "Finnish government", barentswatch: "Norwegian government" };
function details(v) {
  const L = v.listing; return `<h3 class="first">Why the risk score is ${v.risk}</h3>${v.factors.length ? `<ul class="fac">${v.factors.map(([p, w]) => `<li><b class="mono">+${p}</b>${esc(w)}</li>`).join("")}</ul>` : `<p class="dim sm">No risk factors found.</p>`}${v.analysed ? "" : `<p class="dim sm">Outside the analysed areas, so behaviour is not monitored. Sanctions and identity checks still apply.</p>`}
   ${L ? `<div class="list ${firm(L) ? "" : "soft"}"><b>${listTitle(L)}</b> <span class="tag">${MATCH[L.match]}</span>${records(L)}</div>` : ""}
   <h3>Position</h3><dl>${row("Position", v.lat == null ? "Not received" : pos(v.lat, v.lon))}${row("Last heard", `${utc(v.ts)} (${ago(v.ts)})`)}${row("Speed, course", v.sog == null ? null : `${v.sog} kn${v.cog != null ? `, ${Math.round(v.cog)}°` : ""}`)}${row("Status", esc(v.nav))}${row("Destination", esc(v.dest))}${row("ETA (crew)", esc(v.eta))}${row("Nearest port", v.port ? `${esc(v.port[0])}, ${v.port[1]} NM` : null)}${row("From land", v.shore_nm == null ? null : v.shore_nm >= 250 ? "Over 250 NM" : `${v.shore_nm} NM`)}</dl><div id="wx"></div>
   <h3>Track</h3><div class="two"><select id="hrs" aria-label="Track length">${opts({ 6: "6 hours", 24: "24 hours", 72: "3 days", 168: "7 days", 336: "14 days" }, 24)}</select><button data-dl="csv">CSV</button><button data-dl="geojson">GeoJSON</button></div><div id="spd" class="chart"></div>
   <h3>Identity</h3><dl>${row("MMSI", v.mmsi)}${row("IMO", v.imo ? v.imo + (v.imo_valid ? "" : ` <span class="err">invalid check digit</span>`) : "Not broadcast")}${row("Call sign", esc(v.callsign))}${row("Size", v.length ? `${v.length} × ${v.beam || "?"} m` : null)}${row("Draught", v.draught ? v.draught + " m" : null)}${row("Built", v.built)}${row("AIS class", esc(v.klass))}${row("Heard by", esc(HEARD[v.source] || v.source))}${row("First seen", utc(v.first_seen))}</dl>
   ${v.identity.length ? `<h3>Broadcast identity changes</h3>${v.identity.map(i => `<div class="note sm">${utc(i.ts)} ${esc(i.field)}: ${esc(i.old)} → ${esc(i.new)}</div>`).join("")}` : ""}
   ${v.alerts.length ? `<h3>Alerts</h3>${v.alerts.map(a => `<div class="note"><i class="gem s${a.severity}"></i><button class="link" data-al="${a.id}">${esc(a.label)}</button> <span class="dim sm">${utc(a.ts)}</span><br>${esc(a.title)}</div>`).join("")}` : ""}
   ${can(1) || v.notes.length ? `<h3>Notes</h3><div id="notes">${notes(v)}</div>` : ""}${can(1) ? `<form id="vn" class="stack"><textarea name="body" rows="2" placeholder="Add a note" aria-label="Add a note" required maxlength="4000"></textarea><div><button>Save note</button></div></form>` : ""}`;
}
const track = guard(async (v, h, sig, zoomTo) => {
  let p; try { p = (await api(`/vessels/${v.mmsi}/track?hours=${h}`, { signal: sig })).points } catch (e) { if (sig.aborted) return; points = null; chart(); throw e } if (sig.aborted) return;
  points = p; drawTrack(p); chart(); if (zoomTo && p.length > 1) fit(p.map(a => [a[2], a[1]]));
});
function chart() {
  const el = $("#spd"); if (!el) return; const s = (points || []).filter(a => a[3] != null).map(a => [a[0], a[3], a[1], a[2]]);
  if (s.length > 2) line(el, s, { label: "Speed", unit: " kn", h: 92, hover: q => cursor(q && [q[2], q[3]]) }); else el.innerHTML = `<p class="dim sm">${!points ? "The track could not be loaded." : points.length ? "Not enough positions to chart speed yet." : "No positions stored in this period."}</p>`;
}
async function weather(v, signal) {
  if (v.lat == null) return; const q = `latitude=${v.lat.toFixed(2)}&longitude=${v.lon.toFixed(2)}`, j = u => fetch(u, { signal }).then(r => r.ok ? r.json() : {}).catch(() => ({}));
  const [a, b] = await Promise.all([j(`https://api.open-meteo.com/v1/forecast?${q}&current=wind_speed_10m,wind_gusts_10m,wind_direction_10m,visibility,temperature_2m&wind_speed_unit=kn`), j(`https://marine-api.open-meteo.com/v1/marine?${q}&current=wave_height,wave_period`)]);
  const el = $("#wx"); if (signal.aborted || !a.current || !el) return; const c = a.current, w = b.current || {};
  el.innerHTML = `<h3>Weather there now</h3><dl>${row("Wind", `${Math.round(c.wind_speed_10m)} kn from ${Math.round(c.wind_direction_10m)}°, gusts ${Math.round(c.wind_gusts_10m)} kn`)}${row("Waves", w.wave_height == null ? null : `${w.wave_height} m, every ${w.wave_period ?? "?"} s`)}${row("Visibility", c.visibility == null ? null : `${(c.visibility / 1852).toFixed(1)} NM`)}${row("Air", `${c.temperature_2m} °C`)}</dl>`;
}

/* Fades the edge of the tab strip while more tabs lie beyond it. */
function hint() { const t = $("#tabs"), f = () => t.classList.toggle("more", t.scrollWidth - t.clientWidth - t.scrollLeft > 6); t.onscroll = f; new ResizeObserver(f).observe(t) }

/* Drag or arrow keys change the width; it is remembered. */
const grip = $("#grip"), width = w => { w = Math.round(Math.max(360, Math.min(760, innerWidth * .6, w))); $("#right").style.setProperty("--w", w + "px"); grip.setAttribute("aria-valuenow", w); return w }; let w = width(store.get("fileW", 430));
grip.onpointerdown = e => { grip.setPointerCapture(e.pointerId); const x = e.clientX, w0 = w; grip.onpointermove = e => { w = width(w0 + x - e.clientX) }; grip.onpointerup = grip.onpointercancel = () => { grip.onpointermove = null; store.set("fileW", w); chart() } };
grip.onkeydown = e => { const d = { ArrowLeft: 24, ArrowRight: -24 }[e.key]; if (d) { e.preventDefault(); w = width(w + d); store.set("fileW", w) } };
