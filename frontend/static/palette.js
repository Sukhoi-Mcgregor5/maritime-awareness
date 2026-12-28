/* Command palette and the shortcut sheet. */
import { $, $$, S, api, maybe, emit, esc, flag, pip, sheet, store, svg, link, can, TNAME, sources, on } from "./core.js";
import { openShip, step } from "./file.js";
import { show, NAMES, ICON, allowed, ask } from "./panels.js";
import { toggleGlobe, toggleLayers, toggleReplay, startDraw, fit } from "./map.js";
import { dock } from "./overview.js";

let ports = null, found = { q: "", ships: [], firms: [] }, items = [], cur = 0, timer, back = null; const D = $("#pal");
const G = { act: '<path d="M5 12h13M13 7l5 5-5 5"/>', port: '<circle cx="12" cy="6" r="2"/><path d="M12 8v12M5 13c0 4 3 7 7 7s7-3 7-7M9 11h6"/>', firm: '<path d="M5 20V5h9v15M14 10h5v10M3 20h18M8 9h3M8 13h3"/>' };
const actions = () => [...Object.entries(NAMES).filter(([k]) => allowed(k)).map(([k, n]) => [`Open ${n.toLowerCase()}`, ICON[k], () => show(k, null, { focus: true })]), ["Switch globe and flat map", ICON.overview, toggleGlobe], ["Map layers", ICON.zones, () => toggleLayers(true)], ["Replay past traffic", ICON.overview, toggleReplay], ["Focus on the map", ICON.overview, () => emit("focus")], ["Show or hide activity", ICON.signals, () => dock()],
  ...(can(1) ? [["Draw a zone", ICON.zones, startDraw]] : []), ["Show high risk ships", ICON.vessels, () => show("vessels", { min_risk: 50, sort: "risk", desc: true })], ["Show critical and high alerts", ICON.alerts, () => show("alerts", { status: "open", type: "", min_severity: 3 })], ["Show my watchlist", ICON.vessels, () => show("vessels", { watched: true, sort: "risk", desc: true })], ["Keyboard shortcuts", ICON.system, help], ["Data sources", ICON.system, sources], ["Sign out", ICON.access, () => emit("signout")]];
const has = (s, q) => q.toLowerCase().split(/\s+/).every(w => s.toLowerCase().includes(w));
const shipItem = v => ({ g: "Ships", icon: ICON.vessels, t: v.name || "Unnamed", d: [TNAME[v.type], flag(v.flag), `MMSI ${v.mmsi}`, v.imo && `IMO ${v.imo}`].filter(Boolean).join(", "), x: v.risk == null ? "" : pip(v.risk), run: () => openShip(v.mmsi, true) });
function build() {
  const q = $("#pal-q").value.trim(), act = actions().filter(a => !q || has(a[0], q)).map(([t, icon, run]) => ({ g: "Actions", icon, t, run })); items = [];
  if (!q) items = [...store.get("recent", []).map(v => ({ ...shipItem(v), g: "Recent ships" })), ...S.board.slice(0, 4).map(b => ({ ...shipItem({ ...b, risk: b.risk }), g: "Ships of interest", d: b.headline || "" })), ...act.slice(0, 12)];
  else {
    const mine = found.q === q; if (mine) items.push(...found.ships.slice(0, 8).map(shipItem), ...found.firms.slice(0, 5).map(f => ({ g: "Companies and people", icon: G.firm, t: f.name, d: [f.kind, f.country && flag(String(f.country).toUpperCase()), ...(f.topics || []).slice(0, 2).map(t => String(t).replace(/[._]/g, " "))].filter(Boolean).join(", "), run: () => show("entity", f.id) })));
    items.push(...S.areas.filter(a => has(a.name, q)).slice(0, 4).map(a => ({ g: "Areas", icon: ICON.zones, t: a.name, d: `${a.total} ships in the last hour`, run: () => { fit([[a.box[1], a.box[0]], [a.box[3], a.box[2]]], 60) } })));
    if (q.length > 1) items.push(...(ports || []).filter(p => p[0].toLowerCase().startsWith(q.toLowerCase())).concat((ports || []).filter(p => { const n = p[0].toLowerCase(), k = q.toLowerCase(); return n.includes(k) && !n.startsWith(k) })).slice(0, 4).map(p => ({ g: "Ports", icon: G.port, t: p[0], d: "Port and expected ships", run: () => show("port", p) })));
    items.push(...act.slice(0, 5)); if (can(1) && q.length > 2) items.push({ g: "Analyst", icon: ICON.analyst, t: `Ask the analyst: ${q}`, run: () => { show("analyst"); ask(q) } });
  }
  cur = Math.min(cur, Math.max(0, items.length - 1)); paint(q);
}
function paint(q) {
  let g = ""; $("#pal-l").innerHTML = items.map((x, i) => `${x.g !== g ? `<div class="g" role="presentation">${g = x.g}</div>` : ""}<div role="option" id="po-${i}" data-i="${i}" aria-selected="${i === cur}">${svg(x.icon)}<span><b>${esc(x.t)}</b>${x.d ? `<small>${esc(x.d)}</small>` : ""}</span>${x.x || ""}</div>`).join("") + (q && found.q !== q && q.length > 1 ? `<p class="dim sm wait">Searching ships and companies</p>` : !items.length ? `<div class="empty"><b>Nothing found</b><p class="dim">Try the start of a name, or a full MMSI or IMO number.</p></div>` : ""); point();
}
function point() { for (const o of $$("[role=option]", D)) o.setAttribute("aria-selected", +o.dataset.i === cur); const o = $("#po-" + cur); o ? $("#pal-q").setAttribute("aria-activedescendant", o.id) : $("#pal-q").removeAttribute("aria-activedescendant"); o?.scrollIntoView({ block: "nearest" }) }
function run(i) { const x = items[i]; if (!x) return; back = null; D.close(); x.run() }
export function palette(text = "") {
  if (D.open || $("#dlg").open) return; back = document.activeElement; $("#pal-q").value = text; cur = 0; found.q = ""; D.showModal(); $("#pal-q").focus(); build(); ports ?? fetch("/static/ports.json").then(r => r.ok ? r.json() : []).then(p => { ports = p; if (D.open) build() }).catch(() => ports = null);
}
$("#pal-q").oninput = e => {
  const q = e.target.value.trim(); cur = 0; clearTimeout(timer); build(); if (q.length < 2) return;
  timer = setTimeout(async () => { const get = async p => (await maybe(p)) || [], arr = r => Array.isArray(r) ? r : r.items || r.nodes || r.results || [], cap = f => ({ ...f, kind: f.kind && f.kind[0].toUpperCase() + f.kind.slice(1) }); const [ships, firms] = await Promise.all([get("/search?q=" + encodeURIComponent(q)).then(arr), q.length > 2 && !/^\d+$/.test(q) ? get("/links/search?q=" + encodeURIComponent(q)).then(arr) : []]); if ($("#pal-q").value.trim() !== q) return; found = { q, ships, firms: firms.filter(f => f.id && f.name && f.kind !== "vessel").map(cap) }; build() }, 220);
};
$("#pal-q").onkeydown = e => { const n = items.length; if (e.key === "ArrowDown" || e.key === "ArrowUp") { e.preventDefault(); if (n) { cur = (cur + (e.key === "ArrowDown" ? 1 : -1) + n) % n; point() } } else if (e.key === "Enter" && !e.isComposing) { e.preventDefault(); run(cur) } };
$("#pal-l").onclick = e => { const o = e.target.closest("[data-i]"); if (o) run(+o.dataset.i) }; $("#pal-l").onpointermove = e => { const o = e.target.closest("[data-i]"); if (o && +o.dataset.i !== cur) { cur = +o.dataset.i; for (const x of $$("[role=option]", D)) x.setAttribute("aria-selected", +x.dataset.i === cur) } };
D.onclick = e => { if (e.target === D) D.close() }; D.onclose = () => { if (back?.isConnected) back.focus({ preventScroll: true }) }; $("#pal-x").onclick = () => D.close();

const KEYS = [["Find", [["Ctrl K or /", "Search and commands"], ["?", "This list"]]], ["Panels", [["O", "Overview"], ["A", "Alerts"], ["V", "Vessels"], ["Z", "Zones"], ["T", "Traffic"], ["S", "Signals"], ["I", "Analyst"], ["E", "Activity"]]], ["Map", [["F", "Focus on the map"], ["G", "Globe or flat"], ["L", "Layers"], ["R", "Replay"]]], ["Vessel file", [["[ and ]", "Previous and next tab"], ["C", "Centre on the ship"], ["Esc", "Close"]]], ["Alert list", [["J and K", "Next and previous"], ["X", "Select for triage"]]]];
export function help() { const mac = /Mac|iP/.test(navigator.platform), d = sheet(`<h2>Keyboard shortcuts</h2><div class="keys">${KEYS.map(([h, l]) => `<section><h3>${h}</h3>${l.map(([k, t]) => `<p><span>${t}</span><kbd>${mac ? k.replace("Ctrl", "⌘") : k}</kbd></p>`).join("")}</section>`).join("")}</div><label class="c"><input type="checkbox" id="k-on" ${store.get("keys", true) ? "checked" : ""}>Use single-letter shortcuts</label>`, "mid"); $("#k-on", d).onchange = e => store.set("keys", e.target.checked) }
