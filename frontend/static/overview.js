/* Command view: key numbers, ships of interest, areas against their usual traffic, live activity and feed health. */
import { $, $$, S, on, emit, maybe, api, esc, num, utc, ago, flag, now, pip, spark, store, toast, link, svg, narrow, alertName, TNAME, ATYPE, SEV } from "./core.js";
import { show, openAlert } from "./panels.js";
import { alerts, fit, fly } from "./map.js";
import { context } from "./file.js";
import { load } from "./tabs.js";

const D = { over: null, finds: null, news: null, board: null, compared: null, updated: null, err: "" }; let kind = "all", whole = false;
const list = r => Array.isArray(r) ? r : r?.items || r?.detections || r?.signals || [];
/* ---------------------------------------------------------------- data */
async function loadBoard() {
  let r = await maybe("/assess/board"), l = r && list(r); D.updated = r?.updated; D.compared = r?.compared;
  if (!l?.length) l = ((await maybe("/vessels?min_risk=50&sort=risk&limit=15"))?.items || []).map(v => ({ ...v, level: v.risk >= 70 ? "critical" : "suspicious", headline: `Risk score ${v.risk}${v.listed ? ", on a sanctions or watch list" : ""}`, plain: 1 }));
  D.board = S.board = l; emit("board", l); paint();
}
let boxes = null;
/* An area counts as off its usual traffic from 25 % and ten ships away from its median hour. Below ten ships a percentage says nothing. */
async function loadAreas() {
  try { boxes ??= Object.fromEntries((await api("/layers/areas")).map(a => [a.name, a.box])); D.over = await api("/overview"); D.err = "" } catch (e) { D.err = e.message; return paint() }
  S.areas = D.over.areas.filter(a => boxes[a.name]).map(a => ({ ...a, box: boxes[a.name], base: a.usual, diff: a.change, off: a.change != null && Math.abs(a.change) >= .25 && Math.abs(a.total - a.usual) >= 10, text: a.change == null ? "" : a.total ? `${a.change > 0 ? "+" : ""}${Math.round(a.change * 100)}%` : "None heard" })); emit("areas"); paint();
}
async function loadOutside() {
  const [f, n] = await Promise.all([maybe("/space/detections?hours=48"), maybe("/signals?hours=48&kind=incidents")]);
  D.watch = f && (f.running || !!D.over?.satellite); D.finds = f && list(f).filter(x => x.kind === "unseen" || x.kind === "possible"); D.news = n && list(n);
  const src = n?.sources || [], good = src.filter(x => x.ok > now() - 6 * 3600).length; D.press = { good, all: src.length }; paint();
}
export function startOverview() {
  const every = (s, f) => { let at = Date.now(); f(); setInterval(() => { if (!document.hidden && Date.now() - at >= s * 1000 * (S.pulse.slow ? 3 : 1)) { at = Date.now(); f() } }, 15e3) };
  every(600, loadBoard); every(900, loadAreas); every(1800, loadOutside); setInterval(() => { if (!document.hidden) { stream(); boardList() } }, 60e3);
}
on("alerts", () => paint()); on("pulse", () => { numbers(); health() }); on("ship", () => boardList());

/* ---------------------------------------------------------------- key numbers */
function numbers() {
  const p = S.pulse, o = D.over || {}, off = S.areas.filter(a => a.off), far = D.finds?.filter(f => f.ts > now() - 86400).length;
  const K = [["Ships heard", num(p.active), "in the last hour", spark(o.ships_series, "Ships per hour"), "analytics"], ["High risk", num(p.listed), "scoring 50 or more", spark(o.risk_series, "High risk ships"), "risk"], ["Severe alerts", num(p.high), `of ${num(p.open)} open`, spark(o.alerts_series, "Alerts raised per hour"), "high"],
    ["Satellite findings", D.watch ? num(far) : "–", D.watch ? "no AIS, 24 h" : D.finds ? "watch not running" : "not available", "", D.finds?.length ? "sat" : ""], ["Areas off usual", S.areas.length ? num(off.length) : "–", S.areas.length ? `of ${S.areas.length} watched` : "learning", "", "areas"]];
  for (const el of $$(".kpis")) { const h = K.map(([l, n, s, g, go]) => `<button data-go="${go}" ${go ? "" : "disabled"}><span>${l}</span><b>${n}</b>${g}<small>${s}</small></button>`).join(""); if (el.h !== h) el.innerHTML = el.h = h }
}
document.addEventListener("click", e => { const g = e.target.closest(".kpis [data-go]")?.dataset.go; if (g === "analytics") show("analytics", "world"); if (g === "areas") show("analytics", S.areas.filter(a => a.off).sort((a, b) => Math.abs(b.diff) - Math.abs(a.diff))[0]?.name); if (g === "risk") show("vessels", { min_risk: 50, sort: "risk", desc: true }); if (g === "high") show("alerts", { status: "open", type: "", min_severity: 3 }); if (g === "sat") { kind = "sat"; stream(); if (narrow.matches) show("overview"); else dock(true) } });

/* ---------------------------------------------------------------- ships of interest */
const LV = { critical: 4, suspicious: 3, notable: 2, routine: 1 }, CH = { new: "New", up: "Raised", down: "Lowered" };
function boardList() {
  const el = $("#board"); if (!el) return; const b = D.board;
  if (!b) return; el.innerHTML = b.length ? b.slice(0, whole ? 30 : 8).map((x, i) => `<button class="ship s${LV[x.level] || 1} ${x.mmsi === S.sel ? "on" : ""}" data-v="${+x.mmsi}" title="${esc(x.why || "")}"><i>${i + 1}</i><b>${esc(x.name || "MMSI " + x.mmsi)}</b><em>${CH[x.change] ? `<u class="ch-${x.change}" title="${esc(x.change_text || "")}">${CH[x.change]}</u>` : ""}${x.plain ? pip(x.risk) : esc(x.level ? x.level[0].toUpperCase() + x.level.slice(1) : "")}</em><span>${esc(x.headline)}</span><small>${esc([TNAME[x.type], flag(x.flag), x.ts && `heard ${ago(x.ts)}`].filter(Boolean).join(", "))}</small></button>`).join("") + (b.length > 8 ? `<p class="pad all"><button class="link sm" data-whole>${whole ? "Show fewer" : `Show all ${Math.min(30, b.length)}`}</button></p>` : "") : `<div class="empty"><b>No ship stands out</b><p class="dim">The ranking fills as ships are assessed.</p></div>`;
}
function areaList() {
  const el = $("#arealist"); if (!el) return; if (!S.areas.length) return el.innerHTML = D.err ? `<p class="dim sm pad">${esc(D.err)}</p>` : `<div class="skel pad"><i class="skeleton"></i><i class="skeleton"></i></div>`;
  const a = S.areas.filter(x => x.off).sort((x, y) => Math.abs(y.diff) - Math.abs(x.diff)); el.innerHTML = a.length ? a.map(x => { const w = Math.min(50, Math.abs(x.diff) * 50); return `<button class="area ${x.diff > 0 ? "up" : "down"}" data-area="${esc(x.name)}"><b>${esc(x.name)}</b><span>${x.text}</span><i><u style="width:${w}%;${x.diff > 0 ? "left:50%" : `left:${50 - w}%`}"></u></i><small>${num(x.total)} now, usually ${num(x.base)}</small></button>` }).join("") : `<p class="dim sm pad">All ${S.areas.length} areas are within their usual range.</p>`;
}

/* ---------------------------------------------------------------- activity */
function events() {
  const a = [...alerts.values()].filter(x => x.severity >= 2 && x.type !== "unseen").map(x => ({ k: "alert", ts: x.ts, s: x.severity, t: ATYPE[x.type] || x.label, n: alertName(x), d: x.title, id: x.id }));
  const f = (D.finds || []).map(x => ({ k: "sat", ts: x.ts, s: x.kind === "unseen" ? 3 : 1, t: x.kind === "unseen" ? "On radar, no AIS received" : "Possible ship without AIS", n: `About ${num(Math.round(x.length_m))} m long, ${x.area || "unnamed area"}`, d: "", x }));
  const n = (D.news || []).map(x => ({ k: "news", ts: x.ts, s: 1, t: x.source || "News", n: x.title, d: x.place || "", x })); return [...a, ...f, ...n].filter(x => kind === "all" || x.k === kind).sort((x, y) => y.ts - x.ts).slice(0, 60);
}
let seen = 0;
function stream() {
  const h = events(), top = h[0]?.ts || 0; const html = h.map((e, i) => `<button class="ev s${e.s} ${seen && e.ts > seen ? "in" : ""}" data-ev="${i}"><i class="${e.k}"></i><time title="${utc(e.ts)}">${ago(e.ts)}</time><span>${esc(e.t)}</span><b>${esc(e.n)}</b></button>`).join("") || `<div class="empty"><b>Nothing here yet</b><p class="dim">${{ sat: D.watch ? "No satellite findings in the last two days." : "The satellite watch is not running, so nothing can be said about ships without AIS.", news: D.news ? D.press.good ? "No incident reports in the last two days." : "No news source has answered in the last 6 hours, so reports may be missing." : "News is not available right now." }[kind] || "New alerts, satellite findings and news appear here."}</p></div>`;
  for (const el of $$(".events")) { el.innerHTML = html; el.evs = h } for (const b of $$("[data-kind]")) b.setAttribute("aria-pressed", b.dataset.kind === kind); seen = Math.max(seen, top);
}
const FILTER = `<div class="seg" role="group" aria-label="Activity type">${[["all", "All"], ["alert", "Alerts"], ["sat", "Satellite"], ["news", "News"]].map(([k, l]) => `<button data-kind="${k}" aria-pressed="${k === "all"}">${l}</button>`).join("")}</div>`;
document.addEventListener("click", e => {
  const k = e.target.closest("[data-kind]"); if (k) { kind = k.dataset.kind; return stream() } const a = e.target.closest("[data-area]"); if (a) { const r = S.areas.find(x => x.name === a.dataset.area); return r && fit([[r.box[1], r.box[0]], [r.box[3], r.box[2]]], 60) }
  const b = e.target.closest("[data-ev]"), ev = b?.closest(".events")?.evs?.[b.dataset.ev]; if (!ev) return; if (ev.k === "alert") { show("alerts"); openAlert(ev.id) } else if (ev.k === "sat") { fly(ev.x.lon, ev.x.lat, 10); load("space").then(m => m.spot?.({ ...ev.x, k: ev.x.kind, t: ev.x.ts, len: ev.x.length_m, note: ev.x.note || "" }, context(new AbortController().signal))).catch(e => toast(e.message)) } else { if (link(ev.x.url) !== "#") window.open(ev.x.url, "_blank", "noopener,noreferrer"); if (ev.x.lat != null) fly(ev.x.lon, ev.x.lat, 6) }
});

/* ---------------------------------------------------------------- feed health */
function health() {
  const p = S.pulse, ok = p.connected && p.lag != null && p.lag < 1500, F = [["Chokepoints", "Chokepoints"], ["Hotspots", "Hotspots"], ["Finland", "Finland"]].map(([k, l]) => [l, !p.connected && p.lag == null ? "warn" : (p.down || []).includes(k) ? "bad" : ok ? "ok" : "bad"]).concat([["Satellite", D.watch ? "ok" : "off", D.over?.satellite && `last pass checked: ${D.over.satellite.area}, ${ago(D.over.satellite.ts)}`], ["News", !D.news ? "off" : D.press.good ? "ok" : "warn", D.news && `${D.press.good} of ${D.press.all} sources answered in the last 6 hours`]]);
  const h = `<span class="lead">${ok ? `Last message ${p.lag < 60 ? "under a minute" : `${p.lag / 60 | 0} min`} ago` : p.lag == null ? "Waiting for the first message" : `No message for ${p.lag / 60 | 0} min`}</span>` + F.map(([l, s, t]) => `<span title="${esc(t || D.over?.feeds?.[l]?.error || `${l}: ${{ ok: "working", warn: "waiting", bad: "down", off: "not available" }[s]}`)}"><i class="dot ${s}"></i>${l}</span>`).join(""); for (const el of $$(".health")) if (el.h !== h) el.innerHTML = el.h = h;
}

/* ---------------------------------------------------------------- layout */
export function dock(open) { if (open == null) open = $("#feeds").hidden; store.set("dock", open); layout() }
export function layout() { const f = document.body.classList.contains("focus"); $("#feeds").hidden = f || narrow.matches || !store.get("dock", true); $("#dock-open").hidden = f || narrow.matches || !$("#feeds").hidden; $("#strip").hidden = f || narrow.matches; }
export function overview(el) {
  el.innerHTML = (narrow.matches ? `<div class="kpis"></div>` : "") + `<div class="sec"><h3>Ships of interest</h3><small>${D.updated ? `Ranked ${ago(D.updated)}` : ""}</small></div><div id="board"><div class="skel pad"><i class="skeleton"></i><i class="skeleton"></i><i class="skeleton"></i><i class="skeleton"></i></div></div><div class="sec"><h3>Areas off their usual traffic</h3><button class="link sm" data-traffic>All areas</button></div><div id="arealist"></div>` + (narrow.matches ? `<div class="sec"><h3>Activity</h3></div>${FILTER}<div class="events"></div><div class="health"></div>` : "") + `<p class="dim sm pad">Rankings are leads for a person to check, not findings.</p>`;
  $("#board").onclick = e => { if (e.target.closest("[data-whole]")) { whole = !whole; boardList() } }; $("[data-traffic]", el).onclick = () => show("analytics", "world"); paint();
}
const paint = () => { numbers(); boardList(); areaList(); stream(); health() };
$("#feeds").innerHTML = `<div class="ph"><h2>Activity</h2><button class="icon" data-dock aria-label="Hide activity">${svg('<path d="M6 6l12 12M18 6L6 18"/>')}</button></div>${FILTER}<div class="events scroll"></div><div class="health"></div>`;
$("#feeds [data-dock]").onclick = () => { dock(false); $("#dock-open").focus() }; $("#dock-open").onclick = () => { dock(true); $("#feeds [data-dock]").focus() };
narrow.addEventListener("change", () => { layout(); if (S.view === "overview") show("overview") });
