/* Shared helpers, state and small charts. No knowledge of panels or the map. */
export const $ = (s, r = document) => r.querySelector(s), $$ = (s, r = document) => [...r.querySelectorAll(s)];
export const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
export const TYPES = ["unknown", "cargo", "tanker", "passenger", "fishing", "tug", "military", "pleasure", "highspeed", "service", "other"];
export const TNAME = { unknown: "Unknown type", cargo: "Cargo", tanker: "Tanker", passenger: "Passenger", fishing: "Fishing", tug: "Tug", military: "Military / law enforcement", pleasure: "Pleasure / sail", highspeed: "High-speed craft", service: "Service craft", other: "Other" };
export const ATYPE = { listed: "Sanctioned vessel present", dark: "AIS gap", sts: "Possible ship-to-ship transfer", loiter: "Loitering", jump: "Position anomaly", identity: "Identity change", zone: "Zone activity", cable: "Slow over cable corridor", distress: "Distress beacon", watch: "Watchlist movement", unseen: "Ship on radar without AIS", absent: "Not where it reports", draught: "Cargo change at sea", deviation: "Route deviation", exposure: "Linked to a sanctioned party" };
export const SEV = ["", "Low", "Medium", "High", "Critical"], DISP = { confirmed: "Confirmed", benign: "Benign", false_positive: "False positive", explained: "Explained automatically", unverified: "Could not be verified" };
export const FINDINGS = Object.fromEntries(Object.entries(DISP).slice(0, 3));      // the ones a person may choose
export const GROUP = { cargo: ["Cargo", "--cargo"], tanker: ["Tankers", "--tanker"], fishing: ["Fishing", "--fishing"], rest: ["All others", "--rest"] };
export const groupOf = t => t === 1 || t === "cargo" ? "cargo" : t === 2 || t === "tanker" ? "tanker" : t === 4 || t === "fishing" ? "fishing" : "rest";
export const css = v => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const region = new Intl.DisplayNames(["en"], { type: "region" }), nf = new Intl.NumberFormat("en");
export const flag = c => { try { return c ? region.of(c) : "Unknown flag" } catch { return c } };
export const num = n => n == null || Number.isNaN(n) ? "–" : nf.format(n);
export const utc = t => t ? new Date(t * 1000).toISOString().slice(0, 16).replace("T", " ") + "Z" : "–";
let skew = 0; export const now = () => Math.floor(Date.now() / 1000) + skew, setNow = t => skew = t - Math.floor(Date.now() / 1000);
export const ago = t => { if (!t) return "never"; const s = Math.max(0, now() - t); return s < 60 ? "now" : s < 3600 ? `${s / 60 | 0} min ago` : s < 172800 ? `${s / 3600 | 0} h ago` : `${s / 86400 | 0} d ago` };
/* "4779 min" says nothing to a reader. */
export const plain = s => String(s ?? "").replace(/\b(\d{3,}) min\b/g, (m, n) => n < 120 ? m : n < 2880 ? `${+(n / 60).toFixed(1)} h` : `${+(n / 1440).toFixed(1)} days`);
export const pos = (a, o) => `${Math.abs(a).toFixed(4)}° ${a < 0 ? "S" : "N"}, ${Math.abs(o).toFixed(4)}° ${o < 0 ? "W" : "E"}`;
export const band = r => r >= 70 ? 4 : r >= 50 ? 3 : r >= 20 ? 2 : 1, BAND = ["", "Low", "Elevated", "High", "Critical"], BCOL = ["", "--ink3", "--warn", "--ser", "--crit"];
export const pip = r => `<span class="pip r${band(r)}" title="Risk ${+r}, ${BAND[band(r)].toLowerCase()}">${+r}</span>`;
export const store = { get: (k, d) => { try { return JSON.parse(localStorage[k]) ?? d } catch { return d } }, set: (k, v) => { try { localStorage[k] = JSON.stringify(v) } catch { } } };
export const feat = (id, lon, lat, p) => ({ type: "Feature", id, geometry: { type: "Point", coordinates: [lon, lat] }, properties: p }), fc = f => ({ type: "FeatureCollection", features: f });
export const path = (coordinates, properties = {}) => ({ type: "Feature", properties, geometry: { type: "LineString", coordinates } });
export const row = (k, v) => v == null || v === "" ? "" : `<dt>${k}</dt><dd>${v}</dd>`;
export const opts = (o, s, all) => (all ? `<option value="">${all}</option>` : "") + Object.entries(o).map(([k, v]) => `<option value="${esc(k)}" ${k === String(s) ? "selected" : ""}>${esc(v)}</option>`).join("");
export const svg = d => `<svg class="ic" viewBox="0 0 24 24" aria-hidden="true">${d}</svg>`;
export const link = u => /^https?:\/\//i.test(u || "") ? esc(u) : "#";
export const quiet = matchMedia("(prefers-reduced-motion:reduce)"), phone = matchMedia("(max-width:820px)"), narrow = matchMedia("(max-width:1179px)");

/* One mutable place for what is on screen. */
export const S = { me: null, map: null, sel: null, view: null, pulse: {}, board: [], areas: [], listed: new Set() };
export const can = r => ({ viewer: 0, analyst: 1, admin: 2 })[S.me?.role] >= r;
const ears = {}; export const on = (k, f) => (ears[k] ??= []).push(f), emit = (k, v) => (ears[k] || []).forEach(f => { try { f(v) } catch (e) { console.warn(k, e) } });

/* One request. Gives up on a server that never answers, and lets a person whose session ended sign in and carry on. */
export async function api(p, opt = {}) {
  const o = opt.json ? { ...opt, method: opt.method || "POST", body: JSON.stringify(opt.json), headers: { "Content-Type": "application/json" } } : opt, stop = new AbortController(), quit = () => stop.abort(); let late = false, r;
  const timer = setTimeout(() => { late = true; quit() }, o.method && o.method !== "GET" ? 180e3 : 60e3); if (o.signal?.aborted) quit(); o.signal?.addEventListener("abort", quit, { once: true });
  try { r = await fetch("/api" + p, { ...o, signal: stop.signal }) } catch (e) { if (late) throw Error("The server is taking too long to answer. Try again in a moment."); if (e.name === "AbortError") throw e; throw Error("The server could not be reached. Check your connection.") } finally { clearTimeout(timer) }
  if (r.status === 401 && p !== "/login") { await signInAgain(); return api(p, opt) }
  if (!r.ok) { const d = (await r.json().catch(() => ({}))).detail, e = Error(Array.isArray(d) ? d.map(x => `${x.loc?.at(-1)}: ${x.msg}`).join("; ") : r.status !== 500 && d || `The server could not do this (error ${r.status}). Try again in a moment.`); e.status = r.status; throw e }
  if (o.raw) return r; try { return await r.json() } catch (e) { if (e.name === "AbortError") throw e; throw Error("The server sent an answer that could not be read. Try again.") }
}
let asking = null;
function signInAgain() {
  return asking ??= new Promise(done => {
    const d = document.createElement("dialog"); d.id = "again"; d.setAttribute("aria-labelledby", "again-t"); d.innerHTML = `<form class="stack"><h2 id="again-t">Sign in again</h2><p class="dim">Your session has ended. Nothing you were doing is lost.</p><input type="hidden" name="username" autocomplete="username" value="${esc(S.me?.name)}"><label>Password for ${esc(S.me?.name)}<input name="password" type="password" autocomplete="current-password" required></label><p class="err" role="alert"></p><div class="two"><button class="primary">Sign in</button><button type="button">Leave</button></div></form>`;
    document.body.append(d); d.oncancel = e => e.preventDefault(); $("[type=button]", d).onclick = () => location.replace("/"); d.showModal();
    $("form", d).onsubmit = async e => { e.preventDefault(); const b = $(".primary", d); b.disabled = true; try { S.me = await api("/login", { json: Object.fromEntries(new FormData(e.target)) }); asking = null; d.close(); d.remove(); done() } catch (x) { $(".err", d).textContent = x.message; e.target.password.select() } b.disabled = false };
  });
}
/* Saves a file through a normal request, so a refusal shows as a message instead of replacing the page. */
export async function download(p) {
  const r = await api(p, { raw: true }), a = document.createElement("a"); a.href = URL.createObjectURL(await r.blob()); a.download = /filename="?([^";]+)/.exec(r.headers.get("content-disposition") || "")?.[1] || p.split("?")[0].split("/").at(-1); a.click(); setTimeout(() => URL.revokeObjectURL(a.href), 30e3);
}
export const maybe = (p, d = null) => api(p).catch(e => { if (e.status !== 404) console.warn(p, e.message); return d });   // optional sources: carry on without them
export function toast(msg, fn, kind = "") {
  const box = $("#toasts"); for (const t of [...box.children]) if (t.textContent === msg) t.remove(); while (box.children.length > 3) box.firstChild.remove();
  const e = document.createElement(fn ? "button" : "div"); e.textContent = msg; e.className = kind; box.append(e);
  if (fn) e.onclick = () => { fn(); e.remove() }; setTimeout(() => e.remove(), fn ? 12000 : 5000);
}
/* What to tell a person: a fault in our own code is not their language. */
export const say = e => { if (["TypeError", "ReferenceError", "RangeError", "SyntaxError"].includes(e?.name)) { console.warn(e); return "Something went wrong here. Try again, or reload the page." } return e?.message || "Something went wrong here." };
export const guard = f => async (...a) => { try { return await f(...a) } catch (e) { if (e.name !== "AbortError") toast(say(e), null, "bad") } };
export function dialog(html, submit) {
  const d = $("#dlg"); d.onclick = null; d.className = ""; d.innerHTML = `<form class="stack">${html}<p class="err" role="alert"></p></form>`; name(d); d.showModal();
  $("form", d).onsubmit = async e => { e.preventDefault(); if (e.submitter?.value === "cancel") return d.close(); const b = e.submitter; if (b) b.disabled = true; try { await submit?.(new FormData(e.target), e.submitter?.value); d.close() } catch (x) { $(".err", d).textContent = say(x) } finally { if (b) b.disabled = false } };
}
export function sheet(html, cls = "") { const d = $("#dlg"); d.onclick = null; d.className = cls; d.innerHTML = `<div class="stack">${html}<div><button data-ok autofocus>Close</button></div></div>`; name(d); $("[data-ok]", d).onclick = () => d.close(); d.showModal(); return d }
const name = d => { const h = $("h2", d); if (h) { h.id = "dlg-t"; d.setAttribute("aria-labelledby", "dlg-t") } else d.removeAttribute("aria-labelledby") };
export const BTNS = l => `<div class="two"><button class="primary">${l}</button><button value="cancel" formnovalidate>Cancel</button></div>`;

/* Redraws a list without losing the reader's place: unchanged content is left alone, and keyboard focus returns to the same item. */
export function put(el, html, always) {
  if (!el || (el.h === html && !always)) return; const a = document.activeElement, k = e => JSON.stringify(e.dataset), was = el.contains(a) && a !== el ? k(a) : null, top = el.scrollTop; el.innerHTML = el.h = html; el.scrollTop = top;
  if (was) $$("button,summary,a,input", el).find(e => k(e) === was)?.focus({ preventScroll: true });
}

/* ---------------------------------------------------------------- charts */
export function line(el, pts, { label, unit = "", h = 110, hover }) {
  if (!el) return; const W = Math.max(240, el.clientWidth || 340), H = h, L = 30, B = 16, max = Math.max(1, ...pts.map(p => p[1])) * 1.08, a = pts[0][0], z = pts.at(-1)[0] || a + 1;
  const X = t => L + (W - L - 4) * (t - a) / Math.max(1, z - a), Y = v => 6 + (H - B - 6) * (1 - v / max), d = t => new Date(t * 1000).toISOString().slice(...(z - a > 172800 ? [5, 10] : [11, 16]));
  const xy = pts.map(p => `${X(p[0]).toFixed(1)},${Y(p[1]).toFixed(1)}`).join(" ");
  el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(label)} over time, highest ${num(Math.round(max / 1.08))}${esc(unit)}"><path class="ax" d="M${L} ${Y(0)}H${W}"/><path class="ax dash" d="M${L} ${Y(max / 1.08)}H${W}"/><text x="${L - 5}" y="${Y(max / 1.08) + 4}" text-anchor="end">${num(Math.round(max / 1.08))}</text><text x="${L - 5}" y="${Y(0) + 3}" text-anchor="end">0</text><text x="${L}" y="${H - 2}">${d(a)}</text><text x="${W}" y="${H - 2}" text-anchor="end">${d(z)}</text>
   <polygon class="ar" points="${L},${Y(0)} ${xy} ${X(z)},${Y(0)}"/><polyline class="ln" points="${xy}"/><g class="c" visibility="hidden"><line class="cr" y1="6" y2="${H - B}"/><circle r="4"/></g></svg><div class="tip" hidden></div>`;
  const s = $("svg", el), c = $(".c", el), t = $(".tip", el);
  s.onpointermove = e => { const r = s.getBoundingClientRect(), x = (e.clientX - r.left) / r.width * W, p = pts.reduce((m, q) => Math.abs(X(q[0]) - x) < Math.abs(X(m[0]) - x) ? q : m), px = X(p[0]); c.setAttribute("visibility", "visible"); c.firstChild.setAttribute("x1", px); c.firstChild.setAttribute("x2", px); c.lastChild.setAttribute("cx", px); c.lastChild.setAttribute("cy", Y(p[1])); t.hidden = false; t.textContent = `${num(p[1])}${unit}, ${utc(p[0])}`; t.style.left = Math.min(r.width - 80, Math.max(80, px / W * r.width)) + "px"; t.style.top = Y(p[1]) / H * r.height + "px"; hover?.(p) };
  s.onpointerleave = () => { c.setAttribute("visibility", "hidden"); t.hidden = true; hover?.(null) };
}
export const bars = (rows, name = x => x) => { const m = Math.max(1, ...rows.map(r => r[1])); return rows.map(([k, n]) => `<div class="hb" title="${esc(name(k))}: ${num(n)}"><span>${esc(name(k))}</span><div><i style="width:${n / m * 100}%"></i></div><b>${num(n)}</b></div>`).join("") };
/* Tiny trend: scaled to its own range, so it shows shape, not size. */
export function spark(p, label = "") {
  if (!p || p.length < 3) return ""; const v = p.map(x => Array.isArray(x) ? x[1] : x), lo = Math.min(...v), hi = Math.max(...v), X = i => 1 + i / (v.length - 1) * 62, Y = n => hi === lo ? 9 : 16 - (n - lo) / (hi - lo) * 14, q = v.map((n, i) => `${X(i).toFixed(1)},${Y(n).toFixed(1)}`).join(" ");
  return `<svg class="spark" viewBox="0 0 66 18" role="img" aria-label="${esc(label)} between ${num(lo)} and ${num(hi)}"><polygon points="1,18 ${q} 63,18"/><polyline points="${q}"/><circle cx="${X(v.length - 1)}" cy="${Y(v.at(-1)).toFixed(1)}" r="1.8"/></svg>`;
}

/* ---------------------------------------------------------------- reference text */
export const alertName = a => a.name || (a.mmsi ? "MMSI " + a.mmsi : "Unidentified ship");
export const DSET = { us_ofac_sdn: "US OFAC SDN list", us_trade_csl: "US Consolidated Screening List", ua_war_sanctions: "Ukraine war sanctions register", eu_sanctions_map: "EU sanctions map", eu_journal_sanctions: "EU Official Journal", eu_fsf: "EU financial sanctions", ca_dfatd_sema_sanctions: "Canada SEMA", ch_seco_sanctions: "Switzerland SECO", gb_fcdo_sanctions: "UK sanctions list", un_1718_vessels: "UN 1718 (DPRK) vessels", mc_fund_freezes: "Monaco asset freezes", fr_tresor_gels_avoir: "France asset freezes", be_fod_sanctions: "Belgium sanctions", us_cbp_forced_labor: "US CBP forced labour", tokyo_mou_detention: "Tokyo MoU detention", black_sea_mou_detention: "Black Sea MoU detention", abuja_mou_detention: "Abuja MoU detention", paris_mou_banned: "Paris MoU ban" };
export const dsets = s => String(s || "").split(";").filter(Boolean).map(d => DSET[d] || d.replace(/_/g, " ")).join(", ");
const SOURCES = [["Ship positions", "https://openwaters.io/ais/#license", "Open Waters AIS", "Volunteer database under ODbL 1.0. Personal, non-commercial use"], ["", "https://www.aishub.net", "AISHub contributors", "Positions may be displayed, not redistributed"], ["", "https://www.digitraffic.fi/en/marine-traffic/", "Fintraffic / digitraffic.fi", "CC BY 4.0"], ["", "https://www.barentswatch.no", "BarentsWatch, Norwegian Coastal Administration", "NLOD 2.0"], ["", "https://www.dma.dk", "Danish Maritime Authority", "Historical tracks"],
["Sanctions, ownership and detentions", "https://www.opensanctions.org", "OpenSanctions", "Lists and entity graph, CC BY-NC 4.0, non-commercial"], ["", "https://www.wikidata.org", "Wikidata", "Ship, company and port code facts, CC0"], ["Port names", "https://www.geonames.org", "GeoNames", "CC BY 4.0"], ["", "https://msi.nga.mil/Publications/WPI", "World Port Index", "US National Geospatial-Intelligence Agency, public domain"], ["Satellite imagery", "https://dataspace.copernicus.eu", "Copernicus Sentinel-1 and Sentinel-2", "Contains modified Copernicus Sentinel data, European Space Agency"], ["", "https://planetarycomputer.microsoft.com", "Microsoft Planetary Computer", "Hosts and serves the Sentinel scenes"],
["News and incidents", "https://gcaptain.com", "gCaptain", "Headlines link to the publisher"], ["", "https://splash247.com", "Splash247", ""], ["", "https://maritime-executive.com", "The Maritime Executive", ""], ["", "https://www.hellenicshippingnews.com", "Hellenic Shipping News", ""], ["", "https://www.seatrade-maritime.com", "Seatrade Maritime", ""], ["", "https://www.marinelink.com", "MarineLink", ""], ["", "https://www.gov.uk/maib-reports", "UK Marine Accident Investigation Branch", "Open Government Licence"], ["", "https://nautiskinformation.soefartsstyrelsen.dk", "Danish Maritime Authority", "Navigation warnings"], ["", "https://msi.nga.mil", "US National Geospatial-Intelligence Agency", "Broadcast warnings and piracy reports"], ["", "https://www.gdeltproject.org", "GDELT Project", "Worldwide news index"],
["Base map", "https://carto.com/attributions", "CARTO, OpenStreetMap contributors", "ODbL"], ["Sea marks", "https://www.openseamap.org", "OpenSeaMap", "CC BY-SA 2.0"], ["Submarine cables", "https://www.submarinecablemap.com", "TeleGeography", "CC BY-NC-SA, indicative routes"], ["Maritime boundaries", "https://www.marineregions.org", "Flanders Marine Institute", "CC BY 4.0"], ["Weather", "https://open-meteo.com", "Open-Meteo", "CC BY 4.0"], ["Hazards", "https://www.gdacs.org", "GDACS", "UN and European Commission"], ["Sign-in locations", "https://db-ip.com", "IP Geolocation by DB-IP", "CC BY 4.0, approximate"]];
export const sources = () => sheet(`<h2>Data sources</h2><div class="src">${SOURCES.map(([k, u, n, l]) => `${k ? `<h3>${k}</h3>` : ""}<p><a href="${u}" target="_blank" rel="noopener noreferrer">${n}</a> <span class="dim sm">${l}</span></p>`).join("")}</div><p class="dim sm">Not for navigation. AIS can be wrong, missing or falsified.</p>`, "mid");
