/* News: a tab in the vessel file, the Signals panel, incident marks on the map, and webhook settings for the System panel. */
export const title = "News";

const GROUP = { attack: "a", piracy: "a", seizure: "b", collision: "c", grounding: "c", fire: "c", casualty: "c", spill: "c", cable: "c" };
const group = k => GROUP[k] || "d";
const COLOUR = { a: "--crit", b: "--ser", c: "--warn", d: "--ink2" };
const SURE = { point: "charted position", coast: "somewhere off this coast", sea: "somewhere in this sea" };
const href = u => /^https?:\/\//i.test(u || "") ? u : "";
let kinds = {}, mapState = null;

const link = (r, esc) => href(r.url) ? `<a href="${esc(href(r.url))}" target="_blank" rel="noopener noreferrer">${esc(r.title)}</a>` : esc(r.title);
const where = (r, esc) => r.lat == null ? "Place not stated" : `${esc(r.place || "Position given")}, ${SURE[r.precision] || `within about ${r.radius} NM`}`;

function item(r, ctx, { fly = true, match = false } = {}) {
  const { esc } = ctx, also = r.also || [], ships = r.ships || [];
  return `<li class="g-${group(r.kind)}"><div class="top"><span class="kind">${esc(kinds[r.kind] || r.kind)}</span>${r.official ? `<span class="tag reported">Official</span>` : ""}${r.event || r.kind === "other" ? "" : `<span class="tag unknown">Background</span>`}${match ? `<span class="tag ${r.match === "imo" ? "reported" : "inferred"}">${r.match === "imo" ? "IMO number match" : "Name match only"}</span>` : ""}<time title="${esc(ctx.utc(r.ts))}">${esc(ctx.ago(r.ts))}</time></div>
   <h4>${link(r, esc)}</h4>${r.extract ? `<p>${esc(r.extract)}</p>` : ""}${r.note ? `<p class="care">${esc(r.note)}.</p>` : ""}
   ${match && r.match !== "imo" ? `<p class="care">The report gives a name, not an IMO number.${r.same_name > 1 ? ` ${r.same_name} ships we know of use this name.` : ""} It may be about another ship.</p>` : ""}
   <div class="meta"><span>${esc(r.source)}</span>${r.lat != null || r.kind !== "other" ? (fly && r.lat != null ? `<button class="link" data-fly="${r.id}">${where(r, esc)}</button>` : `<span>${where(r, esc)}</span>`) : ""}${r.distance_nm != null && r.event ? `<span>${ctx.num(r.distance_nm)} NM away</span>` : ""}${!match && ships.length ? `<span>Names ${ships.slice(0, 4).map(s => esc(s.name)).join(", ")}${ships.length > 4 ? ` and ${ships.length - 4} more` : ""}</span>` : ""}</div>
   ${also.length ? `<details><summary>Also reported by ${also.length === 1 ? esc(also[0].source) : `${also.length} others`}</summary>${also.map(a => `<div>${link(a, esc)} <span class="dim">${esc(a.source)}, ${esc(ctx.ago(a.ts))}</span></div>`).join("")}</details>` : ""}</li>`;
}

/* ---------------------------------------------------------------- vessel file */
export async function render(el, v, ctx) {
  const d = await ctx.api(`/signals/ship/${v.mmsi}`); if (ctx.signal.aborted) return;
  kinds = d.kinds;
  const all = [...d.named, ...d.near, ...d.regional], sec = (t, sub, rows, o) => rows.length ? `<h3>${t}</h3><p class="sub">${sub}</p><ul>${rows.map(r => item(r, ctx, o)).join("")}</ul>` : "";
  el.innerHTML = (d.stale ? `<p class="care">News has not been refreshed in the last 6 hours, so recent reports may be missing.</p>` : "") +
    (d.named.length ? sec("Reports naming this ship", "Being named in a report is not evidence of wrongdoing.", d.named, { match: true }) : `<h3>Reports naming this ship</h3><p class="none">None in the last 90 days from the sources we follow. Most ships are never in the news, so this says little either way.</p>`) +
    (d.near.length ? sec("Incidents nearby", "Within 150 NM of its last position, last 14 days. Distances are to the reported port, strait or position.", d.near) : `<h3>Incidents nearby</h3><p class="none">${d.placed ? "Nothing reported within 150 NM of its last position in the last 14 days." : "No position received yet, so nearby reports cannot be listed."}</p>`) +
    sec("Wider area", "Reports that only name the coast or sea this ship is in.", d.regional);
  flies(el, all, ctx);
}
function flies(el, rows, ctx) { el.onclick = e => { const b = e.target.closest("[data-fly]"), r = b && rows.find(x => x.id === +b.dataset.fly); if (r) go(r, ctx) } }

/* ---------------------------------------------------------------- map */
const ZOOM = { point: 10, port: 9, passage: 7.5 };
function go(r, ctx) {
  if (!ctx.map || r.lat == null) return;
  const calm = matchMedia("(prefers-reduced-motion:reduce)").matches, k = Math.cos(r.lat * Math.PI / 180), d = (r.radius || 3) / 60, z = ZOOM[r.precision] ?? Math.max(2.5, 8.6 - Math.log2(d * 60 / 30));
  ctx.map.flyTo({ center: [r.lon, r.lat], zoom: z, duration: calm ? 0 : 900 });
  ctx.map.getSource("signals-area")?.setData(ctx.fc([{ type: "Feature", properties: {}, geometry: { type: "Polygon", coordinates: [Array.from({ length: 65 }, (_, i) => [r.lon + d / Math.max(.1, k) * Math.cos(i * Math.PI / 32), r.lat + d * Math.sin(i * Math.PI / 32)])] } }]));
  popup(r, ctx);
}
function popup(r, ctx) {
  mapState?.pop?.remove();
  const p = new ctx.maplibregl.Popup({ offset: 12, focusAfterOpen: false, className: "m-signals-pop", maxWidth: "300px" }).setLngLat([r.lon, r.lat])
    .setHTML(`<b>${ctx.esc(kinds[r.kind] || "News")}</b> <span class="dim">${ctx.esc(ctx.ago(r.ts))}</span><p>${link(r, ctx.esc)}</p><span class="dim">${ctx.esc(r.source)}. ${where(r, ctx.esc)}</span>`).addTo(ctx.map);
  p.on("close", () => { if (mapState?.pop === p) ctx.map.getSource("signals-area")?.setData(ctx.fc([])) });
  if (mapState) mapState.pop = p;
}
function mark(colour, hollow) {
  const c = document.createElement("canvas"); c.width = c.height = 36; const x = c.getContext("2d");
  x.translate(18, 18); x.rotate(Math.PI / 4); x.lineWidth = hollow ? 4 : 3; x.fillStyle = hollow ? "#0a0f14" : colour; x.strokeStyle = hollow ? colour : "#0a0f14"; x.fillRect(-9, -9, 18, 18); x.strokeRect(-9, -9, 18, 18);
  return x.getImageData(0, 0, 36, 36);
}
export async function init(ctx) {
  const { map, fc, feat } = ctx, css = v => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
  if (map.getSource("signals")) return;
  for (const g in COLOUR) for (const h of [0, 1]) map.addImage(`signals-${g}${h}`, mark(css(COLOUR[g]), h), { pixelRatio: 2 });
  map.addSource("signals-area", { type: "geojson", data: fc([]) }); map.addSource("signals", { type: "geojson", data: fc([]) });
  map.addLayer({ id: "signals-area", type: "line", source: "signals-area", paint: { "line-color": css("--ink2"), "line-width": 1.2, "line-dasharray": [3, 3] } });
  map.addLayer({ id: "signals-marks", type: "symbol", source: "signals", layout: { "icon-image": ["concat", "signals-", ["get", "g"], ["get", "h"]], "icon-allow-overlap": true, "icon-size": ["interpolate", ["linear"], ["zoom"], 2, .8, 8, 1.15] } });
  mapState = { rows: [], pop: null };
  const load = async () => {
    if (document.hidden) return;
    try { const d = await ctx.api("/signals?hours=168&kind=map"); mapState.rows = d.items; map.getSource("signals").setData(fc(d.items.map(r => feat(r.id, r.lon, r.lat, { i: r.id, g: group(r.kind), h: ["sea", "coast"].includes(r.precision) ? 1 : 0, tip: r.title })))) }
    catch (e) { console.warn("signals", e) }
  };
  map.on("click", "signals-marks", e => { const i = e.features[0].properties.i, r = mapState.rows.find(x => x.id === i); if (r) { if (!kinds.attack) kinds = { ...KIND, ...kinds }; popup(r, ctx) } });
  map.on("mouseenter", "signals-marks", () => map.getCanvas().style.cursor = "pointer"); map.on("mouseleave", "signals-marks", () => map.getCanvas().style.cursor = "");
  setInterval(load, 1800e3); await load();
}
const KIND = { attack: "Attack", piracy: "Piracy or robbery", seizure: "Seizure or detention", collision: "Collision", grounding: "Grounding", cable: "Cable or pipeline damage", fire: "Fire or explosion", spill: "Spill", casualty: "Loss or casualty", closure: "Closure or blockage", weather: "Severe weather", navigation: "Navigation warning", sanctions: "Sanctions" };

/* ---------------------------------------------------------------- Signals panel */
export async function panel(el, ctx) {
  const f = { kind: "incidents", region: "", hours: 168 }; let data = { items: [] }, turn = 0;
  el.innerHTML = `<div class="filters"><select data-f="kind" aria-label="Kind"></select><select data-f="region" aria-label="Region"></select><select data-f="hours" aria-label="Period"><option value="72">Last 3 days</option><option value="168" selected>Last 7 days</option><option value="720">Last 30 days</option><option value="2160">Last 90 days</option></select></div>
   <p class="count" role="status"></p><ul></ul><footer></footer>`;
  const q = s => el.querySelector(s);
  const draw = () => {
    const regions = [...new Set(data.items.map(r => r.region).filter(Boolean))].sort(); if (f.region && !regions.includes(f.region)) f.region = "";
    q("[data-f=region]").innerHTML = `<option value="">All regions</option>` + regions.map(r => `<option ${r === f.region ? "selected" : ""}>${ctx.esc(r)}</option>`).join("");
    q("[data-f=kind]").innerHTML = `<option value="incidents">Incidents</option><option value="" ${f.kind ? "" : "selected"}>All reports and comment</option>` + Object.entries(kinds).map(([k, n]) => `<option value="${k}" ${k === f.kind ? "selected" : ""}>${ctx.esc(n)}</option>`).join("");
    const rows = data.items.filter(r => !f.region || r.region === f.region);
    q(".count").textContent = rows.length ? `${rows.length} ${rows.length === 1 ? "report" : "reports"}, newest first` : "";
    q("ul").innerHTML = rows.map(r => item(r, ctx)).join("") || `<li class="none">${data.sources?.some(s => s.ok) ? "Nothing reported for this choice. Try a longer period or another kind." : "No news source has answered yet. The first reports appear a few minutes after the server starts."}</li>`;
    const bad = (data.sources || []).filter(s => s.error), good = (data.sources || []).filter(s => !s.error && s.ok);
    q("footer").innerHTML = `<p>Headlines are claims by their source. Kinds and places are assigned by fixed rules and can be wrong: open the report before you rely on it.</p>` + (good.length ? `<p>Sources: ${good.map(s => ctx.esc(s.name)).join(", ")}.</p>` : "") + (bad.length ? `<p>Not available now: ${bad.map(s => `${ctx.esc(s.name)} (${ctx.esc(s.error)})`).join(", ")}.</p>` : "");
  };
  const load = async () => {
    const t = ++turn; q("ul").setAttribute("aria-busy", "true");
    try { const d = await ctx.api(`/signals?hours=${f.hours}&kind=${f.kind}`); if (t !== turn || !el.isConnected) return; data = d; kinds = d.kinds; draw() }
    catch (e) { if (t !== turn || e.name === "AbortError") return; if (!data.sources) throw e; ctx.toast(e.message) } finally { q("ul")?.removeAttribute("aria-busy") }
  };
  el.onchange = e => {
    const k = e.target.dataset.f; f[k] = e.target.value; k === "region" ? draw() : load();
  };
  el.onclick = e => { const b = e.target.closest("[data-fly]"), r = b && data.items.find(x => x.id === +b.dataset.fly); if (r) go(r, ctx) };
  await load();
}

/* ---------------------------------------------------------------- webhooks (System panel, admins) */
const FORMAT = { json: "Signed JSON, for your own system", slack: "Slack", discord: "Discord", teams: "Microsoft Teams" }, SEV = { 1: "Any severity", 2: "Medium and up", 3: "High and up", 4: "Critical only" };
export async function webhooks(el, ctx) {
  const { esc } = ctx; el.classList.add("m-signals"); let d, shown = null;
  const load = async () => { d = await ctx.api("/webhooks"); if (el.isConnected) draw() };
  const act = f => async (...a) => { try { await f(...a) } catch (e) { ctx.toast(e.message) } };
  const status = h => !h.enabled ? ["unknown", "Off"] : h.error ? ["estimated", "Failing"] : h.last_ok ? ["reported", "Working"] : ["unknown", "Not used yet"];
  const row = l => `<tr><td>${esc(ctx.utc(l.ts))}</td><td>${l.test ? "Test" : `${l.alerts} alert${l.alerts === 1 ? "" : "s"}`}</td><td>${l.error ? esc(l.error) : `Delivered in ${ctx.num(l.ms)} ms`}</td></tr>`;
  const draw = () => {
    el.innerHTML = `<p class="sub">Sends each new alert to an address you choose, such as a Slack channel. Only alerts raised after a webhook is added are sent.</p>
     ${shown ? `<div class="secret" role="alert"><b>Signing secret for ${esc(shown.name)}</b><p>Copy it now. It will not be shown again.</p><code>${esc(shown.secret)}</code><div class="btn-row"><button data-copy>Copy</button><button data-hide>I have saved it</button></div></div>` : ""}
     ${d.items.map(h => { const [c, t] = status(h); return `<div class="hook"><div class="top"><b>${esc(h.name)}</b><span class="tag ${c}">${t}</span></div><p class="mono">${esc(h.url)}</p>
      <p>${esc(FORMAT[h.format].split(",")[0])}. ${esc(SEV[h.min_severity])}. ${h.types.length ? h.types.map(x => esc(d.types[x] || x)).join(", ") : "All alert types"}.${h.watch_only ? " Watchlist only." : ""}${h.waiting ? ` ${h.waiting} waiting.` : ""}</p>${h.error ? `<p class="care">${esc(h.error)}</p>` : ""}
      <div class="btn-row"><button data-test="${h.id}">Send test</button><button data-edit="${h.id}">Edit</button><button data-toggle="${h.id}">${h.enabled ? "Switch off" : "Switch on"}</button><button data-del="${h.id}">Delete</button></div>
      ${h.log.length ? `<details><summary>Last deliveries</summary><div class="wide"><table><tbody>${h.log.map(row).join("")}</tbody></table></div></details>` : ""}</div>` }).join("") || `<p class="none">No webhooks yet.</p>`}
     <div class="btn-row"><button data-add ${d.items.length >= d.max ? "disabled" : ""}>Add webhook</button></div>
     <p class="sub">${d.items.length} of ${d.max} used. ${d.sent_mb} of ${d.allowance_mb} MB sent this month.${d.sending ? "" : " Sending is paused on this server because live feeds are off. Tests still work."}</p>
     <details><summary>How to check the signature</summary><p>Each message carries X-Maritime-Timestamp and X-Maritime-Signature. The signature is v1= followed by the hex HMAC-SHA256 of the timestamp, a full stop and the exact request body, keyed with the secret. Refuse messages older than five minutes. A webhook that keeps failing for about eight hours is switched off.</p></details>`;
  };
  const body = (h, x = {}) => ({ name: h.name, url: "", format: h.format, min_severity: h.min_severity, types: h.types, watch_only: h.watch_only, enabled: h.enabled, ...x });
  const form = h => ctx.dialog(`<h2>${h ? "Edit webhook" : "Add webhook"}</h2><label>Name<input name="name" required maxlength="60" value="${esc(h?.name || "")}"></label>
    <label>Address<input name="url" type="url" pattern="https://.+" title="Starts with https://" maxlength="1000" autocomplete="off" ${h ? `placeholder="Leave empty to keep ${esc(h.url)}"` : `required placeholder="https://"`}></label>
    <label>Format<select name="format">${Object.entries(FORMAT).map(([k, n]) => `<option value="${k}" ${h?.format === k ? "selected" : ""}>${n}</option>`).join("")}</select></label>
    <label>Severity<select name="min_severity">${Object.entries(SEV).map(([k, n]) => `<option value="${k}" ${+k === (h?.min_severity ?? 2) ? "selected" : ""}>${n}</option>`).join("")}</select></label>
    <details class="m-signals-types" ${h?.types.length ? "open" : ""}><summary>Alert types (none ticked means all)</summary>${Object.entries(d.types).map(([k, n]) => `<label class="c"><input type="checkbox" name="types" value="${k}" ${h?.types.includes(k) ? "checked" : ""}>${esc(n)}</label>`).join("")}</details>
    <label class="c"><input type="checkbox" name="watch_only" ${h?.watch_only ? "checked" : ""}>Only ships on the watchlist</label>${h ? `<label class="c"><input type="checkbox" name="new_secret">Make a new signing secret</label>` : ""}
    <div class="two"><button class="primary">${h ? "Save" : "Add"}</button><button value="cancel" formnovalidate>Cancel</button></div>`, async fd => {
    const p = { name: fd.get("name").trim(), url: fd.get("url").trim(), format: fd.get("format"), min_severity: +fd.get("min_severity"), types: fd.getAll("types"), watch_only: fd.has("watch_only"), new_secret: fd.has("new_secret"), enabled: h ? h.enabled : true };
    const r = await ctx.api(h ? `/webhooks/${h.id}` : "/webhooks", { method: h ? "PUT" : "POST", json: p }); if (r.secret) shown = { name: p.name, secret: r.secret }; await load();
  });
  el.onclick = act(async e => {
    const b = e.target.closest("button"); if (!b) return; const s = b.dataset, h = d.items.find(x => x.id === +(s.test || s.edit || s.toggle || s.del));
    if ("add" in s) form(); else if ("hide" in s) { shown = null; draw() } else if ("copy" in s) { await navigator.clipboard.writeText(shown.secret); ctx.toast("Secret copied") } else if (s.edit) form(h);
    else if (s.test) { b.disabled = true; b.textContent = "Sending"; try { const r = await ctx.api(`/webhooks/${h.id}/test`, { method: "POST" }); ctx.toast(r.ok ? "Test delivered" : `Test failed. ${r.error}`) } finally { await load() } }
    else if (s.toggle) { await ctx.api(`/webhooks/${h.id}`, { method: "PUT", json: body(h, { enabled: !h.enabled }) }); await load() }
    else if (s.del) ctx.dialog(`<h2>Delete ${esc(h.name)}?</h2><p>Alerts will no longer be sent there. This cannot be undone.</p><div class="two"><button class="primary">Delete</button><button value="cancel">Cancel</button></div>`, async () => { await ctx.api(`/webhooks/${h.id}`, { method: "DELETE" }); await load() });
  });
  await load();
}
