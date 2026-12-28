/* The printable intelligence report. Everything shown comes from the same endpoints as the vessel file; nothing is written here by hand or by AI. */
const $ = s => document.querySelector(s), esc = s => String(s ?? "").replace(/[&<>"']/g, c => `&#${c.charCodeAt()};`), cap = s => s ? s[0].toUpperCase() + s.slice(1) : "";
const utc = t => t ? new Date(t * 1000).toISOString().slice(0, 16).replace("T", " ") + " UTC" : "Not known", num = n => new Intl.NumberFormat("en").format(n), web = u => /^https?:\/\//i.test(u || "");
const region = new Intl.DisplayNames(["en"], { type: "region" }), flag = c => { try { return c ? region.of(c) : "Unknown" } catch { return c } };
const m = +new URLSearchParams(location.search).get("mmsi"), LEVEL = { routine: 1, notable: 2, suspicious: 3, critical: 4 };
const get = async u => { const r = await fetch("/api" + u); if (!r.ok) throw Error(r.status === 401 ? "Sign in first, then open the report again." : r.status === 404 ? "No ship with this number has been seen." : "The report could not be loaded. Try again in a minute."); return r.json() };
const maybe = u => get(u).catch(() => null), table = (head, rows, cls = "wide") => `<table class="${cls}"><thead><tr>${head.map(h => `<th>${h}</th>`).join("")}</tr></thead><tbody>${rows.map(r => `<tr>${r.map(c => `<td>${c}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
const kv = rows => `<table class="kv"><tbody>${rows.filter(r => r[1] != null && r[1] !== "").map(([k, v]) => `<tr><td>${k}</td><td>${v}</td></tr>`).join("")}</tbody></table>`;
const short = i => i.length > 24 ? i.slice(0, 18) + "\u2026" : i;
const refs = ids => (ids || []).slice(0, 6).map(i => `<a class="ref" href="#ev-${esc(i)}">[${esc(short(i))}]</a>`).join(" "), src = (u, t = "source") => web(u) ? `<a class="src-link" href="${esc(u)}" rel="noopener noreferrer" target="_blank">${t}</a>` : "";
const none = t => `<p class="sub">${t}</p>`, NOANSWER = "This source did not answer when the report was made, so the section is empty. That says nothing about the ship.";

/* A light base map as a picture, drawn by the same map library and style host as the app. Null when it cannot be drawn in time: the graticule and scale still stand. */
function basemap(center, zoom, w, h) {
  return new Promise(done => {
    if (!window.maplibregl) return done(null); const box = document.body.appendChild(document.createElement("div")); box.style.cssText = `position:absolute;left:-9999px;width:${w}px;height:${h}px`; let map;
    const end = v => { clearTimeout(t); try { map?.remove() } catch { } box.remove(); done(v) }, t = setTimeout(end, 12000, null);
    try { map = new maplibregl.Map({ container: box, style: "https://basemaps.cartocdn.com/gl/positron-gl-style/style.json", center, zoom, interactive: false, attributionControl: false, fadeDuration: 0, pixelRatio: 2, renderWorldCopies: true, canvasContextAttributes: { preserveDrawingBuffer: true }, preserveDrawingBuffer: true }); map.once("idle", () => { try { end(map.getCanvas().toDataURL("image/jpeg", .9)) } catch { end(null) } }) } catch { end(null) }
  });
}
/* Track in Web Mercator, drawn as one SVG. */
async function chart(p, events) {
  if (p.length < 2) return none("No positions are stored for the last 7 days, so there is no track to draw.");
  const W = 740, H = 370, X = o => (o + 180) / 360, Y = a => .5 - Math.log(Math.tan(Math.PI / 4 + Math.max(-85, Math.min(85, a)) * Math.PI / 360)) / (2 * Math.PI);
  let lo = p.map(a => a[2]); if (Math.max(...lo) - Math.min(...lo) > 180) lo = lo.map(o => o < 0 ? o + 360 : o);
  const xs = lo.map(X), ys = p.map(a => Y(a[1])), x0 = Math.min(...xs), x1 = Math.max(...xs), y0 = Math.min(...ys), y1 = Math.max(...ys);
  const k = Math.min(W * .8 / Math.max(x1 - x0, 1e-5), H * .8 / Math.max(y1 - y0, 1e-5), 256 * 2 ** 11), cx = (x0 + x1) / 2, cy = (y0 + y1) / 2, sx = x => W / 2 + (x - cx) * k, sy = y => H / 2 + (y - cy) * k;
    const deg = W / k * 360, step = [30, 20, 10, 5, 2, 1, .5, .2, .1, .05, .02].find(s => deg / s >= 4) || .02, lab = (v, a, b) => `${+Math.abs(v).toFixed(2)}°${v < 0 ? b : a}`, lat = y => (Math.atan(Math.exp((.5 - y) * 2 * Math.PI)) * 2 - Math.PI / 2) * 180 / Math.PI;
  const w0 = (cx - W / 2 / k) * 360 - 180, a0 = lat(cy + H / 2 / k), a1 = lat(cy - H / 2 / k), base = await basemap([((cx * 360) % 360) - 180, lat(cy)], Math.log2(k / 512), W, H); let out = base ? `<image href="${base}" width="${W}" height="${H}"/>` : "";
  for (let o = Math.ceil(w0 / step) * step; o < w0 + deg; o += step) out += `<path d="M${sx(X(o)).toFixed(1)} 0V${H}"/><text x="${(sx(X(o)) + 3).toFixed(1)}" y="${H - 5}">${lab(((o + 540) % 360) - 180, "E", "W")}</text>`;
  for (let a = Math.ceil(a0 / step) * step; a < a1; a += step) out += `<path d="M0 ${sy(Y(a)).toFixed(1)}H${W}"/><text x="4" y="${(sy(Y(a)) - 3).toFixed(1)}">${lab(a, "N", "S")}</text>`;
  const segs = [[]]; p.forEach((a, i) => { if (i && a[0] - p[i - 1][0] > 7200) segs.push([]); segs.at(-1).push([sx(xs[i]), sy(ys[i])]) });
  const poly = (s, c) => `<polyline class="${c}" points="${s.map(q => q.map(v => v.toFixed(1)).join()).join(" ")}"/>`, gaps = segs.slice(1).map((s, i) => [segs[i].at(-1), s[0]]);
  const shift = o => X(o) + (X(o) < x0 - .5 ? 1 : 0), marks = events.map((e, i) => [sx(shift(e.lon)), sy(Y(e.lat)), i + 1]).filter(q => q[0] > 8 && q[0] < W - 8 && q[1] > 8 && q[1] < H - 8);
  const nm = [500, 200, 100, 50, 20, 10, 5, 2, 1].find(s => s / 60 / 360 / Math.cos(p[0][1] * Math.PI / 180) * k < 170) || 1, bar = nm / 60 / 360 / Math.cos(p[0][1] * Math.PI / 180) * k, end = segs.at(-1).at(-1), st = segs[0][0];
  return `<figure><svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Map of the track over the last 7 days"><style>path{stroke:#6d808f;stroke-width:.5;stroke-opacity:.5;fill:none}text{font:10px Plex,sans-serif;fill:#3d4d59;paint-order:stroke;stroke:#fff;stroke-width:2.5px}.a{fill:none;stroke:#fff;stroke-width:5;stroke-linejoin:round}.b{fill:none;stroke:#0b5c8f;stroke-width:2.2;stroke-linejoin:round}.g{fill:none;stroke:#b34a12;stroke-width:1.6;stroke-dasharray:5 4}.n{font-weight:600;fill:#fff;stroke:none;text-anchor:middle}</style><rect width="${W}" height="${H}" fill="#eef2f5"/>${out}
   ${segs.map(s => poly(s, "a")).join("")}${gaps.map(s => poly(s, "g")).join("")}${segs.map(s => poly(s, "b")).join("")}<circle cx="${st[0]}" cy="${st[1]}" r="4.500" fill="#fff" stroke="#0b5c8f" stroke-width="2"/><circle cx="${end[0]}" cy="${end[1]}" r="5.500" fill="#15202a" stroke="#fff" stroke-width="1.500"/>
   ${marks.map(q => `<circle cx="${q[0]}" cy="${q[1]}" r="7.500" fill="#b34a12" stroke="#fff"/><text class="n" x="${q[0]}" y="${q[1] + 3.5}">${q[2]}</text>`).join("")}<path d="M${W - 20 - bar} 18v5h${bar}v-5" style="stroke:#15202a;stroke-width:1.500;stroke-opacity:1"/><text x="${W - 20 - bar / 2}" y="15" text-anchor="middle">${nm} NM</text></svg>
   <figcaption>${num(p.length)} stored positions, ${utc(p[0][0])} to ${utc(p.at(-1)[0])}. Open circle: first position. Black dot: latest. Dashed: no reports for over two hours, path unknown.${marks.length ? " Numbers match the events below." : ""}${base ? " Base map © OpenStreetMap contributors, © CARTO." : " The base map could not be loaded."}</figcaption></figure>`;
}

function network(l) {
  if (!l) return none(NOANSWER); const by = Object.fromEntries((l.nodes || []).map(n => [n.id, n])), ok = n => n && (n.kind !== "person" || (n.topics || []).some(t => /sanction/.test(t))), all = (l.edges || []).filter(x => by[x.a] && by[x.b]), e = all.filter(x => ok(by[x.a]) && ok(by[x.b]));       // private people, such as captains, are left out of a printed file
  const who = n => `${esc(n.name || n.id)}${n.country ? ` (${esc(n.country)})` : ""}${(n.topics || []).some(t => /sanction/.test(t)) ? ", <b>sanctioned</b>" : ""} ${src(n.url)}`;
  return (l.exposure ? `<p><b>Tie to a sanctioned party.</b> ${esc(l.exposure.reason)} ${src(l.exposure.url)}</p>` : "") + (e.length ? table(["Party", "Relation", "To", "Period", "Source"], e.slice(0, 25).map(x => [who(by[x.a]), esc(x.role || x.kind), who(by[x.b]), esc(x.start && x.end ? (x.start === x.end ? x.start : `${x.start} to ${x.end}`) : x.start ? `Since ${x.start}` : x.end ? `Until ${x.end}` : "Not stated"), esc(x.source_name || x.source || "")])) + (e.length > 25 || l.truncated ? none(`The network is larger than shown here.`) : "") : none("No ownership or management record was found. That is not proof that no tie exists.")) + (all.length > e.length ? none(`Links to private people who are not sanctioned are left out (${all.length - e.length}).`) : "");
}
const fact = f => { const u = f.unit ? " " + f.unit : "", r = f.low != null && f.high != null && f.low !== f.high ? `${num(f.low)} to ${num(f.high)}${u}` : f.value == null || f.value === "" ? "Unknown" : (typeof f.value === "number" ? num(f.value) : f.value) + u; return [esc(f.label), esc(r), `${cap(esc(f.basis))}${f.confidence && f.basis !== "unknown" ? `, ${esc(f.confidence)} confidence` : ""}`, esc(f.why)] };
function voyage(y) {
  if (!y) return none(NOANSWER); const d = y.destination;
  return (y.facts?.length ? table(["Item", "Value", "Basis", "Why"], y.facts.map(fact)) : none("No estimate could be made from the data held.")) + (d ? `<h3>Reported destination</h3>${kv([["Broadcast text", esc(d.raw)], ["Read as", esc(d.port)], ["Distance", d.distance_nm == null ? "" : `${num(Math.round(d.distance_nm))} NM`], ["Arrival, reported by crew", d.eta_reported ? esc(typeof d.eta_reported === "number" ? utc(d.eta_reported) : d.eta_reported) : ""], ["Arrival, our estimate", typeof d.eta_estimated === "number" ? utc(d.eta_estimated) : ""], ["Note", esc(d.note)]])}` : "") +
    (y.calls?.length ? `<h3>Port calls and stops</h3>${table(["Port", "Arrived", "Left", "Draught in and out", "Cargo action"], [...y.calls].sort((p, q) => (q.arrived || 0) - (p.arrived || 0)).slice(0, 15).map(c => [esc(c.port), utc(c.arrived), c.left ? utc(c.left) : "Still there or not seen", c.draught_in == null && c.draught_out == null ? "Not known" : `${c.draught_in ?? "?"} m to ${c.draught_out ?? "?"} m`, cap(esc(c.action || "unknown"))]))}` : "");
}
/* The picture itself, 3 km across, fetched by the browser straight from its public host. */
function image(x) {
  const at = x.extra?.expected || [x.lat, x.lon]; if (at[0] == null || !/^S[12][A-Z0-9_]+$/.test(x.scene || "")) return ""; const d = .0135, w = d / Math.cos(at[0] * Math.PI / 180), radar = x.sensor === "radar", box = [at[1] - w, at[0] - d, at[1] + w, at[0] + d].map(v => v.toFixed(5)).join();
  return `https://planetarycomputer.microsoft.com/api/data/v1/item/bbox/${box}/600x600.png?collection=${radar ? "sentinel-1-grd" : "sentinel-2-l2a"}&item=${x.scene}&` + (radar ? `assets=${/_1S[DS]H_/.test(x.scene) ? "hh" : "vv"}&rescale=0,600` : "assets=visual&asset_bidx=visual%7C1,2,3");
}
function satellite(s, a) {
  const c = Array.isArray(s) ? s : s?.checks || [], ev = a.evidence.filter(e => e.kind === "satellite"); if (!s && !ev.length) return none(NOANSWER);
  if (!c.length && !ev.length) return none("No satellite image has been checked for this ship in the last 14 days.");
  const pic = c.filter(x => x.result !== "cloud" && image(x)).slice(0, 4);
  return (c.length ? table(["Time", "Sensor", "Result", "Distance", "Length seen", "Note"], c.slice(0, 20).map(x => [utc(x.ts), cap(esc(x.sensor)), `<b>${cap(esc(x.result))}</b>`, x.distance_m == null ? "" : `${num(Math.round(x.distance_m))} m`, x.length_m == null ? "" : `${Math.round(x.length_m)} m`, esc(x.note)])) : "") +
    (pic.length ? `<h3>Pictures</h3><div class="shots">${pic.map(x => `<figure><img src="${esc(image(x))}" alt="${x.sensor === "radar" ? "Radar" : "Optical"} satellite image at the reported position"><figcaption>${x.sensor === "radar" ? "Sentinel-1 radar" : "Sentinel-2 optical"}, ${utc(x.ts)}. 3 km across, centred on the ${x.extra?.expected ? "expected position" : "object found"}. Result: ${esc(x.result)}.</figcaption></figure>`).join("")}</div>` : "") + `<p class="sub sm">Contains modified Copernicus Sentinel data ${new Date().getFullYear()}, processed by ESA. Images from Microsoft Planetary Computer.</p>`;
}

async function render(a, v, t, l, y, s) {
  const p = t?.points || [], ev = a.timeline.slice(0, 20), at = ev.filter(e => e.lat != null).slice(0, 12), li = v.listing, name = v.name || "Unnamed vessel", no = e => { const i = at.indexOf(e); return i < 0 ? "" : i + 1 };
  document.title = `Vessel report ${name} ${m} ${new Date(a.generated * 1000).toISOString().slice(0, 10)}`; let n = 0; const h2 = x => `<h2>${++n}. ${x}</h2>`;
  const shown = a.hypotheses.filter(h => h.key === "ordinary" || h.level !== "unsupported"), pt = r => r.length ? `<ul>${r.slice(0, 5).map(x => `<li>${esc(x.text)} ${refs(x.evidence)}</li>`).join("")}</ul>` : `<p class="sub sm">Nothing found.</p>`;
  $("#r").innerHTML = `<div class="handling"></div><div class="top"><b>Vessel intelligence report</b><span class="sub">${utc(a.generated)}</span></div>
  <h1>${esc(name)}</h1><p class="sub">MMSI ${v.mmsi}${v.imo ? `, IMO ${v.imo}` : ", no IMO number broadcast"}. ${cap(esc(v.type))}, flag ${esc(flag(v.flag))}${v.length ? `, ${v.length} m` : ""}.</p>
  <section class="verdict l${LEVEL[a.level] || 1}"><p class="lv">${cap(esc(a.level))}, ${esc(a.confidence)} confidence</p><p class="hd">${esc(a.headline)}</p><p class="sub">${esc(a.confidence_why)}</p></section>
  <p class="lead">${esc(a.summary)}</p>
  ${h2("Key findings")}${a.findings.length ? table(["Weight", "Finding", "Evidence"], a.findings.map(f => [`<span class="w">${cap(esc(f.weight))}</span>`, esc(f.text), refs(f.evidence)]), "") : none("No finding of concern in the data held.")}
  ${a.actions.length ? `<h3>Recommended next steps</h3><ol>${a.actions.map(x => `<li>${esc(x)}</li>`).join("")}</ol>` : ""}
  ${h2("Explanations weighed")}<p class="sub">Each explanation was tested against the same facts. Strength needs both weight and more than one independent kind of source.</p>${shown.map(h => `<section class="hy"><header><span>${esc(h.title)}</span><span>${cap(esc(h.level))}</span></header><p>${esc(h.explanation)}</p><div class="two"><div><h4>For</h4>${pt(h.points_for)}</div><div><h4>Against</h4>${pt(h.points_against)}</div></div></section>`).join("")}${a.hypotheses.length > shown.length ? `<p class="sub">Also considered, with too little to support them: ${a.hypotheses.filter(h => !shown.includes(h)).map(h => esc(h.title.toLowerCase().replace("gps", "GPS"))).join(", ")}.</p>` : ""}
  ${a.benign.length ? `<h3>Observations set aside as ordinary or not verifiable</h3><ul>${a.benign.map(b => `<li>${esc(b.text)} ${refs(b.evidence)}</li>`).join("")}</ul>` : ""}
  ${h2("Movements, last 7 days")}${t ? await chart(p, at) : none(NOANSWER)}${ev.length ? `<h3>Events</h3>${table(["No.", "Time", "Event", "Evidence"], ev.map(e => [no(e), `<span class="nw">${utc(e.ts)}</span>`, esc(e.text), refs([e.evidence])]))}` : none("No dated events are recorded.")}
  ${h2("Identity and records")}${kv([["Name", esc(name)], ["Call sign", esc(v.callsign)], ["Flag", esc(flag(v.flag))], ["IMO number", v.imo ? `${v.imo}${v.imo_valid ? "" : " (fails its check digit)"}` : "Not broadcast"], ["Built", v.built], ["Length and beam", v.length ? `${v.length} m and ${v.beam || "?"} m` : ""], ["Draught, reported", v.draught ? `${v.draught} m` : ""], ["Last heard", utc(v.ts)], ["Last position", v.lat == null ? "" : `${v.lat.toFixed(4)}, ${v.lon.toFixed(4)}`], ["Speed and status", [v.sog == null ? "" : `${v.sog} kn`, esc(v.nav || "")].filter(Boolean).join(", ")], ["Nearest port", v.port ? `${esc(v.port[0])}, ${v.port[1]} NM` : ""]])}
  ${li ? `<h3>Sanctions and watch lists</h3>${kv([["Listed name", esc(li.name)], ["Matched on", { imo: "IMO number, firm", "mmsi+name": "MMSI and name", "imo?": "IMO number, but the ship does not look like the listed one", mmsi: "MMSI only, unconfirmed" }[li.match]], ["Other names on the lists", esc((li.aliases || "").split(";").slice(0, 12).join(", "))]])}${table(["Reference", "Entry", "Record"], a.evidence.filter(e => e.kind === "listing").map(e => [`<span class="ref">${esc(short(e.id))}</span>`, esc(e.text), src(e.url, "open")]))}` : none(v.imo_valid ? "No sanctions or watch list record matches this ship." : "The ship broadcasts no valid IMO number, so the lists could not be searched properly. No match by MMSI was found.")}
  ${v.identity.length ? `<h3>Broadcast identity changes</h3>${table(["Time", "Field", "From", "To"], v.identity.slice(0, 15).map(i => [utc(i.ts), i.field === "imo" ? "IMO" : cap(esc(i.field)), esc(i.old), esc(i.new)]))}` : ""}
  ${h2("Ownership and network")}${li?.match === "imo?" ? none("Not shown. The ownership records found belong to the ship whose IMO number this one sends, and that is most likely another ship.") : network(l)}${h2("Voyage and cargo")}${voyage(y)}${h2("Satellite evidence")}${satellite(s, a)}
  ${h2("What could not be checked")}<ul>${a.gaps.map(g => `<li>${esc(g)}</li>`).join("")}</ul>
  ${v.notes.length ? h2("Analyst notes") + table(["Time", "Analyst", "Note"], v.notes.map(x => [utc(x.ts), esc(x.user), esc(x.body)])) : ""}
  ${h2("Evidence register")}${table(["Reference", "Time", "What it says", "Source", "Basis"], a.evidence.map(e => [`<span class="ref" id="ev-${esc(e.id)}">${esc(short(e.id))}</span>`, e.ts ? `<span class="nw">${utc(e.ts).replace(" ", "<br>")}</span>` : "Standing record", `${esc(e.text)} ${src(e.url)}`, esc(e.source), `<span class="nw">${cap(esc(e.basis))}</span>`]))}
  ${h2("Method, sources and limits")}<p>The assessment is made by fixed, documented rules, not by a language model: the same facts always give the same result. Weights are analyst judgement, not probabilities, so no percentage is given. Reported means the ship or an authority said so. Estimated means calculated, with a range. Inferred means concluded from other facts.</p>
  <p>Positions come from shore receivers: Open Waters AIS, AISHub contributors, volunteer receivers (ODbL), Fintraffic / digitraffic.fi (CC BY 4.0), BarentsWatch and the Norwegian Coastal Administration (NLOD). Silence can be a reception limit. Listings: OpenSanctions. Weather: Open-Meteo. Satellite: Copernicus Sentinel.</p>
  <p>This report is a lead for human review. It is not proof of wrongdoing by any ship, company or person, and it is not for navigation.</p>`;
}

/* Handling line and page numbers live in the page margins, so they repeat on every sheet. */
const sheet = document.head.appendChild(document.createElement("style"));
function page() {
  const own = $("#mark").value === "own"; $("#own").hidden = !own; const line = own ? $("#text").value.trim() : $("#mark").value, q = JSON.stringify(line).replace(/</g, "\\3c "), foot = JSON.stringify(document.title).replace(/</g, "\\3c "), f = "font:8pt Plex,sans-serif;color:#465663";
  sheet.textContent = `@page{size:${$("#paper").value};margin:19mm 17mm 18mm;@top-center{content:${q};font:600 9pt Plex,sans-serif;color:#15202a}@bottom-left{content:${foot};${f}}@bottom-right{content:"Page " counter(page) " of " counter(pages);${f};white-space:nowrap}}`;
  const h = $(".handling"); if (h) h.textContent = line; try { localStorage.report = JSON.stringify([$("#mark").value, $("#text").value, $("#paper").value]) } catch { }
}
try { const s = JSON.parse(localStorage.report); $("#mark").value = s[0]; $("#text").value = s[1]; $("#paper").value = s[2] } catch { if (/-(US|CA)$/.test(navigator.language)) $("#paper").value = "letter" }
$("#bar").oninput = page; $("#bar").onsubmit = e => { e.preventDefault(); print() };
try {
  if (!m) throw Error("Open the report from a vessel file.");
  const [a, v, t, l, y, s] = await Promise.all([get(`/assess/${m}`), get(`/vessels/${m}`), maybe(`/vessels/${m}/track?hours=168`), maybe(`/links/${m}?depth=1`), maybe(`/voyage/${m}`), maybe(`/space/${m}`)]);
  await render(a, v, t, l, y, s); $("#bar").hidden = false; page(); document.body.dataset.ready = "1";
} catch (e) { $("#r").textContent = e.message }
