/* Voyage and cargo: where the ship is going, how deep it floats, what that says about its cargo, and where it has stopped. See tabs.js for ctx. */
export const title = "Voyage and cargo";
const cap = s => s ? s[0].toUpperCase() + s.slice(1) : "", H = 3600, D = 86400;
const STOP = { berth: "In port", anchorage: "At anchor", offshore: "Stopped at sea", meeting: "Beside another ship" };
const ACTION = { loaded: "Took on cargo", unloaded: "Put off cargo" };
const day = t => new Date(t * 1000).toLocaleDateString("en-GB", { day: "numeric", month: "short", timeZone: "UTC" });
const span = s => s >= 2 * D ? `${Math.round(s / D)} days` : `${Math.max(1, Math.round(s / H))} h`;
let ctx0;

/* ---------------------------------------------------------------- destination */
function going(d, ctx) {
  const { esc, num, utc } = ctx;
  if (!d) return `<h3>Destination</h3><p class="none">The crew has not entered a destination, or it has not been received.</p>`;
  const tag = `<span class="tag ${d.port ? "inferred" : "unknown"}">${d.port ? `Read with ${esc(d.confidence)} confidence` : "Not readable"}</span>`, now = Date.now() / 1000;
  const head = `<div class="to"><b>${esc(d.port || (d.kind === "orders" ? "Waiting for orders" : "Unknown"))}</b>${tag}</div><p class="sub">The crew typed <code>${esc(d.raw)}</code></p>`;
  if (!d.port) return `<h3>Destination</h3><div class="card">${head}${d.note ? `<p class="note2">${esc(d.note)}.</p>` : ""}</div>`;
  if (d.arrived) return `<h3>Destination</h3><div class="card">${head}<p class="note2">${esc(d.note)}.</p></div>`;
  const pct = d.progress == null ? null : Math.round(d.progress * 100), late = d.eta_reported && d.eta_estimated && !d.eta_stale ? d.eta_estimated - d.eta_reported : null;
  const gap = late == null ? "" : d.eta_reported >= d.eta_low - H && d.eta_reported <= d.eta_high + H ? "The two agree." : late > 0 ? `At this rate it arrives about ${span(late)} later than the crew says.` : `At this rate it arrives about ${span(-late)} earlier than the crew says. Ships often plan slack or wait for a berth.`;
  return `<h3>Destination</h3><div class="card">${head}${pct == null ? "" : `<div class="prog" role="img" aria-label="${pct}% of the way from ${esc(d.from)}"><i data-w="${pct}"></i></div><div class="ends"><span>${esc(d.from)}</span><span>${pct}% of the way</span></div>`}
   <dl class="kv"><dt>To go</dt><dd>${num(d.distance_nm)} NM${d.basis === "sea" ? " by sea" : " in a straight line"}${d.via?.length ? `, through ${esc(d.via.join(" and "))}` : ""}</dd>
   <dt>Crew's arrival</dt><dd>${d.eta_reported ? `${utc(d.eta_reported)}${d.eta_reported < now ? `, <span class="old">already past</span>` : ""}` : "Not given"}</dd>
   <dt>Our estimate</dt><dd>${d.eta_estimated ? `${utc(d.eta_estimated)}<br><span class="dim">between ${utc(d.eta_low)} and ${utc(d.eta_high)}</span>` : "Not worked out"}</dd></dl>
   ${gap ? `<p class="note2">${gap}</p>` : ""}<details><summary>How this was worked out</summary><p>${esc(d.note)}.${d.basis === "sea" ? " It ignores traffic lanes, depth, ice and canal queues, and is not a passage plan." : ""}</p></details>
   ${d.path?.length ? `<div class="btn-row"><button data-route>Show the way on the map</button></div>` : ""}</div>`;
}

/* ---------------------------------------------------------------- the ship, drawn to scale */
const LOAD = { laden: "Laden", part: "Part laden", ballast: "In ballast", light: "Lightly loaded" };
function ship(s, ctx) {
  if (!s?.length || !s.beam) return "";
  const { num } = ctx, full = s.design[1], deep = Math.max(full * 1.38, (s.draught || 0) * 1.12), W = 340, k = 316 / s.length, x0 = 12, top = 34, keel = top + deep * k, y = m => keel - m * k;
  const L = s.length * k, w = s.draught ? y(s.draught) : null, bow = Math.min(26, L * .07), hull = `M${x0} ${top}L${x0 + 3} ${keel - 2}Q${x0 + 4} ${keel} ${x0 + 9} ${keel}L${x0 + L - bow} ${keel}Q${x0 + L - bow * .45} ${keel} ${x0 + L - bow * .5} ${(keel + top) / 2}L${x0 + L} ${top}Z`;
  const house = s.kind === "vehicle" ? `<rect x="${x0 + 4}" y="${top - 13}" width="${L - 20}" height="13"/>` : `<path d="M${x0 + 8} ${top}v-19h${Math.max(9, L * .055)}v19z"/><path d="M${x0 + 12 + L * .055} ${top}v-13h5v13z"/>`;
  const from = x0 + 30 + L * .06, to = x0 + L - bow - 6, n = Math.max(3, Math.min(9, Math.round(s.length / 35))), cell = (to - from) / n;
  const deck = Array.from({ length: n }, (_, i) => { const a = from + i * cell; return s.kind === "container" ? `<path d="M${a} ${top}v-10h${cell - 2}v10zM${a} ${top - 5}h${cell - 2}"/>` : s.kind === "gas" ? `<path d="M${a} ${top}a${(cell - 3) / 2} 8 0 0 1 ${cell - 3} 0"/>` : s.kind === "tanker" ? `<path d="M${a} ${top - 3}h${cell}M${a + cell / 2} ${top}v-5"/>` : s.kind === "vehicle" ? "" : `<rect x="${a}" y="${top - 4}" width="${cell - 4}" height="4"/>` }).join("");
  /* cross-section, at a scale of its own */
  const cy = keel + 34, q = Math.min(118 / s.beam, 92 / deep), bw = s.beam * q, bd = deep * q, cx = 14, base = cy + bd, z = m => base - m * q, lines = [[s.design[1], "Full"], ...(s.ballast ? [[s.ballast, s.kind === "container" || s.kind === "vehicle" ? "Light" : "Empty"]] : [])];
  const lab = [...lines.map(([m, t]) => ({ y: z(m), t: `${t}, about ${num(+m.toFixed(1))} m`, c: "mark" })), ...(s.draught ? [{ y: z(s.draught), t: `Now ${num(s.draught)} m`, c: "nowt" }] : [])].sort((a, b) => a.y - b.y);
  for (let i = 1; i < lab.length; i++) lab[i].ly = Math.max(lab[i].y, (lab[i - 1].ly ?? lab[i - 1].y) + 15);
  const alt = `Drawing of the ship: ${num(s.length)} m long, ${num(s.beam)} m wide${s.draught ? `, floating ${num(s.draught)} m deep` : ""}. Full draught is about ${num(s.design[1])} m.`;
  return `<h3>How deep it floats</h3><div class="card draw"><svg viewBox="0 0 ${W} ${base + 14}" role="img" aria-label="${alt}">
   <defs><clipPath id="vy-h"><path d="${hull}"/></clipPath><clipPath id="vy-c"><path d="M${cx} ${cy}v${bd - 8}q0 8 8 8h${bw - 16}q8 0 8-8v-${bd - 8}z"/></clipPath></defs>
   <text x="${x0}" y="11">${num(s.length)} m long, side view to scale</text><g class="sup">${house}${deck}</g><path class="hull" d="${hull}"/>
   ${w == null ? "" : `<rect class="wet" clip-path="url(#vy-h)" x="0" y="${w}" width="${W}" height="${keel - w}"/><path class="sea" d="M0 ${w}H${W}"/>`}
   <text x="${cx}" y="${cy - 7}">${num(s.beam)} m wide, cut across the middle</text><path class="hull" d="M${cx} ${cy}v${bd - 8}q0 8 8 8h${bw - 16}q8 0 8-8v-${bd - 8}z"/>
   ${s.draught ? `<rect class="wet" clip-path="url(#vy-c)" x="${cx}" y="${z(s.draught)}" width="${bw}" height="${s.draught * q}"/>` : ""}
   ${lines.map(([m]) => `<path class="lim" d="M${cx} ${z(m)}h${bw + 10}"/>`).join("")}${s.draught ? `<path class="sea" d="M${cx - 8} ${z(s.draught)}h${bw + 18}"/>` : ""}
   ${lab.map(l => `<path class="lead" d="M${cx + bw + 10} ${l.y}L${cx + bw + 20} ${l.ly ?? l.y}"/><text class="${l.c}" x="${cx + bw + 24}" y="${(l.ly ?? l.y) + 4}">${l.t}</text>`).join("")}</svg>
   <p class="sub">${s.draught ? `${LOAD[s.state] ? `<b>${LOAD[s.state]}.</b> ` : ""}Depth as typed by the crew. ` : "The crew has not entered a draught. "}The full and empty marks are estimates for a ship of this size. Height above water and deck details are only illustrative.</p></div>`;
}

/* ---------------------------------------------------------------- facts */
function fact(f, ctx) {
  const { esc, num } = ctx, band = f.low != null && f.high != null, max = Math.max(f.scale || 0, (f.high || 0) * 1.05) || 1, p = x => Math.min(100, Math.max(0, x / max * 100)).toFixed(1);
  const val = band ? f.low === f.high ? num(f.low) : `${num(f.low)} to ${num(f.high)}` : typeof f.value === "number" ? num(f.value) : esc(f.value ?? "Unknown");
  const opt = (f.options || []).filter(o => o.likelihood);
  return `<div class="fact"><div class="fl"><span>${esc(f.label)}</span><span class="tag ${esc(f.basis)}">${cap(esc(f.basis))}</span></div><div class="fv ${f.basis === "unknown" ? "un" : ""}">${val}${band && f.unit ? ` <small>${esc(f.unit)}</small>` : ""}</div>
   ${band ? `<div class="rng" role="img" aria-label="${esc(f.label)}: ${val} ${esc(f.unit)}${typeof f.value === "number" ? `, most likely ${num(f.value)}` : ""}"><i data-l="${p(f.low)}" data-w="${Math.max(1.5, p(f.high) - p(f.low))}"></i>${typeof f.value === "number" && f.value >= f.low && f.value <= f.high && f.high > f.low ? `<b data-l="${p(f.value)}"></b>` : ""}</div><div class="ends"><span>0</span><span>${num(Math.round(max))}</span></div>` : ""}
   ${opt.length > 1 ? `<ol class="opts">${opt.map(o => `<li><span>${esc(o.label)}</span><em>${cap(esc(o.likelihood))}</em></li>`).join("")}</ol>` : ""}
   <details><summary>Why</summary><p>${esc(f.why)}${f.basis === "unknown" || f.basis === "reported" ? "" : ` Confidence: ${esc(f.confidence)}.`}</p>${opt.length ? `<ul>${opt.map(o => `<li>${esc(o.label)}: ${esc(o.why)}.</li>`).join("")}</ul>` : ""}</details></div>`;
}

/* ---------------------------------------------------------------- timeline: draught as a line, stops as bars under it, one time axis */
function chart(d, ctx) {
  const { num, esc } = ctx, now = Date.now() / 1000, C = d.calls, Q = d.draughts; if (!C.length && Q.length < 2) return "";
  const t0 = Math.min(now - 3 * D, ...C.map(c => c.arrived), ...Q.map(q => q[0])), X = t => 34 + (t - t0) / (now - t0) * 298, rows = Q.length > 0, hi = Math.max(d.ship?.design?.[1] || 0, ...Q.map(q => q[1])) * 1.08 || 1, Y = m => 100 - m / hi * 86, by = rows ? 112 : 14, end = by + 16;
  const steps = Q.map((q, i) => { const e = Q[i + 1]?.[0] ?? now; return `${i ? "V" : `M${X(q[0]).toFixed(1)} `}${Y(q[1]).toFixed(1)}H${X(e).toFixed(1)}` }).join("");
  const ticks = [0, .5, 1].map(f => t0 + (now - t0) * f), grid = rows ? [0, hi > 12 ? 10 : 5].map(m => `<path class="ax" d="M34 ${Y(m)}H332"/><text x="28" y="${Y(m) + 4}" text-anchor="end">${m}</text>`).join("") : "";
  return `<div class="tl"><svg viewBox="0 0 340 ${end + 20}" role="img" aria-label="Stops${rows ? " and reported draught" : ""} from ${day(t0)} to today. The same data is listed below.">${rows ? `<text x="34" y="9">Reported draught, metres</text>` : ""}${grid}${rows ? `<path class="dr" d="${steps}"/>${Q.length === 1 ? `<circle cx="${X(Q[0][0])}" cy="${Y(Q[0][1])}" r="4"/>` : ""}` : ""}
   ${C.map((c, i) => { const a = X(c.arrived), b = Math.max(a + 3, X(c.left || now) - 1); return `<rect class="st ${esc(c.kind)}" data-c="${i}" x="${a}" y="${by}" width="${b - a}" height="12" rx="2"/>` }).join("")}<path class="ax" d="M34 ${end}H332"/>
   ${ticks.map((t, i) => `<text x="${X(t)}" y="${end + 14}" text-anchor="${["start", "middle", "end"][i]}">${i === 2 ? "Now" : day(t)}</text>`).join("")}<path class="cr" d="" /><rect class="hit" x="34" y="0" width="298" height="${end}"/></svg><div class="tip" hidden></div>
   <div class="key">${[...new Set(C.map(c => c.kind))].map(k => `<span><i class="${k}"></i>${STOP[k]}</span>`).join("")}</div></div>` + (rows && Q.length === 1 ? `<p class="none">The draught has not changed since we began recording it on ${day(d.since?.draughts || Q[0][0])}, so nothing is known yet about loading.</p>` : "");
  }
function hover(el, d, ctx) {
  const box = el.querySelector(".tl"); if (!box) return; const svg = box.querySelector("svg"), tip = box.querySelector(".tip"), cr = box.querySelector(".cr"), now = Date.now() / 1000, C = d.calls, Q = d.draughts;
  const t0 = Math.min(now - 3 * D, ...C.map(c => c.arrived), ...Q.map(q => q[0])), h = svg.viewBox.baseVal.height;
  const off = () => { tip.hidden = true; cr.setAttribute("d", "") };
  svg.onpointerleave = off; svg.onpointermove = e => {
    const r = svg.getBoundingClientRect(), x = (e.clientX - r.left) / r.width * 340; if (x < 34 || x > 332) return off();
    const t = t0 + (x - 34) / 298 * (now - t0), m = [...Q].reverse().find(q => q[0] <= t), c = C.find(c => c.arrived <= t && (c.left || now) >= t);
    cr.setAttribute("d", `M${x} 12V${h - 20}`); tip.hidden = false; tip.textContent = [ctx.utc(t), m && `${m[1]} m`, c && c.port].filter(Boolean).join(", ");
    const w = tip.offsetWidth / 2; tip.style.left = Math.min(r.width - w, Math.max(w, x / 340 * r.width)) + "px"; tip.style.top = "0px"
  };
}
function calls(d, ctx) {
  const { esc, utc } = ctx, C = d.calls;
  if (!C.length) return `<p class="none">${d.tracked ? "It has not stopped for 2 hours or more while in range of a receiver." : "No stops recorded."} Stops out of receiver range are missed${d.since?.calls ? `, and our records begin on ${day(d.since.calls)}` : ""}.</p>`;
  const li = (c, i) => `<li><button data-go="${i}"><i class="${esc(c.kind)}"></i><span><b>${esc(c.port)}</b><small>${utc(c.arrived)}${c.left ? ` to ${utc(c.left)}, ${span(c.left - c.arrived)}` : ", still there"}${c.draught_in ? `<br>Draught ${c.draught_in} m${c.draught_out ? ` in, ${c.draught_out} m out` : ""}` : ""}${ACTION[c.action] ? `. ${ACTION[c.action]}` : ""}</small></span></button>${c.other ? `<button class="link" data-open="${+c.other}">Open the other ship</button>` : ""}</li>`;
  return `<ul class="calls">${C.slice(0, 6).map(li).join("")}</ul>${C.length > 6 ? `<details><summary>${C.length - 6} earlier stops</summary><ul class="calls">${C.slice(6, 60).map((c, i) => li(c, i + 6)).join("")}</ul></details>` : ""}<p class="none">Read from its track. A stop out of receiver range is missed, and draught is typed by hand.</p>`;
}

/* ---------------------------------------------------------------- vessel file */
export async function render(el, v, ctx) {
  const d = await ctx.api(`/voyage/${v.mmsi}`); if (ctx.signal.aborted) return;
  const g = n => d.facts.filter(f => f.group === n), sec = n => g(n).length ? `<h3>${n}</h3>${g(n).map(f => fact(f, ctx)).join("")}` : "";
  el.innerHTML = going(d.destination, ctx) + ship(d.ship, ctx) + sec("Cargo") + `<h3>Stops and draught</h3>${chart(d, ctx)}${calls(d, ctx)}` + sec("Fuel") + sec("Crew") + sec("Ship");
  for (const i of el.querySelectorAll("[data-w],[data-l]")) { if (i.dataset.w) i.style.width = i.dataset.w + "%"; if (i.dataset.l) i.style.left = i.dataset.l + "%" }
  hover(el, d, ctx); draw(d, v, ctx);
  el.onclick = e => {
    const b = e.target.closest("button"); if (!b) return;
    if (b.dataset.open) return ctx.open(+b.dataset.open, true);
    if (b.dataset.go && ctx.map) { const c = d.calls[+b.dataset.go]; move(ctx, { center: [c.lon, c.lat], zoom: Math.max(ctx.map.getZoom(), 9) }) }
    if ("route" in b.dataset) { const xs = unwrap(d.destination.path), lo = xs.map(p => p[0]), la = xs.map(p => p[1]); ctx.map?.fitBounds([[Math.min(...lo), Math.min(...la)], [Math.max(...lo), Math.max(...la)]], { padding: { top: 70, bottom: 70, left: 60, right: matchMedia("(max-width:760px)").matches ? 60 : 440 }, duration: calm() ? 0 : 900, maxZoom: 9 }) }
  };
}

/* ---------------------------------------------------------------- map */
const calm = () => matchMedia("(prefers-reduced-motion:reduce)").matches;
const move = (ctx, to) => ctx.map && (calm() ? ctx.map.jumpTo(to) : ctx.map.flyTo({ ...to, duration: 900 }));
/* [lat, lon] pairs to map order, without a jump at the date line. */
const unwrap = path => { let last; return path.map(([la, lo]) => { if (last != null) lo += Math.round((last - lo) / 360) * 360; last = lo; return [lo, la] }) };
function draw(d, v, ctx) {
  const { map, fc, feat } = ctx, p = d.destination; if (!map?.getSource("voyage-route")) return;
  map.getSource("voyage-route").setData(fc(p?.path?.length > 1 ? [{ type: "Feature", properties: {}, geometry: { type: "LineString", coordinates: unwrap(p.path) } }] : []));
  const end = p?.path?.length > 1 && unwrap(p.path).at(-1);
  map.getSource("voyage-stops").setData(fc([...d.calls.map((c, i) => feat(i + 1, c.lon, c.lat, { kind: c.kind })), ...(end ? [feat(9999, ...end, { kind: "to" })] : [])]));
}
export function init(ctx) {
  ctx0 = ctx; const { map, fc } = ctx; if (map.getSource("voyage-route")) return;
  for (const s of ["voyage-route", "voyage-stops"]) map.addSource(s, { type: "geojson", data: fc([]) });
  map.addLayer({ id: "voyage-route", type: "line", source: "voyage-route", layout: { "line-cap": "round", "line-join": "round" }, paint: { "line-color": "#9fd0ee", "line-width": 1.6, "line-opacity": .75, "line-dasharray": [2, 2.5] } });
  map.addLayer({ id: "voyage-stops", type: "circle", source: "voyage-stops", paint: { "circle-radius": ["match", ["get", "kind"], "to", 7, 5], "circle-color": ["match", ["get", "kind"], "berth", "#9fd0ee", "#0a0f14"], "circle-stroke-color": ["match", ["get", "kind"], "meeting", "#f18a59", "#9fd0ee"], "circle-stroke-width": 2 } });
}
export function cleanup() { for (const s of ["voyage-route", "voyage-stops"]) ctx0?.map.getSource(s)?.setData(ctx0.fc([])) }
