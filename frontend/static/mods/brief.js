/* Assessment: what we think of this ship, how sure we are, and the evidence behind every sentence. See tabs.js for ctx. */
export const title = "Assessment";
const cap = s => s ? s[0].toUpperCase() + s.slice(1) : "";
const LEVEL = { routine: 1, notable: 2, suspicious: 3, critical: 4 }, STRENGTH = { unsupported: 0, weak: 1, moderate: 2, strong: 3 };
const SAY = { routine: "Nothing stands out", notable: "Worth knowing about", suspicious: "Needs a closer look", critical: "Needs attention now" };
const KIND = { listing: "List", ownership: "Owner", dark: "Gap", sts: "Meeting", jump: "Jump", cable: "Cable", loiter: "Wait", draught: "Cargo", absent: "Satellite", satellite: "Satellite", identity: "Identity", port: "Port", news: "News", distress: "Distress", listed: "Seen", zone: "Zone", watch: "Seen", deviation: "Route", exposure: "Owner" };
let ctx0, writing;

const chips = (ids, ctx) => (ids || []).slice(0, 8).map(i => `<button class="ev" data-ev="${ctx.esc(i)}" aria-expanded="false">${ctx.esc(i.length > 16 ? i.slice(0, 14) + "…" : i)}</button>`).join("");
const say = (x, ctx) => `<p>${ctx.esc(x.text)}</p><div class="evs">${chips(x.evidence, ctx)}</div>`;
const side = (rows, ctx, none) => rows.length ? `<ul>${rows.slice(0, 5).map(x => `<li>${say(x, ctx)}</li>`).join("")}</ul>` : `<p class="none">${none}</p>`;
const meter = s => `<span class="str" data-n="${STRENGTH[s]}"><i></i><i></i><i></i><b>${cap(s)}</b></span>`;

function source(e, ctx) {
  const url = /^https?:\/\//i.test(e.url || "") ? `<a href="${ctx.esc(e.url)}" target="_blank" rel="noopener noreferrer">Open the source</a>` : "", map = e.lat != null ? `<button data-go="${ctx.esc(e.id)}">Show on map</button>` : "";
  return `<div class="cite"><div class="hd"><b>${ctx.esc(e.id)}</b><span class="tag ${ctx.esc(e.basis)}">${cap(ctx.esc(e.basis))}</span></div><p>${ctx.esc(e.text)}</p><p class="by">${ctx.esc(e.source)}${e.ts ? `, ${ctx.utc(e.ts)}` : ""}</p>${url || map ? `<div class="btn-row">${map}${url}</div>` : ""}</div>`;
}
/* Headings, bullets, bold and evidence ids: all the written brief may use. */
export function prose(t, ctx) {
  const inl = s => ctx.esc(s).replace(/\*\*(.+?)\*\*/g, "<b>$1</b>").replace(/\[((?:[A-Z]{2,5}-[\w.:-]+)(?:,\s*[A-Z]{2,5}-[\w.:-]+)*)\]/g, (_, ids) => chips(ids.split(/,\s*/), { esc: x => x }));
  let list = 0; return t.split("\n").map(l => { const m = l.match(/^\s*(?:[-*]|\d+\.)\s+(.*)/), pre = m ? (list ? "" : (list = 1, "<ul>")) : list ? (list = 0, "</ul>") : ""; return pre + (m ? `<li>${inl(m[1])}</li>` : /^#+\s/.test(l) ? `<h4>${inl(l.replace(/^#+\s+/, ""))}</h4>` : l.trim() ? `<p>${inl(l)}</p>` : "") }).join("") + (list ? "</ul>" : "");
}

export function init(ctx) {
  ctx0 = ctx; if (!ctx.map) return; ctx.map.addSource("brief-at", { type: "geojson", data: ctx.fc([]) });
  ctx.map.addLayer({ id: "brief-at", type: "circle", source: "brief-at", paint: { "circle-radius": 13, "circle-color": "#9fd0ee", "circle-opacity": .16, "circle-stroke-color": "#9fd0ee", "circle-stroke-width": 2 } });
}
export function cleanup() { writing?.abort(); ctx0?.map?.getSource("brief-at")?.setData(ctx0.fc([])) }
function go(e, ctx) {
  if (e?.lat == null || !ctx.map) return; ctx.map.getSource("brief-at")?.setData(ctx.fc([ctx.feat(1, e.lon, e.lat, {})]));
  const at = { center: [e.lon, e.lat], zoom: Math.max(ctx.map.getZoom(), 8.5) }; matchMedia("(prefers-reduced-motion:reduce)").matches ? ctx.map.jumpTo(at) : ctx.map.flyTo({ ...at, duration: 900 });
}

async function write(box, m, ctx) {
  writing?.abort(); const stop = writing = new AbortController(); ctx.signal.addEventListener("abort", () => stop.abort(), { once: true });
  const out = t => { box.innerHTML = t }; box.hidden = false; box.setAttribute("aria-busy", "true"); out(`<p class="none">Writing the brief from the evidence below</p>`); let text = "", err = "", done = false;
  const draw = () => out(`<div class="hd"><h3>Written brief</h3><span class="tag inferred">Written by AI</span></div><div class="prose">${prose(text, ctx)}</div>${err ? `<p class="bad" role="alert">${ctx.esc(err)}</p>` : ""}${done ? `<div class="btn-row"><button data-copy>Copy text</button></div>` : ""}<p class="by">Uses only the assessment on this page. Check the evidence before you rely on it.</p>`);
  try {
    const r = await ctx.api(`/assess/${m}/narrative`, { method: "POST", json: {}, raw: true, signal: stop.signal }), rd = r.body.pipeThrough(new TextDecoderStream()).getReader(); let buf = "";
    for (;;) { const { value, done: end } = await rd.read(); if (end) break; buf += value; const parts = buf.split("\n\n"); buf = parts.pop(); for (const p of parts) { const d = JSON.parse(p.slice(6)); if (d.text) text += d.text; if (d.error) err = d.error; if (d.done) done = true } if (stop.signal.aborted) return; draw() }
    if (!done && !err) err = "The connection dropped before the brief was finished.";
  } catch (e) { if (stop.signal.aborted) return; err = e.message }
  box.removeAttribute("aria-busy"); draw(); box._text = text;
}

export async function render(el, v, ctx) {
  const a = await ctx.api(`/assess/${v.mmsi}`); if (ctx.signal.aborted) return;
  const { esc, utc } = ctx, ev = Object.fromEntries(a.evidence.map(e => [e.id, e])), n = LEVEL[a.level] || 1;
  const hyps = a.hypotheses.filter(h => h.key === "ordinary" || h.level !== "unsupported"), minor = a.hypotheses.filter(h => !hyps.includes(h));
  const hyp = (h, open) => `<details ${open ? "open" : ""}><summary><span>${esc(h.title)}</span>${meter(h.level)}</summary><p class="why">${esc(h.explanation)}</p><div class="sides"><section><h5>For</h5>${side(h.points_for, ctx, "Nothing found")}</section><section><h5>Against</h5>${side(h.points_against, ctx, "Nothing found")}</section></div></details>`;
  const list = (h, rows, cls = "") => rows.length ? `<h3>${h}</h3><ul class="plain ${cls}">${rows.map(x => `<li>${typeof x === "string" ? esc(x) : say(x, ctx)}</li>`).join("")}</ul>` : "";
  el.innerHTML = `<section class="verdict l${n}"><p class="lvl"><b>${cap(esc(a.level))}</b><span>${SAY[a.level] || ""}</span></p><h2>${esc(a.headline)}</h2>
    <p class="conf"><b>${cap(esc(a.confidence))} confidence.</b> ${esc(a.confidence_why)}</p></section>
   <p class="sum">${esc(a.summary)}</p>
   <div class="btn-row">${ctx.can(1) ? `<button data-write>Write a brief</button>` : ""}<button data-report>Open report</button></div><section class="written" hidden aria-live="off"></section>
   ${a.findings.length ? `<h3>Key findings</h3><ol class="finds">${a.findings.map(f => `<li class="w-${esc(f.weight)}"><span class="wt">${cap(esc(f.weight))}</span><div>${say(f, ctx)}</div></li>`).join("")}</ol>` : ""}
   <h3>Explanations weighed</h3><div class="hyps">${hyps.map((h, i) => hyp(h, i === 0)).join("")}</div>${minor.length ? `<p class="none">Also considered, with too little to support them: ${minor.map(h => esc(h.title.toLowerCase().replace("gps", "GPS"))).join(", ")}.</p>` : ""}
   ${a.timeline.length ? `<h3>Timeline</h3><ol class="time">${a.timeline.map((t, i) => `<li ${i > 7 ? "hidden" : ""}><button data-go="${esc(t.evidence)}" ${t.lat == null ? "disabled" : ""}><time>${utc(t.ts).slice(5)}</time><span class="k">${KIND[t.kind] || cap(esc(t.kind))}</span><span class="t">${esc(t.text)}</span></button></li>`).join("")}</ol>${a.timeline.length > 8 ? `<button class="link" data-more>Show all ${a.timeline.length} events</button>` : ""}` : ""}
   ${list("Set aside: ordinary or not verifiable", a.benign)}${list("What to do next", a.actions, "todo")}${list("What we could not check", a.gaps, "blind")}
   <p class="by">Assessed ${utc(a.generated)} by fixed rules, not by AI. A lead, not proof.</p>`;
  el.onclick = async e => {
    const b = e.target.closest("button"); if (!b) return; const d = b.dataset;
    if (d.ev) { const host = b.parentElement, was = b.getAttribute("aria-expanded") === "true"; host.querySelectorAll(".ev").forEach(x => x.setAttribute("aria-expanded", "false")); let s = host.nextElementSibling; if (s?.classList.contains("cite")) s.remove(); if (!was) { b.setAttribute("aria-expanded", "true"); host.insertAdjacentHTML("afterend", source(ev[d.ev] || { id: d.ev, basis: "unknown", text: "This reference is not in the assessment. Treat the sentence it supports as unverified.", source: "No record" }, ctx)) } }
    else if (d.go) go(ev[d.go], ctx); else if ("more" in d) { el.querySelectorAll(".time li[hidden]").forEach(x => x.hidden = false); b.remove() }
    else if ("report" in d) window.open(`/report?mmsi=${v.mmsi}`, "_blank", "noopener");
    else if ("copy" in d) { try { await navigator.clipboard.writeText(el.querySelector(".written")._text); ctx.toast("Brief copied") } catch { ctx.toast("Copying is blocked by the browser. Select the text instead.") } }
    else if ("write" in d) { b.disabled = true; await write(el.querySelector(".written"), v.mmsi, ctx); if (!ctx.signal.aborted) { b.disabled = false; b.textContent = "Write it again" } }
  };
}
