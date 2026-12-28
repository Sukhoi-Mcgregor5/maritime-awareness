import { say } from "./core.js";
/* Hosts feature modules (mods/*.js): loads them on demand, gives each a private element and a context, and contains their failures.
   A module exports  title  and  async render(el, v, ctx);  optionally  init(ctx),  cleanup(),  async panel(el, ctx, arg)  (arg is also ctx.arg).
   mods/<name>.css is loaded with the module. ctx.signal fires when the vessel file closes or another ship opens; panes stay alive while you switch tabs. */
export const TABS = [["brief", "Assessment"], ["voyage", "Voyage and cargo"], ["links", "Network"], ["space", "Satellite"], ["signals", "News"], ["details", "Details"]];
const ready = {}, tries = {}, live = new Set();
export const skeleton = (n = 5) => `<div class="skel" role="status" aria-label="Loading">${"<i class=\"skeleton\"></i>".repeat(n)}</div>`;

export function load(name) {
  if (!document.querySelector(`link[data-mod="${name}"]`)) { const l = document.createElement("link"); l.rel = "stylesheet"; l.href = `/static/mods/${name}.css`; l.dataset.mod = name; document.head.append(l) }
  return ready[name] ??= import(`/static/mods/${name}.js` + (tries[name] ? `?retry=${tries[name]}` : "")).catch(e => { delete ready[name]; tries[name] = (tries[name] || 0) + 1; throw e });   // browsers remember a failed import by address
}
function failed(el, e, retry) {
  console.warn("module", e); el.innerHTML = `<div class="empty"><b>This section could not be loaded.</b><p class="sm dim"></p><button>Try again</button></div>`;
  el.querySelector("p").textContent = /imported module|importing/i.test(e?.message) ? "It could not be downloaded. Check your connection." : say(e); el.querySelector("button").onclick = retry;
}
/* Runs a module function inside its own boundary. */
export async function mount(el, name, fn, ctx, ...args) {
  el.innerHTML = skeleton(); el.setAttribute("aria-busy", "true");
  try {
    const m = await load(name); if (ctx.signal.aborted) return; if (typeof m[fn] !== "function") throw Error("Not available in this version");
    live.add(name); const box = document.createElement("div"); box.className = "m-" + name; el.replaceChildren(box); box.innerHTML = skeleton();
    await m[fn](box, ...args);
  } catch (e) { if (!ctx.signal.aborted && e?.name !== "AbortError") failed(el, e, () => mount(el, name, fn, ctx, ...args)) } finally { el.removeAttribute("aria-busy") }
}
export async function initAll(ctx) { for (const [n] of TABS) if (n !== "details") try { (await load(n)).init?.(ctx) } catch (e) { console.warn("module init", n, e) } }
export async function cleanup() { for (const n of [...live]) { live.delete(n); try { (await ready[n])?.cleanup?.() } catch (e) { console.warn("module cleanup", n, e) } } }

/* Tab strip and panes. details(el) fills the built-in tab. Returns {select, current}. */
export function tabs(strip, host, v, ctx, details, first, changed) {
  const panes = {}; let cur;
  strip.setAttribute("role", "tablist"); strip.innerHTML = TABS.map(([k, t]) => `<button role="tab" id="tab-${k}" data-tab="${k}" aria-controls="pane-${k}" aria-selected="false" tabindex="-1">${t}</button>`).join("");
  const select = (k, focus) => {
    if (!TABS.some(t => t[0] === k)) k = TABS[0][0]; cur = k;
    for (const b of strip.children) { const on = b.dataset.tab === k; b.setAttribute("aria-selected", on); b.tabIndex = on ? 0 : -1; if (on) { b.scrollIntoView({ block: "nearest", inline: "center" }); if (focus) b.focus() } }
    for (const p in panes) panes[p].hidden = p !== k;
    if (!panes[k]) { const p = panes[k] = document.createElement("div"); Object.assign(p, { id: "pane-" + k, className: "pane" }); p.setAttribute("role", "tabpanel"); p.setAttribute("aria-labelledby", "tab-" + k); p.tabIndex = -1; host.append(p); k === "details" ? details(p) : mount(p, k, "render", ctx, v, ctx) }
    changed?.(k);
  };
  strip.onclick = e => { const b = e.target.closest("[data-tab]"); if (b) select(b.dataset.tab) };
  strip.onkeydown = e => { const i = TABS.findIndex(t => t[0] === cur), n = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: TABS.length - 1 }[e.key]; if (n != null) { e.preventDefault(); select(TABS[(n + TABS.length) % TABS.length][0], true) } };
  select(first); return { select, get current() { return cur } };
}
