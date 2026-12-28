/* Start-up, sign-in, header, keyboard and the 20-second heartbeat. */
import { $, S, on, emit, api, toast, guard, num, ago, store, quiet, phone, now, alertName } from "./core.js";
import { initAll } from "./tabs.js";
import { initMap, fleet, tick, loadAlerts, alerts, closer, isDrawing, stopDraw, finishDraw, toggleGlobe, toggleLayers, toggleReplay, fly, syncLayers } from "./map.js";
import { openShip, closeFile, context, params, step } from "./file.js";
import { show, hide, rail, openAlert, nextAlert, pickAlert, snap, NAMES, allowed } from "./panels.js";
import { startOverview, layout, dock } from "./overview.js";
import { palette, help } from "./palette.js";
import { backdrop } from "./login.js";

let lastAlert = 0, stopGlobe;
async function beat() {
  if (document.hidden) return; const f = $("#feed"), t = $("b", f);
  try {
    const p = S.pulse = await api("/pulse"), ok = p.connected && p.lag != null && p.lag < 1500; f.className = "feed " + (ok ? p.down.length ? "part" : "ok" : "bad"); t.textContent = ok ? (p.down.length ? `Live, ${p.down.length} of 3 feeds down` : "Live") : p.lag == null ? "Waiting for feed" : `Feed down ${ago(p.now - p.lag)}`; f.title = t.textContent;
    if (lastAlert && p.last > lastAlert) { const was = lastAlert; await loadAlerts(false, p.last); [...alerts.values()].filter(a => a.id > was && a.severity >= 3).sort((a, b) => b.severity - a.severity).slice(0, 3).forEach(a => { toast(`${a.label}: ${alertName(a)}`, () => { show("alerts"); openAlert(a.id) }, "sev" + a.severity); if (store.get("notify") && window.Notification?.permission === "granted") try { new Notification(a.label, { body: `${alertName(a)}: ${a.title}`, tag: "a" + a.id }) } catch { } }) }
    lastAlert = p.last; rail(); emit("pulse", p);
  } catch { f.className = "feed bad"; f.title = t.textContent = "Server unreachable"; S.pulse = { ...S.pulse, lost: true }; emit("pulse", S.pulse) }
}
on("beat", beat);
let before = null;
function focusMode(v = !document.body.classList.contains("focus")) { if (v) before = S.view; document.body.classList.toggle("focus", v); if (v) { hide(); if (S.sel) closeFile() } layout(); $("#unfocus").hidden = !v; if (v) $("#unfocus").focus(); else { if (!phone.matches && before) show(before) } }
on("focus", () => focusMode()); $("#unfocus").onclick = () => focusMode(false);
const signOut = guard(async () => { await api("/logout", { method: "POST" }); location.replace("/") }); on("signout", signOut);

async function start() {
  let r; try { r = await fetch("/api/me") } catch { r = { status: 0 } } if (r.status !== 200) { $("#login").hidden = false; stopGlobe = backdrop($("#globe")); if (r.status !== 401) $("#login .err").textContent = "The server could not be reached. Try again in a moment."; if (!phone.matches) $("#login input").focus(); return }
  S.me = await r.json(); stopGlobe?.(); $("#login").remove();   // a hidden password form would make browsers fill other fields
  $("#app").hidden = false; $("#user").innerHTML = `<i></i><span></span>`; $("#user i").textContent = S.me.name[0].toUpperCase(); $("#user span").textContent = S.me.name; $("#user").setAttribute("aria-label", `Account: ${S.me.name}`);
  const h = params(), v = +h.get("v"), p = h.get("p"), k = allowed(p) ? p : store.get("view", "overview"); layout(); rail(); const ready = initMap().catch(e => { console.warn("map", e); $("#map").innerHTML = `<div class="nomap"><b>The map cannot be drawn in this browser</b><p>It needs WebGL, which is switched off or not supported here. Lists, alerts and vessel files still work.</p></div>` });
  on("map", async () => { if (v) openShip(v, !h.get("map"), { t: h.get("t") || "brief", push: false, focus: false }); await initAll(context(new AbortController().signal)); syncLayers() });
  if (!v || !phone.matches) k && allowed(k) && show(k); await beat(); loadAlerts(); startOverview(); await ready;
  const clock = () => $("#clock").textContent = new Date(now() * 1000).toISOString().slice(11, 16) + " UTC"; clock(); setInterval(clock, 5e3);
  setInterval(beat, 20e3); setInterval(tick, 5e3); document.addEventListener("visibilitychange", () => { document.body.classList.toggle("idle", document.hidden); if (!document.hidden) { beat(); tick() } });
}
$("#login-form").onsubmit = async e => {
  e.preventDefault(); const f = e.target, b = $("button.primary", f), err = $(".err", f); b.disabled = true; b.textContent = "Signing in"; err.textContent = "";
  try { await api("/login", { json: Object.fromEntries(new FormData(f)) }); await start() } catch (x) { err.textContent = x.message; f.password.select() } b.disabled = false; b.textContent = "Sign in" };
$("#peek").onclick = e => { const p = $("#login-form").password, v = p.type === "password"; p.type = v ? "text" : "password"; e.target.textContent = v ? "Hide" : "Show"; e.target.setAttribute("aria-pressed", v); p.focus() };
$("#login-form").password.onkeyup = e => { $("#caps").hidden = !e.getModifierState?.("CapsLock") };

/* ---------------------------------------------------------------- header menu */
$("#find").onclick = () => palette();
const menu = open => { const m = $("#menu"); m.hidden = !open; $("#user").setAttribute("aria-expanded", open); if (open) { m.innerHTML = `<button data-n>${store.get("notify") ? "Turn off notifications" : "Turn on notifications"}</button><button data-help>Keyboard shortcuts</button><button data-sources>Data sources</button><button data-out>Sign out</button>`; $("button", m).focus() } };
$("#user").onclick = () => menu($("#menu").hidden);
$("#menu").onkeydown = e => { const b = [...$("#menu").children], i = b.indexOf(document.activeElement); if (e.key === "ArrowDown" || e.key === "ArrowUp") { e.preventDefault(); b[(i + (e.key === "ArrowDown" ? 1 : -1) + b.length) % b.length].focus() } if (e.key === "Escape") { e.stopPropagation(); menu(false); $("#user").focus() } };
$("#menu").onclick = guard(async e => { const d = e.target.dataset; menu(false); if ("out" in d) signOut(); if ("help" in d) help();
  if ("n" in d) { const v = !store.get("notify"); if (v && (!window.Notification || await Notification.requestPermission() !== "granted")) return toast("The browser blocked notifications for this site"); store.set("notify", v); toast(v ? "You will be notified of high severity alerts while this page is open" : "Notifications are off") } });
document.addEventListener("click", async e => { if (!e.target.closest("#tools,#layers,#dlg,dialog") && !$("#layers").hidden && e.detail) toggleLayers(false); if (!e.target.closest("#menu,#user")) menu(false); if (e.target.closest("[data-sources]")) (await import("./core.js")).sources() });

/* ---------------------------------------------------------------- keyboard and history */
const K = { o: () => show("overview", null, { focus: true }), a: () => show("alerts", null, { focus: true }), v: () => show("vessels", null, { focus: true }), z: () => show("zones", null, { focus: true }), t: () => show("analytics", null, { focus: true }), s: () => show("signals", null, { focus: true }), i: () => show("analyst"), e: () => dock(), f: () => focusMode(), g: toggleGlobe, l: () => toggleLayers(), r: toggleReplay, "[": () => step(-1), "]": () => step(1), j: () => S.view === "alerts" && nextAlert(1), k: () => S.view === "alerts" && nextAlert(-1), x: pickAlert, c: () => { const v = S.sel && fleet.get(S.sel); if (v) fly(v.lon, v.lat, closer(10)) }, "?": help };
document.addEventListener("keydown", e => {
  if (!S.me) return; const typing = /INPUT|TEXTAREA|SELECT/.test(document.activeElement?.tagName) && document.activeElement.type !== "checkbox";
  if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") { e.preventDefault(); return $("#pal").open ? $("#pal").close() : palette() }
  if ($("#dlg").open || $("#pal").open || e.metaKey || e.ctrlKey || e.altKey) return;
  if (e.key === "Escape") { if (isDrawing()) stopDraw(); else if (!$("#layers").hidden) toggleLayers(false); else if (document.body.classList.contains("focus")) focusMode(false); else if (typing) document.activeElement.blur(); else if (S.sel) closeFile(); else if (S.view) hide(); return }
  if (typing) return; if (e.key === "Enter" && isDrawing()) return finishDraw(); if (e.key === "/") { e.preventDefault(); return palette() }
  if (store.get("keys", true) && K[e.key]) { e.preventDefault(); K[e.key]() }
});
addEventListener("popstate", () => { if (!S.me) return; const h = params(), v = +h.get("v"); if (v && v !== S.sel) openShip(v, true, { t: h.get("t") || "brief", push: false }); else if (!v && S.sel) closeFile(false) });
start();
