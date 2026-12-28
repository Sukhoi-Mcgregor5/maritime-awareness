"""Clicks through the interface in a real browser. Run by hand against a development server, never production:

    python tests/ui_smoke.py http://localhost:8000 USER PASSWORD [chromium|webkit|firefox] [WIDTHxHEIGHT]

Needs Playwright. Requests to Open Waters are answered here, never sent."""
import json, os, sys, time
from contextlib import contextmanager

if __name__ != "__main__":
    import pytest
    pytest.skip("run by hand", allow_module_level=True)
try: from playwright.sync_api import sync_playwright
except ImportError: sys.exit("Playwright is not installed: pip install playwright && playwright install")

BASE, USER, PW = sys.argv[1].rstrip("/"), sys.argv[2], sys.argv[3]
KIND, (W, H) = (sys.argv + ["chromium"])[4] if len(sys.argv) > 4 else "chromium", map(int, (sys.argv[5] if len(sys.argv) > 5 else "1440x900").split("x"))
PANELS = ["overview", "alerts", "vessels", "zones", "analytics", "signals", "analyst", "access", "system"]
TABS = ["brief", "voyage", "links", "space", "news", "details"]
WATCH = "addEventListener('securitypolicyviolation',e=>console.error('CSP',e.violatedDirective,e.blockedURI));addEventListener('unhandledrejection',e=>console.error('UNHANDLED',String(e.reason&&e.reason.stack||e.reason).slice(0,400)));"
results, faults, world = [], [], {"mode": "empty", "hits": 0}

def stub(route):
    world["hits"] += 1; head = {"access-control-allow-origin": "*", "access-control-expose-headers": "Retry-After"}
    if world["mode"] == "refuse": return route.fulfill(status=429, headers=head | {"retry-after": "1800"}, json={})
    if "tiles.json" in route.request.url: return route.fulfill(headers=head, json={"tilejson": "3.0.0", "tiles": ["https://ais.openwaters.io/v1/t/{z}/{x}/{y}.mvt"], "minzoom": 0, "maxzoom": 8, "vector_layers": [{"id": "vessels", "fields": {}}]})
    route.fulfill(status=204, headers=head)

@contextmanager
def check(name):
    faults.clear(); start = time.time()
    try: yield; bad = sorted(set(faults))
    except Exception as e: bad = [str(e).split("\n")[0][:240], *sorted(set(faults))]
    results.append(not bad); print("ok  " if not bad else "FAIL", f"{name} ({time.time() - start:.1f} s)", *bad, sep="\n     " if bad else " ", flush=True)

def listen(page, server=True):
    if server: page.on("response", lambda r: faults.append(f"server error {r.status}: {r.url[len(BASE):][:120]}") if r.status >= 500 and r.url.startswith(BASE) else None)
    page.on("pageerror", lambda e: faults.append("page error: " + e.message[:300]))
    page.on("console", lambda m: faults.append(m.text[:300]) if m.text.startswith(("CSP", "UNHANDLED")) or "Content Security Policy" in m.text else None)

BUSY = "[...document.querySelectorAll('.skeleton,[aria-busy=true]')].filter(e=>e.checkVisibility()&&!e.closest('.m-space')).map(e=>(e.closest('[id]')||e).id+' '+e.className).join('; ')"
def settle(page, ms=700):
    page.wait_for_timeout(ms); end = time.time() + 30          # polled from here: waiting inside the page needs eval, which the CSP refuses
    while busy := page.evaluate(BUSY):
        if time.time() > end: raise AssertionError("still loading after 30 s: " + busy)
        page.wait_for_timeout(250)
    if page.evaluate("window.__x"): raise AssertionError("text from the database ran as a script")
    over = page.evaluate("document.documentElement.scrollWidth-innerWidth")
    if over > 0: raise AssertionError(f"the page is {over} px wider than the window")

with sync_playwright() as p:
    b = getattr(p, KIND).launch(headless=True, **({"channel": "chrome", "args": ["--enable-webgl", "--ignore-gpu-blocklist"]} if KIND == "chromium" else {}))
    c = b.new_context(viewport={"width": W, "height": H}, has_touch=W < 500); c.route("**://ais.openwaters.io/**", stub); c.add_init_script(WATCH)
    r = c.request.post(BASE + "/api/login", data={"username": USER, "password": PW}); assert r.ok, "Could not sign in"
    g = c.new_page(); listen(g); go = lambda js: g.evaluate(js)
    with check("start"): g.goto(BASE); g.wait_for_selector("#board .ship, #board .empty", timeout=40000); settle(g)
    found = c.request.get(BASE + "/api/vessels?sort=risk&limit=8").json(); ships = [v["mmsi"] for v in (found["items"] if isinstance(found, dict) else found)]
    panels = go("import('/static/panels.js').then(m=>[" + ",".join(f"['{k}',m.allowed('{k}')]" for k in PANELS) + "].filter(x=>x[1]).map(x=>x[0]))")
    for k in panels:
        with check("panel " + k): go(f"import('/static/panels.js').then(m=>m.show('{k}'))"); settle(g); assert go("import('/static/core.js').then(m=>m.S.view)") == k, "the panel did not open"
    for t in TABS:
        with check("ship tab " + t): go(f"import('/static/file.js').then(m=>{{m.openShip({ships[0]},true,{{t:'{t}'}})}})"); settle(g)
    with check("rapid ship and tab switching"):
        for i in range(24): go(f"import('/static/file.js').then(m=>{{m.openShip({ships[i % len(ships)]},false,{{t:'{TABS[i % 6]}'}})}})"); g.wait_for_timeout(40)
        g.wait_for_timeout(1500); settle(g); want = ships[23 % len(ships)]
        assert str(want) in g.inner_text("#file"), "the file shows another ship than the last one opened"
    with check("back and forward storm"):
        for i in range(12): go("history.back()" if i % 3 else "history.forward()"); g.wait_for_timeout(50)
        settle(g, 1500)
    for h in ["p=constructor", "v=-5", "v=abc", "map=99/999/999", "p=alerts&a=zzz", "%E0%A4%A", "v=999999999&t=__proto__"]:
        with check("bad address #" + h): q = c.new_page(); listen(q); q.goto(BASE + "/#" + h); q.wait_for_timeout(1500); settle(q); q.close()
    for name, how in {"500": lambda r: r.fulfill(status=500, json={"detail": "x"}), "403": lambda r: r.fulfill(status=403, json={"detail": "Not allowed"}), "429": lambda r: r.fulfill(status=429, json={"detail": "Too many requests"}), "broken JSON": lambda r: r.fulfill(status=200, content_type="application/json", body="{\"a\":"), "offline": lambda r: r.abort()}.items():
        with check("every request answers " + name):
            only = lambda r: r.fallback() if r.request.url.endswith("/api/me") else how(r); q = c.new_page(); listen(q, False); q.goto(BASE); q.wait_for_timeout(1500); q.route("**/api/**", only)
            for k in panels: q.evaluate(f"import('/static/panels.js').then(m=>m.show('{k}'))"); q.wait_for_timeout(250)
            for t in TABS: q.evaluate(f"import('/static/file.js').then(m=>{{m.openShip({ships[1]},true,{{t:'{t}'}})}})"); q.wait_for_timeout(250)
            settle(q, 1500); text = q.inner_text("body"); q.close()
            for w in ("TypeError", "undefined", "is not a function", "Cannot read", "JSON", "NaN", "[object"): assert w not in text, f"the page shows '{w}'"
    with check("worldwide ships pause when refused"):
        world.update(mode="refuse", hits=0); q = c.new_page(); listen(q); go("localStorage.removeItem('worldHold')"); q.goto(BASE); q.wait_for_selector("#paused:not([hidden])", timeout=20000); n = world["hits"]
        q.reload(); q.wait_for_timeout(5000); q.close(); assert world["hits"] == n, f"asked {world['hits'] - n} more times during the pause"; assert n < 4, f"{n} requests before pausing"; world["mode"] = "empty"; go("localStorage.removeItem('worldHold')")
    with check("session ends in the middle of work"):
        g.goto(BASE); g.wait_for_timeout(2500); keep = c.cookies(); c.clear_cookies(); go("import('/static/panels.js').then(m=>{m.show('vessels')})"); g.wait_for_selector("#again[open]", timeout=15000)
        g.fill("#again input[type=password]", PW); g.keyboard.press("Enter"); g.wait_for_selector("#again[open]", state="detached", timeout=15000); settle(g)
    b.close()
print(f"{sum(results)} of {len(results)} checks passed"); sys.exit(not all(results))
