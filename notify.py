"""Telegram messages to the owner, through Jarvis's bot. Only sends, so it does not interfere with Jarvis reading."""

import logging
import queue
import threading
import time

import httpx

from config import settings

log = logging.getLogger("notify")
_q: queue.Queue = queue.Queue(200)
_started = threading.Lock()
status = {"last": 0, "error": ""}
enabled = lambda: bool(settings.telegram_bot_token and settings.telegram_allowed_chat_id)


def _worker():
    while True:
        text = _q.get()
        for wait in (2, 15, 60, 300, 0):
            try:
                r = httpx.post(f"https://api.telegram.org/bot{settings.telegram_bot_token}/sendMessage", timeout=20,
                               json={"chat_id": settings.telegram_allowed_chat_id, "text": text, "link_preview_options": {"is_disabled": True}})
                if r.status_code == 200: status.update(last=int(time.time()), error=""); break
                err = f"Telegram answered {r.status_code}"
            except Exception as e: err = type(e).__name__        # never log the URL: it holds the token
            status["error"] = err
            log.warning("message not sent: %s", err)
            time.sleep(wait)


def send(text: str):
    if not enabled(): return
    if _started.acquire(blocking=False): threading.Thread(target=_worker, daemon=True, name="notify").start()
    try: _q.put_nowait(text)
    except queue.Full: log.warning("message queue full")
