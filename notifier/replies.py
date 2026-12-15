"""Replies to the armouring dashboard's enquiry follow-ups (15-Dec-26).

Every one-to-one text this WhatsApp (EVOLUTION_INSTANCE: reminder-bot, the number the follow-ups go out on) receives is
read from Evolution and posted to the dashboard (DASHBOARD_INBOUND_URL, Bearer DASHBOARD_JOB_SECRET), which keeps only
replies from people it asked and drops the rest unsaved. Read by polling chat/findMessages, because the instance webhook
belongs to curing_automation.
"""

import asyncio
import contextlib
import logging
import time
from datetime import datetime, timezone
from urllib.parse import quote

import httpx

log = logging.getLogger("notifier.replies")


def start_of_today_india(now: float) -> float:
    """Midnight India time (UTC+5:30) of the day `now` falls on, as a Unix time."""
    ist = 19800
    return (now + ist) // 86400 * 86400 - ist


def direct_texts(records: list) -> list[dict]:
    """One-to-one texts from others (not groups, not our own), oldest first."""
    out = []
    for r in records:
        key = r.get("key") if isinstance(r, dict) else None
        if not isinstance(key, dict) or key.get("fromMe") or str(key.get("remoteJid", "")).endswith("@g.us") or not key.get("id"):
            continue
        msg = r.get("message") if isinstance(r.get("message"), dict) else {}
        text = msg.get("conversation") or (msg.get("extendedTextMessage") or {}).get("text")
        if isinstance(text, str) and text.strip() and str(r.get("messageTimestamp", "")).isdigit():
            out.append(r)
    return sorted(out, key=lambda r: int(r["messageTimestamp"]))


async def forward_once(http: httpx.AsyncClient, find_url: str, api_key: str, instance: str, inbound_url: str,
                       secret: str, since: float, seen: dict[str, float]) -> float:
    """Posts every new one-to-one text sent after `since` (minus 2 minutes, for messages stored late); returns the new since."""
    lo = datetime.fromtimestamp(since - 120, timezone.utc).isoformat()
    # Evolution applies the timestamp filter only when both bounds are present; the upper one must fit its 32-bit
    # seconds column (year 2100 fails with a 500), so tomorrow.
    hi = datetime.fromtimestamp(time.time() + 86400, timezone.utc).isoformat()
    where = {"key": {"fromMe": False}, "messageTimestamp": {"gte": lo, "lte": hi}}
    records: list = []
    page, pages = 1, 1
    while page <= min(pages, 50):  # 50 pages of 100: far more than a day brings
        reply = await http.post(find_url, headers={"apikey": api_key}, json={"where": where, "page": page, "offset": 100}, timeout=20)
        reply.raise_for_status()
        body = reply.json()
        msgs = body.get("messages") if isinstance(body, dict) else None
        records += msgs.get("records") if isinstance(msgs, dict) and isinstance(msgs.get("records"), list) else []
        pages = msgs.get("pages") if isinstance(msgs, dict) and isinstance(msgs.get("pages"), int) else 1
        page += 1
    failed: list[int] = []
    for rec in direct_texts(records):
        mid, ts = rec["key"]["id"], int(rec["messageTimestamp"])
        if mid in seen:
            continue
        sent = await http.post(inbound_url, json={"event": "messages.upsert", "instance": instance, "data": rec},
                               headers={"Authorization": f"Bearer {secret}"}, timeout=60)
        if sent.status_code >= 500 or sent.status_code in (401, 403):
            log.warning("reply not taken by the dashboard", extra={"fields": {"status": sent.status_code, "message_id": mid}})
            failed.append(ts)  # tried again next round; the others still go now
            continue
        out = sent.json() if sent.headers.get("content-type", "").startswith("application/json") else {}
        log.info("reply forwarded", extra={"fields": {"message_id": mid, "status": sent.status_code,
                                                      "matched": out.get("matched"), "verdict": out.get("verdict")}})
        seen[mid] = ts
        since = max(since, ts)
    if failed:  # keep the oldest failed one inside the next round's window (it re-reads from since - 120 s)
        since = min(since, min(failed))
    for mid in [m for m, t in seen.items() if t < since - 600]:  # keep the set small
        del seen[mid]
    return since


async def forward_replies(http: httpx.AsyncClient, evolution_url: str, api_key: str, instance: str, inbound_url: str,
                          secret: str, stop: asyncio.Event, every: float = 30.0) -> None:
    find_url = f"{evolution_url.rstrip('/')}/chat/findMessages/{quote(instance, safe='')}"
    # A restart re-reads today (India time), so no reply is lost while the worker was down; the dashboard skips any message
    # sent before the docket it waits on, and any it has read already.
    since, seen = start_of_today_india(time.time()), {}
    log.info("forwarding replies", extra={"fields": {"instance": instance, "every_seconds": every}})
    while not stop.is_set():
        try:
            since = await forward_once(http, find_url, api_key, instance, inbound_url, secret, since, seen)
        except Exception as e:  # type name only: errors can carry URLs; one failed round must not stop the next
            log.warning("replies round failed", extra={"fields": {"error": type(e).__name__}})
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop.wait(), every)
