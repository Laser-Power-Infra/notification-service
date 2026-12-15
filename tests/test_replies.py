import json

import httpx

from notifier.replies import direct_texts, forward_once, start_of_today_india


def rec(mid, jid, text="Quotation sent", ts=1797330000, mine=False):
    return {"key": {"id": mid, "remoteJid": jid, "fromMe": mine}, "message": {"conversation": text}, "messageTimestamp": ts}


def test_only_one_to_one_texts_from_others():
    got = direct_texts([rec("b", "9198@s.whatsapp.net", ts=2), rec("a", "9198@lid", ts=1), rec("g", "1@g.us"),
                        rec("m", "9198@s.whatsapp.net", mine=True), rec("e", "9198@s.whatsapp.net", text=" "),
                        {"key": {"id": "p", "remoteJid": "9198@s.whatsapp.net"}, "message": {"imageMessage": {}}, "messageTimestamp": 3}])
    assert [r["key"]["id"] for r in got] == ["a", "b"]


async def test_new_texts_are_posted_once_with_the_secret():
    posted = []

    def handler(request: httpx.Request) -> httpx.Response:
        if "findMessages" in str(request.url):
            assert request.headers["apikey"] == "k"
            assert json.loads(request.content)["where"]["messageTimestamp"]["lte"] < "2038"  # fits Evolution's INT4 seconds
            return httpx.Response(200, json={"messages": {"records": [rec("x1", "919830600932@s.whatsapp.net"), rec("g1", "1@g.us")]}})
        assert request.headers["authorization"] == "Bearer s3"
        posted.append(json.loads(request.content)["data"]["key"]["id"])
        return httpx.Response(200, json={"ok": True, "matched": True, "verdict": "update"})

    seen = {}
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        args = (http, "http://evo/chat/findMessages/reminder-bot", "k", "reminder-bot", "http://dash/in", "s3")
        since = await forward_once(*args, 1797329000, seen)
        await forward_once(*args, since, seen)
    assert posted == ["x1"]
    assert since == 1797330000


async def test_a_reply_the_dashboard_refuses_does_not_hold_up_the_next():
    posted, fail = [], {"x1"}

    def handler(request: httpx.Request) -> httpx.Response:
        if "findMessages" in str(request.url):
            return httpx.Response(200, json={"messages": {"records": [rec("x1", "91981@s.whatsapp.net", ts=100), rec("x2", "91982@s.whatsapp.net", ts=200)]}})
        mid = json.loads(request.content)["data"]["key"]["id"]
        posted.append(mid)
        return httpx.Response(500 if mid in fail else 200, json={"ok": mid not in fail})

    seen = {}
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        args = (http, "http://evo/chat/findMessages/reminder-bot", "k", "reminder-bot", "http://dash/in", "s3")
        since = await forward_once(*args, 50, seen)
        assert posted == ["x1", "x2"] and since == 100  # x2 went; x1 stays in the window
        fail.clear()
        await forward_once(*args, since, seen)
    assert posted == ["x1", "x2", "x1"]  # x1 retried and taken, x2 not sent twice


def test_a_restart_rereads_from_midnight_india_time():
    # 15-Dec-2026 18:45 India time = 13:15 UTC
    assert start_of_today_india(1797340500) == 1797273000  # 15-Dec-2026 00:00 India time = 14-Dec 18:30 UTC
