import base64
import json
import uuid

import httpx
import pytest

from notifier import voice
from notifier.envelope import WhatsAppEnvelope, WhatsAppRecipient
from notifier.results import Ok, Permanent, Retryable
from notifier.whatsapp import EvolutionClient, classify_evolution

KEY = "EVO-SECRET-KEY"


def env(to="+919876543210", type="whatsapp_text", sender="reminder_engine"):
    return WhatsAppEnvelope(id=uuid.uuid4(), version=1, notification_platform="whatsapp", type=type, sender=sender,
                            recipient=WhatsAppRecipient(to=to), text="*hi*")


def client(handler, base="http://evo:8080/"):
    return EvolutionClient(base, KEY, {"reminder_engine": "my inst", "puja": "Puja Agarwal Whatsapp"}, httpx.AsyncClient(transport=httpx.MockTransport(handler)))


async def test_sends_expected_request():
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(201, json={"key": {"id": "BAE594145F4C59B4"}, "status": "PENDING"})

    assert await client(handler).send(env()) == Ok("BAE594145F4C59B4")
    req = seen[0]
    assert req.method == "POST"
    assert str(req.url) == "http://evo:8080/message/sendText/my%20inst"
    assert req.headers["apikey"] == KEY
    assert json.loads(req.content) == {"number": "919876543210", "text": "*hi*"}



async def test_sender_picks_instance():
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(201, json={"key": {"id": "P1"}})

    assert await client(handler).send(env(sender="puja")) == Ok("P1")
    assert str(seen[0].url) == "http://evo:8080/message/sendText/Puja%20Agarwal%20Whatsapp"


async def test_unconfigured_sender_is_permanent():
    c = EvolutionClient("http://evo", KEY, {"reminder_engine": "my inst", "puja": None},
                        httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(201))))
    assert await c.send(env(sender="puja")) == Permanent("puja sender not configured")


@pytest.mark.parametrize("status, body, expected", [
    (201, {"key": {"id": "X1"}}, Ok("X1")),
    (200, {"key": {"id": "X2"}}, Ok("X2")),
    (201, {}, Ok(None)),
    (400, {"status": 400, "error": "Bad Request",
           "response": {"message": [{"exists": False, "jid": "91@s.whatsapp.net", "number": "91"}]}},
     Permanent('400 [{"exists": false, "jid": "91@s.whatsapp.net", "number": "91"}]')),
    (400, {"response": {"message": ["Connection Closed"]}}, Retryable('400 ["Connection Closed"]')),
    (401, {"error": "Unauthorized"}, Retryable("401 Unauthorized")),
    (404, {"response": {"message": ["The \"x\" instance does not exist"]}},
     Retryable('404 ["The \\"x\\" instance does not exist"]')),
    (500, None, Retryable("500")),
])
def test_classify_evolution(status, body, expected):
    assert classify_evolution(status, body) == expected


async def test_non_json_body_is_retryable():
    assert await client(lambda r: httpx.Response(502, text="<html>")).send(env()) == Retryable("502")


async def test_network_error_is_retryable_without_key():
    def handler(request):
        raise httpx.ConnectError("boom")

    result = await client(handler).send(env())
    assert result == Retryable("network error: ConnectError")
    assert KEY not in result.reason


async def test_voice_is_spoken_and_sent_as_voice_note(monkeypatch):
    async def speak(text):
        return b"mp3:" + text.encode()

    monkeypatch.setattr(voice, "speak", speak)
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(201, json={"key": {"id": "VOICE1"}})

    assert await client(handler).send(env(type="whatsapp_voice")) == Ok("VOICE1")
    req = seen[0]
    assert str(req.url) == "http://evo:8080/message/sendWhatsAppAudio/my%20inst"
    assert req.headers["apikey"] == KEY
    assert json.loads(req.content) == {"number": "919876543210", "audio": base64.b64encode(b"mp3:*hi*").decode(),
                                       "encoding": True}


async def test_voice_failure_is_retryable(monkeypatch):
    async def broken(text):
        raise RuntimeError("tts down")

    monkeypatch.setattr(voice, "speak", broken)
    assert await client(lambda r: httpx.Response(201)).send(env(type="whatsapp_voice")) ==         Retryable("voice error: RuntimeError")
