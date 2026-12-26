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


def env(to="+919876543210", type="whatsapp_text", sender="reminder_engine", **fields):
    return WhatsAppEnvelope(id=uuid.uuid4(), version=1, notification_platform="whatsapp", type=type, sender=sender,
                            recipient=WhatsAppRecipient(to=to), text="*hi*", **fields)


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


FILE_URL = "https://files.test/out/report.xlsx?token=SIGNED"


def doc():
    return env(type="whatsapp_document", file_url=FILE_URL, file_name="report.xlsx")


def doc_client(file_response, media_response=None):
    """Evolution answers 201 to everything except sendMedia (media_response); files.test answers file_response."""
    seen = []

    def handler(request):
        seen.append(request)
        if request.url.host == "files.test":
            return file_response(request) if callable(file_response) else file_response
        if "sendMedia" in request.url.path and media_response is not None:
            return media_response
        return httpx.Response(201, json={"key": {"id": request.url.path.split("/")[2]}})

    return client(handler), seen


async def test_document_is_fetched_and_sent_as_file_with_caption():
    c, seen = doc_client(httpx.Response(200, content=b"PK-xlsx-bytes", headers={"content-type": "application/octet-stream"}))
    assert await c.send(doc()) == Ok("sendMedia")
    fetch, send = seen
    assert str(fetch.url) == FILE_URL and "apikey" not in fetch.headers  # the Evolution key never goes to the file host
    assert str(send.url) == "http://evo:8080/message/sendMedia/my%20inst" and send.headers["apikey"] == KEY
    assert json.loads(send.content) == {"number": "919876543210", "mediatype": "document", "fileName": "report.xlsx",
                                        "caption": "*hi*", "media": base64.b64encode(b"PK-xlsx-bytes").decode()}


async def test_document_download_follows_redirects():
    def file_response(request):
        if request.url.path == "/out/report.xlsx":
            return httpx.Response(302, headers={"location": "https://files.test/real"})
        return httpx.Response(200, content=b"real")

    c, seen = doc_client(file_response)
    assert await c.send(doc()) == Ok("sendMedia")
    assert json.loads(seen[-1].content)["media"] == base64.b64encode(b"real").decode()


def boom(request):
    raise httpx.ConnectError(f"cannot reach {request.url}")


@pytest.mark.parametrize("file_response, media_response, reason", [
    (httpx.Response(404), None, "file download: 404"),
    (httpx.Response(200, text="<html>sign in</html>", headers={"content-type": "text/html; charset=utf-8"}), None,
     "file download: got a web page, not a file"),
    (httpx.Response(200, content=b"x" * 11), None, "file download: larger than 0 MB"),
    (boom, None, "file download: ConnectError"),
    (httpx.Response(200, content=b"ok"), httpx.Response(500, json={"error": "media failed"}), "500 media failed"),
])
async def test_document_falls_back_to_caption_and_link(file_response, media_response, reason, monkeypatch, caplog):
    monkeypatch.setattr("notifier.whatsapp.MAX_FILE_BYTES", 10)
    c, seen = doc_client(file_response, media_response)
    message = doc()
    with caplog.at_level("WARNING", logger="notifier"):
        assert await c.send(message) == Ok("sendText")
    assert str(seen[-1].url) == "http://evo:8080/message/sendText/my%20inst"
    assert json.loads(seen[-1].content) == {"number": "919876543210", "text": f"*hi*\n{FILE_URL}"}
    assert caplog.records[-1].fields == {"outcome": "link_instead_of_file", "id": message.id, "error": reason}
    assert "SIGNED" not in reason


async def test_document_as_base64_is_sent_without_a_download():
    c, seen = doc_client(boom)
    assert await c.send(env(type="whatsapp_document", file_base64="JVBERi0xLjQK", file_name="Auction.pdf", sender="puja")) == Ok("sendMedia")
    [send] = seen  # nothing fetched
    assert str(send.url) == "http://evo:8080/message/sendMedia/Puja%20Agarwal%20Whatsapp"
    assert json.loads(send.content) == {"number": "919876543210", "mediatype": "document", "fileName": "Auction.pdf",
                                        "caption": "*hi*", "media": "JVBERi0xLjQK"}


async def test_document_as_base64_that_fails_sends_the_caption():
    c, seen = doc_client(boom, httpx.Response(400, json={"error": "bad media"}))
    assert await c.send(env(type="whatsapp_document", file_base64="eA==", file_name="a.pdf")) == Ok("sendText")
    assert json.loads(seen[-1].content) == {"number": "919876543210", "text": "*hi*"}


async def test_document_when_evolution_is_down_is_retried():
    c = client(lambda r: httpx.Response(200, content=b"ok") if r.url.host == "files.test" else httpx.Response(502))
    assert await c.send(doc()) == Retryable("502")
