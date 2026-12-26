import base64
import json
import logging
from urllib.parse import quote

import httpx

from notifier import voice
from notifier.envelope import WhatsAppEnvelope
from notifier.results import Ok, Permanent, Retryable, SendResult

log = logging.getLogger("notifier")

MAX_FILE_BYTES = 25 * 2**20  # a bigger file goes out as a link; Evolution takes it as base64 inside one JSON request


def _detail(body: dict) -> str:
    resp = body.get("response")
    msg = resp.get("message") if isinstance(resp, dict) else None
    if msg is None:
        msg = body.get("error") or body.get("message") or ""
    return (msg if isinstance(msg, str) else json.dumps(msg, default=str))[:200]


def classify_evolution(status: int, body: object) -> SendResult:
    body = body if isinstance(body, dict) else {}
    if status in (200, 201):
        key = body.get("key")
        message_id = key.get("id") if isinstance(key, dict) else None
        return Ok(str(message_id) if message_id else None)
    detail = _detail(body)
    reason = f"{status} {detail}".strip()
    # A disconnected WhatsApp session is reported as 400 "Connection Closed": retry, do not dead-letter.
    if status == 400 and "connection closed" not in detail.lower():
        return Permanent(reason)
    # 401/403 bad key, 404 unknown instance, 5xx: retry so a config fix or recovery still delivers.
    return Retryable(reason)


class EvolutionClient:
    def __init__(self, base_url: str, api_key: str, instances: dict[str, str | None], http: httpx.AsyncClient):
        """instances: from Settings.evolution_instances()."""
        self._base = base_url.rstrip('/')
        self._instances = instances
        self._headers = {"apikey": api_key}
        self._http = http

    async def send(self, env: WhatsAppEnvelope) -> SendResult:
        instance = self._instances.get(env.sender)
        if not instance:
            return Permanent(f"{env.sender} sender not configured")
        url = f"{self._base}/message/{{}}/{quote(instance, safe='')}"
        number, text = env.recipient.to, env.text
        if env.type == "whatsapp_voice":
            try:
                mp3 = await voice.speak(env.text)
            except Exception as e:
                return Retryable(f"voice error: {type(e).__name__}")
            # encoding: Evolution converts the MP3 into a WhatsApp voice note (mic icon); that takes a few seconds.
            return await self._post(url.format("sendWhatsAppAudio"), {
                "number": number, "audio": base64.b64encode(mp3).decode(), "encoding": True}, 60)
        if env.type == "whatsapp_document":
            # file_base64: the publisher sent the file itself; file_url: it is downloaded here.
            if env.file_base64 is not None:
                media, reason = env.file_base64, None
            else:
                file = await self._fetch(env.file_url)
                media, reason = (base64.b64encode(file).decode(), None) if isinstance(file, bytes) else (None, file)
            if media is not None:
                # No mimetype: Evolution works it out from the fileName extension.
                result = await self._post(url.format("sendMedia"), {
                    "number": number, "mediatype": "document", "fileName": env.file_name, "caption": env.text,
                    "media": media}, 120)
                if isinstance(result, Ok):
                    return result
                reason = result.reason
            # The file did not go out: send the caption (with the link, when there is one), so the recipient still gets it.
            log.warning("notification", extra={"fields": {"outcome": "link_instead_of_file", "id": env.id,
                                                          "error": reason}})
            text = f"{env.text}\n{env.file_url}" if env.file_url else env.text
        return await self._post(url.format("sendText"), {"number": number, "text": text})

    async def _fetch(self, file_url: str) -> bytes | str:
        """The file's bytes, or the reason it cannot be sent as a file."""
        try:
            async with self._http.stream("GET", file_url, follow_redirects=True, timeout=60) as resp:
                if resp.status_code != 200:
                    return f"file download: {resp.status_code}"
                # A share link that needs a login answers 200 with a web page; that is not the file.
                if resp.headers.get("content-type", "").startswith("text/html"):
                    return "file download: got a web page, not a file"
                data = bytearray()
                async for chunk in resp.aiter_bytes():
                    data += chunk
                    if len(data) > MAX_FILE_BYTES:
                        return f"file download: larger than {MAX_FILE_BYTES // 2**20} MB"
                return bytes(data)
        except Exception as e:  # type name only: the URL can carry a signed token
            return f"file download: {type(e).__name__}"

    async def _post(self, url: str, payload: dict, timeout=httpx.USE_CLIENT_DEFAULT) -> SendResult:
        try:
            resp = await self._http.post(url, json=payload, headers=self._headers, timeout=timeout)
        except Exception as e:  # never surface exception text: keep logs free of secrets
            return Retryable(f"network error: {type(e).__name__}")
        try:
            body = resp.json()
        except ValueError:
            body = None
        return classify_evolution(resp.status_code, body)
