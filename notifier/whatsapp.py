import base64
import json
import logging
import time
from urllib.parse import quote

import httpx

from notifier import voice
from notifier.envelope import WhatsAppEnvelope
from notifier.results import Ok, Permanent, Retryable, SendResult

log = logging.getLogger("notifier")

GROUP_CACHE_SECONDS = 600  # group name -> id list per sending number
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
        self._groups: dict[str, tuple[float, dict[str, str]]] = {}  # instance -> (fetched at, group name -> id)

    async def send(self, env: WhatsAppEnvelope) -> SendResult:
        instance = self._instances.get(env.sender)
        if not instance:
            return Permanent(f"{env.sender} sender not configured")
        url = f"{self._base}/message/{{}}/{quote(instance, safe='')}"
        number, text = env.recipient.to, env.text
        if env.recipient.group_name is not None:
            found = await self._group_id(instance, env.recipient.group_name)
            if not isinstance(found, str):
                return found
            if not found:
                return Permanent(f"group not found: {env.recipient.group_name}")
            number = found
        if env.type == "whatsapp_delete":
            jid = number if "@" in number else f"{number}@s.whatsapp.net"
            return await self._post(f"{self._base}/chat/deleteMessageForEveryone/{quote(instance, safe='')}",
                                    {"id": env.message_id, "remoteJid": jid, "fromMe": True}, method="DELETE")
        # Evolution v2 reads "mentioned", v1 "options.mentions"; both are sent (as the Ceebuild app did).
        tags = {"mentioned": env.mention, "options": {"mentions": {"mentioned": env.mention}}} if env.mention else {}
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
                    "media": media, **tags}, 120)
                if isinstance(result, Ok):
                    return result
                reason = result.reason
            # The file did not go out: send the caption (with the link, when there is one), so the recipient still gets it.
            log.warning("notification", extra={"fields": {"outcome": "link_instead_of_file", "id": env.id,
                                                          "error": reason}})
            text = f"{env.text}\n{env.file_url}" if env.file_url else env.text
        payload = {"number": number, "text": text, **tags}
        if env.quoted_id is not None:
            jid = number if "@" in number else f"{number}@s.whatsapp.net"
            key = {"id": env.quoted_id, "remoteJid": jid, "fromMe": True}
            payload["quoted"] = {"key": key, "message": {"conversation": ""}}
            payload.setdefault("options", {})["quoted"] = {"key": key}
        return await self._post(url.format("sendText"), payload)

    async def _group_id(self, instance: str, name: str) -> str | SendResult:
        """Group id ("...@g.us") for a group name this number is in, or "" when it is not; a failed lookup is retried.
        The list is kept GROUP_CACHE_SECONDS; a name not in it re-reads the list once (a group joined just now)."""
        want = name.casefold()
        cached = self._groups.get(instance)
        if cached and time.monotonic() - cached[0] < GROUP_CACHE_SECONDS and want in cached[1]:
            return cached[1][want]
        try:
            resp = await self._http.get(f"{self._base}/group/fetchAllGroups/{quote(instance, safe='')}",
                                        params={"getParticipants": "false"}, headers=self._headers, timeout=180)
            groups = resp.json() if resp.status_code == 200 else None
        except Exception as e:
            return Retryable(f"group list: {type(e).__name__}")
        if not isinstance(groups, list):
            return Retryable(f"group list: {resp.status_code}")
        names = {str(g["subject"]).strip().casefold(): g["id"] for g in groups
                 if isinstance(g, dict) and g.get("subject") and str(g.get("id", "")).endswith("@g.us")}
        self._groups[instance] = (time.monotonic(), names)
        return names.get(want, "")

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

    async def _post(self, url: str, payload: dict, timeout=httpx.USE_CLIENT_DEFAULT, method: str = "POST") -> SendResult:
        try:
            resp = await self._http.request(method, url, json=payload, headers=self._headers, timeout=timeout)
        except Exception as e:  # never surface exception text: keep logs free of secrets
            return Retryable(f"network error: {type(e).__name__}")
        try:
            body = resp.json()
        except ValueError:
            body = None
        return classify_evolution(resp.status_code, body)
