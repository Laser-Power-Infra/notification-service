import asyncio
import logging
from collections import OrderedDict
from collections.abc import Hashable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from pydantic import ValidationError

from notifier.envelope import AnyEnvelope, parse_envelope, result_target
from notifier.results import Ok, Permanent, Retryable, SendResult

log = logging.getLogger("notifier")


@dataclass(frozen=True)
class Ack:
    pass


@dataclass(frozen=True)
class Retry:
    attempt: int  # attempt number the republished copy will carry
    reason: str


@dataclass(frozen=True)
class Drop:
    reason: str


Action = Ack | Retry | Drop


def decide(result: SendResult, attempt: int, max_retries: int) -> Action:
    if isinstance(result, Ok):
        return Ack()
    if isinstance(result, Permanent):
        return Drop(result.reason)
    if attempt <= max_retries:
        return Retry(attempt + 1, result.reason)
    return Drop(f"retries exhausted: {result.reason}")


def parse_attempt(headers: Mapping[str, Any]) -> int:
    try:
        n = int(headers.get("x-attempt", 1))
    except (TypeError, ValueError, OverflowError):
        return 1
    return n if n >= 1 else 1


class RecentIds:
    def __init__(self, maxsize: int):
        self._maxsize = maxsize
        self._ids: OrderedDict[Hashable, None] = OrderedDict()

    def __contains__(self, key: Hashable) -> bool:
        return key in self._ids

    def add(self, key: Hashable) -> None:
        self._ids[key] = None
        self._ids.move_to_end(key)
        if len(self._ids) > self._maxsize:
            self._ids.popitem(last=False)


def _summarize(e: ValidationError) -> str:
    # loc + msg only: never echo input values (could be large or personal data).
    return "; ".join(f"{'.'.join(map(str, err['loc'])) or 'body'}: {err['msg']}" for err in e.errors()[:3])


class Handler:
    """Validates, dedups, rate-limits and sends one message; returning means "ack", raising means "requeue"."""

    def __init__(self, senders: dict, limiters: dict, publisher, *, max_retries: int = 12,
                 dedup_size: int = 10_000, max_inline_wait: float = 60.0, sleep=asyncio.sleep):
        self._senders = senders
        self._limiters = limiters
        self._publisher = publisher
        self._max_retries = max_retries
        self._max_inline_wait = max_inline_wait
        self._sleep = sleep
        # ponytail: in-memory dedup, lost on restart; persist in SQLite in phase 2.
        self._sent = RecentIds(dedup_size)
        self._inflight: set[UUID] = set()

    async def handle(self, body: bytes, headers: Mapping[str, Any]) -> None:
        attempt = parse_attempt(headers)
        try:
            env = parse_envelope(body)
        except ValidationError as e:
            reason = f"invalid envelope: {_summarize(e)}"
            if b'"channel"' in body:  # most likely producer mistake after the field rename
                reason += ' (field "channel" was renamed to "notification_platform")'
            _log("dropped", None, None, None, attempt, reason)
            id, ref, queue = result_target(body)
            await self._result(queue, id, ref, "failed", error=reason)
            return

        platform, key = env.notification_platform, env.recipient_key()
        kind = getattr(env, "type", None)  # whatsapp_text / _voice / _document; None for Telegram
        if platform not in self._senders:
            _log("dropped", env.id, platform, key, attempt, f"{platform} not configured", type=kind)
            await self._result_for(env, "failed", error=f"{platform} not configured")
            return

        if env.id in self._sent or env.id in self._inflight:
            _log("duplicate", env.id, platform, key, attempt, type=kind)
            return

        self._inflight.add(env.id)
        try:
            result = await self._send(env)
            action = decide(result, attempt, self._max_retries)
            if isinstance(action, Ack):
                self._sent.add(env.id)
                _log("sent", env.id, platform, key, attempt, message_id=result.message_id, type=kind)
                await self._result_for(env, "sent", message_id=result.message_id)
            elif isinstance(action, Retry):
                await self._publisher.retry(body, headers, action.attempt)
                _log("retry", env.id, platform, key, attempt, action.reason, type=kind)
            else:
                _log("dropped", env.id, platform, key, attempt, action.reason, type=kind)
                await self._result_for(env, "failed", error=action.reason)
        finally:
            self._inflight.discard(env.id)

    async def _result_for(self, env: AnyEnvelope, status: str, *, message_id: str | None = None,
                          error: str | None = None) -> None:
        await self._result(getattr(env, "result_queue", None), str(env.id), getattr(env, "ref", None), status,
                           message_id=message_id, error=error, to=env.recipient_key())

    async def _result(self, queue: str | None, id: str | None, ref: str | None, status: str, *,
                      message_id: str | None = None, error: str | None = None, to: str | None = None) -> None:
        """Tell the publisher the final outcome. Best effort: a lost result never fails or repeats the send."""
        if not queue:
            return
        payload = {"id": id, "ref": ref, "status": status, "message_id": message_id, "error": error, "to": to}
        try:
            await self._publisher.result(queue, payload)
        except Exception as e:  # type only: keep logs free of payload data
            log.warning("notification", extra={"fields": {"outcome": "result_not_published", "id": id,
                                                          "error": type(e).__name__}})

    async def _send(self, env: AnyEnvelope) -> SendResult:
        sender = self._senders[env.notification_platform]
        limiter = self._limiters[limiter_key(env)]
        await limiter.acquire(env.recipient_key())
        result = await sender.send(env)
        if (isinstance(result, Retryable) and result.retry_after is not None
                and result.retry_after <= self._max_inline_wait):
            await self._sleep(result.retry_after)
            await limiter.acquire(env.recipient_key())
            result = await sender.send(env)
        return result


def limiter_key(env: AnyEnvelope) -> str:
    # WhatsApp is limited per sending number, so Puja's messages do not slow the Reminder Engine's.
    if env.notification_platform == "whatsapp":
        return f"whatsapp:{env.sender}"
    return env.notification_platform


def _log(outcome: str, id: UUID | None, platform: str | None, recipient: str | None, attempt: int,
         error: str | None = None, *, message_id: str | None = None, type: str | None = None) -> None:
    fields = {"outcome": outcome, "id": id, "platform": platform, "recipient": recipient, "attempt": attempt}
    if type:
        fields["type"] = type
    if error:
        fields["error"] = error
    if message_id:
        fields["message_id"] = message_id
    log.info("notification", extra={"fields": fields})
