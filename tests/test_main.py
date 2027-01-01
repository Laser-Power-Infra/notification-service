import asyncio

import aio_pika
import pytest

from notifier.config import Settings
from notifier.main import build_senders, run


async def test_run_starts_without_platform_and_warns(monkeypatch, caplog):
    s = Settings(amqp_url="amqp://nowhere:1/", telegram_bot_token=None,
                 evolution_url=None, evolution_api_key=None, evolution_instance=None)

    async def no_broker(url):
        raise ConnectionError("stop here")

    monkeypatch.setattr(aio_pika, "connect_robust", no_broker)
    with pytest.raises(ConnectionError, match="stop here"):
        await run(s, stop=asyncio.Event())
    assert "no platform configured" in caplog.text


def test_build_senders_gives_each_whatsapp_number_its_own_limiter():
    s = Settings(amqp_url="amqp://x/", telegram_bot_token=None, evolution_url="http://evo",
                 evolution_api_key="k", evolution_instance="reminder-bot", evolution_instance_puja="Puja")
    senders, limiters = build_senders(s, None)
    assert set(senders) == {"whatsapp"}
    assert set(limiters) == {"whatsapp:reminder_engine", "whatsapp:puja", "whatsapp:md_sir_ai", "whatsapp:avirup",
                             "whatsapp:hr"}
    assert limiters["whatsapp:reminder_engine"] is not limiters["whatsapp:puja"]
