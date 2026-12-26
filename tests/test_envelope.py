import json
import uuid

import pytest
from pydantic import ValidationError

from notifier.envelope import TelegramEnvelope as Envelope, WhatsAppEnvelope, parse_envelope


def body(**overrides):
    data = {
        "id": str(uuid.uuid4()),
        "version": 1,
        "notification_platform": "telegram",
        "recipient": {"chat_id": -1001234567890},
        "text": "<b>hi</b>",
        "parse_mode": "HTML",
    }
    data.update(overrides)
    return json.dumps(data).encode()


def test_valid_envelope():
    env = Envelope.model_validate_json(body())
    assert env.recipient.chat_id == -1001234567890
    assert env.parse_mode == "HTML"
    assert env.disable_notification is False


def test_optional_fields_absent():
    data = json.loads(body())
    del data["parse_mode"]
    env = Envelope.model_validate_json(json.dumps(data))
    assert env.parse_mode is None


@pytest.mark.parametrize(
    "overrides",
    [
        {"version": 2},
        {"notification_platform": "email"},
        {"text": ""},
        {"text": "   \n "},
        {"text": "x" * 4097},
        {"parse_mode": "Markdown"},
        {"recipient": {"chat_id": "abc"}},
        {"recipient": {"chat_id": 1, "extra": 1}},
        {"id": "not-a-uuid"},
        {"unknown_field": 1},
    ],
)
def test_invalid_envelopes(overrides):
    with pytest.raises(ValidationError):
        Envelope.model_validate_json(body(**overrides))


@pytest.mark.parametrize("raw", [b"\xff\xfe", b"[]", b"not json", b""])
def test_non_envelope_bodies(raw):
    with pytest.raises(ValidationError):
        Envelope.model_validate_json(raw)


def test_max_length_text_ok():
    assert len(Envelope.model_validate_json(body(text="x" * 4096)).text) == 4096


def wa_body(**overrides):
    data = {"id": str(uuid.uuid4()), "version": 1, "notification_platform": "whatsapp",
            "type": "whatsapp_text", "sender": "reminder_engine", "recipient": {"to": "120363295648424210@g.us"}, "text": "*hi*"}
    data.update(overrides)
    return json.dumps(data).encode()


@pytest.mark.parametrize("to, expected", [
    ("120363295648424210@g.us", "120363295648424210@g.us"),
    ("919876543210", "919876543210"),
    ("+919876543210", "919876543210"),
])
def test_whatsapp_recipient_ok(to, expected):
    env = parse_envelope(wa_body(recipient={"to": to}))
    assert isinstance(env, WhatsAppEnvelope)
    assert env.recipient.to == expected
    assert env.recipient_key() == expected


@pytest.mark.parametrize("to", [
    "1234567", "1234567890123456", "+91 98765-43210", "abc", "12345@g.com",
    "@g.us", "919876543210@s.whatsapp.net", "",
])
def test_whatsapp_recipient_rejected(to):
    with pytest.raises(ValidationError):
        parse_envelope(wa_body(recipient={"to": to}))


@pytest.mark.parametrize("overrides", [
    {"text": ""}, {"text": "  \n"}, {"text": "x" * 65537}, {"parse_mode": "HTML"},
    {"recipient": {"to": "919876543210", "x": 1}}, {"type": None}, {"type": "voice"}, {"sender": None}, {"sender": "other"},
])
def test_whatsapp_invalid(overrides):
    with pytest.raises(ValidationError):
        parse_envelope(wa_body(**overrides))


DOC = {"type": "whatsapp_document", "file_url": "https://files.test/a/report.xlsx?sig=1", "file_name": "report.xlsx"}


def test_whatsapp_document_ok():
    env = parse_envelope(wa_body(**DOC))
    assert (env.type, env.file_url, env.file_name, env.text) == (DOC["type"], DOC["file_url"], "report.xlsx", "*hi*")
    assert parse_envelope(env.model_dump_json()) == env  # what the test route publishes parses back
    text = parse_envelope(wa_body())
    assert parse_envelope(text.model_dump_json()) == text and text.file_url is None


@pytest.mark.parametrize("overrides", [
    {**DOC, "file_url": None}, {**DOC, "file_name": None}, {**DOC, "file_name": ""},
    {**DOC, "file_url": "ftp://files.test/a.xlsx"}, {**DOC, "file_url": "https://files.test/a b.xlsx"},
    {**DOC, "file_url": "report.xlsx"}, {**DOC, "text": ""},
    {**DOC, "type": "whatsapp_text"}, {**DOC, "type": "whatsapp_voice"}, {"file_name": "report.xlsx"},
])
def test_whatsapp_document_invalid(overrides):
    with pytest.raises(ValidationError):
        parse_envelope(wa_body(**overrides))


B64 = {"type": "whatsapp_document", "file_base64": "JVBERi0xLjQK", "file_name": "Auction.pdf"}


def test_whatsapp_document_as_base64():
    env = parse_envelope(wa_body(**B64))
    assert (env.file_base64, env.file_name, env.file_url) == ("JVBERi0xLjQK", "Auction.pdf", None)
    assert parse_envelope(env.model_dump_json()) == env


@pytest.mark.parametrize("overrides", [
    {**B64, "file_url": DOC["file_url"]},  # both: one or the other
    {**B64, "file_name": None}, {**B64, "file_base64": ""},
    {**B64, "type": "whatsapp_text"}, {"file_base64": "JVBERi0xLjQK"},
])
def test_whatsapp_document_as_base64_invalid(overrides):
    with pytest.raises(ValidationError):
        parse_envelope(wa_body(**overrides))


def test_whatsapp_type_is_required():
    with pytest.raises(ValidationError):
        parse_envelope(json.dumps({k: v for k, v in json.loads(wa_body()).items() if k != "type"}))
    assert parse_envelope(wa_body(type="whatsapp_voice")).type == "whatsapp_voice"


def test_whatsapp_sender_defaults_to_reminder_engine():
    assert parse_envelope(json.dumps({k: v for k, v in json.loads(wa_body()).items() if k != "sender"})).sender == "reminder_engine"
    assert parse_envelope(wa_body(sender="puja")).sender == "puja"


def test_whatsapp_long_text_ok():
    assert len(parse_envelope(wa_body(text="x" * 65536)).text) == 65536


def test_parse_envelope_picks_telegram():
    env = parse_envelope(body())
    assert isinstance(env, Envelope)
    assert env.recipient_key() == "-1001234567890"


@pytest.mark.parametrize("channel", ["email", None])
def test_parse_envelope_unknown_channel(channel):
    with pytest.raises(ValidationError):
        parse_envelope(body(notification_platform=channel))


def test_old_channel_field_rejected():
    data = json.loads(body())
    data["channel"] = data.pop("notification_platform")
    with pytest.raises(ValidationError):
        parse_envelope(json.dumps(data))


def test_unknown_platform_rejected():
    with pytest.raises(ValidationError):
        parse_envelope(body(notification_platform="sms"))


def _wa(**over):
    import json as _j
    import uuid as _u
    data = {"id": str(_u.uuid4()), "version": 1, "notification_platform": "whatsapp", "type": "whatsapp_text",
            "recipient": {"to": "919876543210"}, "text": "hi"}
    data.update(over)
    return _j.dumps({k: v for k, v in data.items() if v is not None})


def test_new_whatsapp_fields_parse():
    from notifier.envelope import parse_envelope
    e = parse_envelope(_wa(mention=["919876543210"], quoted_id="Q1", result_queue="ceebuild.wa.results.x1", ref="42",
                           recipient={"to": "group:CEEBUILD ORDERS"}))
    assert e.mention == ["919876543210"] and e.quoted_id == "Q1" and e.ref == "42"
    assert e.recipient.group_name == "CEEBUILD ORDERS"


def test_delete_needs_message_id_and_no_text():
    import pytest as _p
    from pydantic import ValidationError
    from notifier.envelope import parse_envelope
    assert parse_envelope(_wa(type="whatsapp_delete", text=None, message_id="M1")).message_id == "M1"
    for bad in (_wa(type="whatsapp_delete", message_id="M1"), _wa(type="whatsapp_delete", text=None),
                _wa(message_id="M1"), _wa(text=None), _wa(type="whatsapp_voice", mention=["919876543210"]),
                _wa(type="whatsapp_voice", quoted_id="Q"), _wa(result_queue="bad queue"), _wa(mention=["12"])):
        with _p.raises(ValidationError):
            parse_envelope(bad)


def test_result_target_from_an_invalid_body():
    from notifier.envelope import result_target
    assert result_target('{"id": "a", "ref": "7", "result_queue": "q.1", "junk": 1}') == ("a", "7", "q.1")
    assert result_target('{"result_queue": "bad queue"}') == (None, None, None)
    assert result_target(b"not json") == (None, None, None)
