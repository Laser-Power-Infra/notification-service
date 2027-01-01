import json
import re
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (AfterValidator, BaseModel, ConfigDict, Field, StrictInt, TypeAdapter, field_validator,
                      model_validator)


def _not_blank(v: str) -> str:
    # Both APIs reject whitespace-only text; fail early with a clear reason.
    if not v.strip():
        raise ValueError("text must not be blank")
    return v


Sender = Literal["reminder_engine", "puja", "md_sir_ai", "avirup", "hr"]  # which WhatsApp number (Evolution instance) sends it

_WA_TO = re.compile(r"\+?\d{8,15}|\d+@g\.us|group:\S.{0,99}")
_WA_NUM = re.compile(r"\d{8,15}")
_QUEUE = r"^[A-Za-z0-9_.:\-]{1,200}$"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TelegramRecipient(_Strict):
    chat_id: StrictInt


class TelegramEnvelope(_Strict):
    id: UUID
    version: Literal[1]
    notification_platform: Literal["telegram"]
    recipient: TelegramRecipient
    text: Annotated[str, Field(min_length=1, max_length=4096), AfterValidator(_not_blank)]
    parse_mode: Literal["HTML", "MarkdownV2"] | None = None
    disable_notification: bool = False

    def recipient_key(self) -> str:
        return str(self.recipient.chat_id)


class WhatsAppRecipient(_Strict):
    to: str

    @field_validator("to")
    @classmethod
    def _check_to(cls, v: str) -> str:
        if not _WA_TO.fullmatch(v):
            raise ValueError("to must be a group id like 1203...@g.us, group:<group name>, or a phone number with country"
                             " code, digits only")
        return v.removeprefix("+")

    @property
    def group_name(self) -> str | None:
        """The name in "group:<name>" (resolved to the group id when the message is sent), else None."""
        return self.to[6:].strip() if self.to.startswith("group:") else None


class WhatsAppEnvelope(_Strict):
    id: UUID
    version: Literal[1]
    notification_platform: Literal["whatsapp"]
    # voice: the text is read out as a WhatsApp voice note; document: the file (file_url or file_base64) is sent, text is
    # its caption; delete: the message message_id that this sender sent to recipient.to is deleted for everyone (no text)
    type: Literal["whatsapp_text", "whatsapp_voice", "whatsapp_document", "whatsapp_delete"]
    sender: Sender = "reminder_engine"  # left out by the publisher = the reminder number, never a dropped message
    recipient: WhatsAppRecipient
    text: Annotated[str, Field(min_length=1, max_length=65536), AfterValidator(_not_blank)] | None = None
    file_url: Annotated[str, Field(pattern=r"^https?://\S+$", max_length=2048)] | None = None
    file_name: Annotated[str, Field(min_length=1, max_length=255)] | None = None  # shown in the chat, e.g. report.xlsx
    # The file itself, standard base64, instead of file_url: for a file that has no link anyone may open.
    file_base64: Annotated[str, Field(min_length=1)] | None = None
    # People tagged in a group (text / document): phone numbers with country code, digits only. The text should carry
    # "@<number>" for each, as WhatsApp shows the tag there.
    mention: list[Annotated[str, Field(pattern=_WA_NUM.pattern)]] = Field(default_factory=list, max_length=256)
    # Text only: reply quoting an earlier message this sender sent in the same chat (its WhatsApp message id).
    quoted_id: Annotated[str, Field(min_length=1, max_length=128)] | None = None
    # Delete only: the WhatsApp message id to delete for everyone.
    message_id: Annotated[str, Field(min_length=1, max_length=128)] | None = None
    # Optional: after the final outcome (sent or dropped) a result {id, ref, status, message_id, error} is published to
    # this queue (default exchange). ref is the publisher's own id for the message, returned as is.
    result_queue: Annotated[str, Field(pattern=_QUEUE)] | None = None
    ref: Annotated[str, Field(min_length=1, max_length=200)] | None = None

    @model_validator(mode="after")
    def _check_file(self):
        document = self.type == "whatsapp_document"
        files = (self.file_url is not None) + (self.file_base64 is not None)
        if document != (self.file_name is not None) or files != (1 if document else 0):
            raise ValueError("whatsapp_document needs file_name and one of file_url or file_base64; other types none of them")
        delete = self.type == "whatsapp_delete"
        if delete != (self.message_id is not None):
            raise ValueError("whatsapp_delete needs message_id; other types must not have it")
        if delete == (self.text is not None):
            raise ValueError("text is required (whatsapp_delete has none)")
        if self.mention and self.type not in ("whatsapp_text", "whatsapp_document"):
            raise ValueError("mention is only for whatsapp_text and whatsapp_document")
        if self.quoted_id is not None and self.type != "whatsapp_text":
            raise ValueError("quoted_id is only for whatsapp_text")
        return self

    def recipient_key(self) -> str:
        return self.recipient.to


AnyEnvelope = TelegramEnvelope | WhatsAppEnvelope
_adapter = TypeAdapter(Annotated[AnyEnvelope, Field(discriminator="notification_platform")])


def parse_envelope(body: bytes | str) -> AnyEnvelope:
    return _adapter.validate_json(body)


def result_target(body: bytes | str) -> tuple[str | None, str | None, str | None]:
    """(id, ref, result_queue) read leniently from a body that failed validation, so its publisher still hears back."""
    try:
        data = json.loads(body)
    except (ValueError, TypeError):
        return None, None, None
    if not isinstance(data, dict):
        return None, None, None
    queue = data.get("result_queue")
    if not isinstance(queue, str) or not re.fullmatch(_QUEUE, queue):
        return None, None, None
    pick = lambda k: data.get(k) if isinstance(data.get(k), str) and len(data.get(k)) <= 200 else None
    return pick("id"), pick("ref"), queue
