from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

_REQUIRED = {
    "telegram": ("telegram_bot_token",),
    "whatsapp": ("evolution_url", "evolution_api_key", "evolution_instance"),
}


class ApiSettings(BaseSettings):
    # hide_input_in_errors: validation errors would otherwise echo env values, including secrets.
    # env_ignore_empty: compose passes blank values for platforms that are not set up.
    model_config = SettingsConfigDict(hide_input_in_errors=True, env_ignore_empty=True)

    amqp_url: str | None = None
    telegram_bot_token: SecretStr | None = None
    evolution_url: str | None = None
    evolution_api_key: SecretStr | None = None
    evolution_instance: str | None = None  # sender "reminder_engine"
    evolution_instance_puja: str | None = None  # sender "puja"; optional
    evolution_instance_md_sir_ai: str | None = None  # sender "md_sir_ai"; optional
    evolution_instance_avirup: str | None = None  # sender "avirup"; optional
    evolution_instance_hr: str | None = None  # sender "hr"; optional
    log_level: str = "INFO"
    # Browser origins allowed to call the API (the Evolution Manager's "My Endpoints" panel), comma-separated.
    cors_origins: str = "http://127.0.0.1:6026,http://localhost:6026,http://127.0.0.1:8080,http://localhost:8080"

    def missing_for(self, platform: str) -> list[str]:
        return [name.upper() for name in _REQUIRED[platform] if getattr(self, name) is None]

    def configured_platforms(self) -> list[str]:
        return [p for p in _REQUIRED if not self.missing_for(p)]

    def evolution_instances(self) -> dict[str, str | None]:
        """WhatsApp envelope sender -> Evolution instance name (None if that sender is not set up)."""
        return {"reminder_engine": self.evolution_instance, "puja": self.evolution_instance_puja,
                "md_sir_ai": self.evolution_instance_md_sir_ai, "avirup": self.evolution_instance_avirup,
                "hr": self.evolution_instance_hr}


class Settings(ApiSettings):
    amqp_url: str
    prefetch: int = Field(10, ge=1)
    retry_interval_seconds: float = Field(5.0, gt=0)
    max_retries: int = Field(12, ge=0)
    telegram_rate_per_sec: float = Field(25.0, gt=0)
    whatsapp_rate_per_sec: float = Field(2.0, gt=0)
    rate_per_recipient_interval: float = Field(1.0, gt=0)
    # Armouring dashboard enquiry follow-up replies (notifier/replies.py); off unless both are set.
    dashboard_inbound_url: str | None = None
    dashboard_job_secret: SecretStr | None = None
    replies_every_seconds: float = Field(30.0, gt=0)
