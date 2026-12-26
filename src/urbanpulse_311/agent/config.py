"""Read local agent settings from the process environment."""

import os
from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, Field, HttpUrl, field_validator

ENV_FILE = Path(__file__).resolve().parents[3] / ".env"


def load_cli_settings() -> None:
    """Load only the agent's settings when launching a terminal example."""
    from dotenv import dotenv_values

    for name, value in dotenv_values(ENV_FILE, interpolate=False, encoding="utf-8-sig").items():
        if value and name.startswith(("URBANPULSE_AI_", "URBANPULSE_OPENAI_", "URBANPULSE_OLLAMA_")):
            os.environ.setdefault(name, value)
        elif name == "OPENAI_API_KEY" and value:
            # A malformed key left in PowerShell must not shadow the saved key.
            if not usable_key(os.getenv(name, "")):
                os.environ[name] = value


def usable_key(key: str) -> bool:
    return bool(key and key.isascii() and key.isprintable() and not any(c in key for c in " \"'"))


class AgentConfig(BaseModel):
    provider: Literal["ollama", "openai"] = "ollama"
    model: str = Field(default="qwen3:4b", min_length=1)
    endpoint: str = "http://127.0.0.1:11434"
    max_tokens: int = Field(default=512, ge=1, le=2048)
    temperature: float = Field(default=0.2, ge=0, le=1)
    think: bool = False

    @field_validator("endpoint")
    @classmethod
    def local_endpoint(cls, value: str) -> str:
        url = HttpUrl(value)
        if (url.host not in {"localhost", "127.0.0.1", "[::1]"}
                or url.username or url.password or url.path != "/" or url.query or url.fragment):
            raise ValueError("Use a local Ollama base URL without credentials or paths.")
        return str(url).rstrip("/")

    @classmethod
    def from_env(cls) -> Self:
        settings = {}
        for field in cls.model_fields:
            value = os.getenv(f"URBANPULSE_AI_{field.upper()}")
            if value is not None:
                settings[field] = value.strip()
        if settings.get("provider") == "openai":
            settings["model"] = os.getenv("URBANPULSE_OPENAI_MODEL", "gpt-5.4-mini").strip()
            settings.pop("endpoint", None)
            settings.setdefault("max_tokens", "1024")
        else:
            for key in ("model", "endpoint"):
                value = os.getenv(f"URBANPULSE_OLLAMA_{key.upper()}")
                if value is not None:
                    settings[key] = value.strip()
        return cls.model_validate(settings)
