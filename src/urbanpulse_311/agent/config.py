"""Read local agent settings from the process environment."""

import os
from typing import Literal, Self

from pydantic import BaseModel, Field, HttpUrl, field_validator


class AgentConfig(BaseModel):
    provider: Literal["ollama"] = "ollama"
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
        return cls.model_validate(settings)
