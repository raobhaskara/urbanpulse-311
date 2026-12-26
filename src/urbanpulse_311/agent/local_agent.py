"""Build a tool-free Strands agent backed by local Ollama."""

from pydantic import BaseModel, Field
from strands import Agent
from strands.models.ollama import OllamaModel

from .config import AgentConfig

SYSTEM_PROMPT = (
    "You are the UrbanPulse 311 data reliability assistant. "
    "Answer in two short sentences, at most 45 words total. "
    "Use plain language. Never claim to have inspected live data or runs. "
    "Explain this UrbanPulse design: the watermark is the latest accepted source update "
    "timestamp. The SQLite checkpoint stores that watermark alongside the observation "
    "ID and extraction bounds for recovery. Explicitly describe that relationship. "
    "Return only the final answer in the JSON answer field."
)


class Reply(BaseModel):
    answer: str = Field(min_length=1)


def create_agent() -> Agent:
    config = AgentConfig.from_env()
    model = OllamaModel(
        host=config.endpoint,
        model_id=config.model,
        max_tokens=config.max_tokens,
        temperature=config.temperature,
        additional_args={"think": config.think, "format": Reply.model_json_schema()},
        ollama_client_args={"trust_env": False, "follow_redirects": False},
    )
    return Agent(model=model, system_prompt=SYSTEM_PROMPT, callback_handler=None)
