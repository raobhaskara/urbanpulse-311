"""Shared Strands provider selection and the tool-free example."""

import os
import re

from openai import APIConnectionError, APIError, APIStatusError, APITimeoutError
from strands.types.exceptions import ContextWindowOverflowException, ModelThrottledException

from pydantic import BaseModel, ConfigDict, Field
from strands import Agent
from strands.models.ollama import OllamaModel
from strands.models.openai import OpenAIModel

from .config import AgentConfig, usable_key

SYSTEM_PROMPT = (
    "You are the UrbanPulse 311 data reliability assistant. "
    "Answer in two short sentences, at most 45 words total. "
    "Use plain language. Never claim to have inspected live data or runs. "
    "Explain this UrbanPulse design: the watermark is the latest accepted source update "
    "timestamp. The SQLite checkpoint stores that watermark alongside the observation "
    "ID and extraction bounds for recovery. Explicitly describe that relationship. "
    "Return only the final answer in the JSON answer field."
)


class AgentError(RuntimeError):
    """Expected provider or configuration failure."""


class Reply(BaseModel):
    model_config = ConfigDict(extra="forbid")
    answer: str = Field(min_length=1)


class ChatModel(OpenAIModel):
    """Omit the optional tools field on turns with no registered tools."""

    def format_request(self, *args, **kwargs) -> dict:
        request = super().format_request(*args, **kwargs)
        if request.get("tools") == []:
            del request["tools"]
        return request


def require_reply(model: OllamaModel | OpenAIModel) -> None:
    schema = Reply.model_json_schema()
    if isinstance(model, OpenAIModel):
        params = dict(model.get_config()["params"])
        params["response_format"] = {
            "type": "json_schema",
            "json_schema": {"name": "reply", "strict": True, "schema": schema},
        }
        model.update_config(params=params)
    else:
        options = model.get_config()["additional_args"]
        model.update_config(additional_args={**options, "format": schema})


def create_model(*, structured_reply: bool = False, config: AgentConfig | None = None) -> OllamaModel | OpenAIModel:
    config = config or AgentConfig.from_env()
    if config.provider == "openai":
        key = os.getenv("OPENAI_API_KEY", "")
        if not key.strip():
            raise AgentError("Set OPENAI_API_KEY before using OpenAI.")
        if not usable_key(key):
            raise AgentError("OPENAI_API_KEY contains whitespace, quotes or invalid characters. Re-enter it.")
        model = ChatModel(
            client_args={"base_url": "https://api.openai.com/v1", "max_retries": 0},
            model_id=config.model,
            params={"max_completion_tokens": config.max_tokens, "store": False},
            stream=False,
        )
    else:
        model = OllamaModel(
            host=config.endpoint,
            model_id=config.model,
            max_tokens=config.max_tokens,
            temperature=config.temperature,
            additional_args={"think": config.think},
            ollama_client_args={"trust_env": False, "follow_redirects": False},
        )
    if structured_reply:
        require_reply(model)
    return model


def rejection_detail(error: APIStatusError) -> str:
    """Show only a short, redacted JSON message when explicitly requested."""
    try:
        payload = error.response.json()
    except ValueError:
        return "Non-JSON response. Check network or proxy settings."
    if isinstance(payload, dict):
        payload = payload.get("error", payload)
    message = payload.get("message") if isinstance(payload, dict) else None
    if not isinstance(message, str) or not message.strip():
        return "No JSON error message supplied."
    key = os.getenv("OPENAI_API_KEY")
    if key:
        message = message.replace(key, "[redacted]")
    message = re.sub(r"(?i)(?:bearer\s+|sk-|org-|proj_|https?://)\S+|[\w.-]+@[\w.-]+|[\w-]{32,}",
                     "[redacted]", message)
    return " ".join(message.split())[:350]


def openai_failure(error: APIStatusError) -> str:
    """Keep provider messages private unless local diagnostics are enabled."""
    hints = {
        400: "Request rejected.",
        401: "Authentication failed. Check OPENAI_API_KEY.",
        403: "Check project permissions and model access.",
        404: "Check the model name and project access.",
        429: "Check the project's usage limits and credits.",
    }
    hint = hints.get(error.status_code, "Check OpenAI service status and project settings.")
    if error.code in ("insufficient_quota", "credit_balance_exhausted", "organization_spend_limit_exceeded"):
        hint = "Check API credits and spending limits before retrying."
    elif error.code == "rate_limit_exceeded":
        hint = "Rate limit reached. Wait before retrying."
    details = ""
    if error.status_code == 400:
        message = str(error).lower()
        for field in ("response_format", "json_schema", "max_completion_tokens",
                      "tools", "store", "temperature", "reasoning_effort", "model"):
            if re.search(rf"\b{field}\b", message):
                details += f" mentions={field}"
                break
        if "billing" in message or "credit balance" in message:
            hint = "Check API project billing and credits."
        request_id = error.response.headers.get("x-request-id", "")
        if re.fullmatch(r"req_[a-zA-Z0-9_-]{8,100}", request_id):
            details += f" request_id={request_id}"
    if error.code in ("invalid_json_schema", "model_not_found", "unsupported_parameter",
                      "unsupported_value", "invalid_api_key", "insufficient_quota",
                      "credit_balance_exhausted", "organization_spend_limit_exceeded",
                      "rate_limit_exceeded", "invalid_request_error", "empty_array",
                      "invalid_value", "invalid_parameter", "invalid_type"):
        details += f" {error.code}"
    if error.param in ("model", "response_format", "response_format.json_schema",
                       "max_completion_tokens", "store", "tools", "messages", "stream_options"):
        details += f" parameter={error.param}"
    if error.status_code == 400:
        if os.getenv("URBANPULSE_AI_DIAGNOSTICS") == "1":
            hint += " Local diagnostic: " + rejection_detail(error)
        else:
            hint += " Set URBANPULSE_AI_DIAGNOSTICS=1 for a redacted diagnostic."
    return f"OpenAI HTTP {error.status_code}{details}. {hint}"


def ask(agent: Agent, question: str):
    """Keep raw provider errors and authentication details out of terminal output."""
    try:
        return agent(question)
    except APITimeoutError:
        raise AgentError("OpenAI request timed out. Check connectivity.") from None
    except APIConnectionError:
        raise AgentError("Cannot connect to api.openai.com. Check DNS, proxy and TLS settings.") from None
    except APIStatusError as error:
        raise AgentError(openai_failure(error)) from None
    except ModelThrottledException as error:
        if isinstance(error.__cause__, APIStatusError):
            raise AgentError(openai_failure(error.__cause__)) from None
        raise AgentError("Provider limit reached. Check quota and rate limits.") from None
    except ContextWindowOverflowException:
        raise AgentError("Model context limit exceeded. Reduce the input.") from None
    except APIError:
        raise AgentError("OpenAI SDK error. No usable HTTP status was provided.") from None


def create_agent() -> Agent:
    model = create_model(structured_reply=True)
    return Agent(model=model, system_prompt=SYSTEM_PROMPT, callback_handler=None)
