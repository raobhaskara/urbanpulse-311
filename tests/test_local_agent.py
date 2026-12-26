"""Exercise the local assistant without a model download or an Ollama server."""

from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from urbanpulse_311.agent.config import AgentConfig


@pytest.fixture(autouse=True)
def clean_settings(monkeypatch):
    for field in AgentConfig.model_fields:
        monkeypatch.delenv(f"URBANPULSE_AI_{field.upper()}", raising=False)


def test_default_settings():
    settings = AgentConfig.from_env()
    assert settings.provider == "ollama"
    assert settings.model == "qwen3:4b"
    assert settings.endpoint == "http://127.0.0.1:11434"
    assert settings.max_tokens == 512
    assert settings.temperature == 0.2
    assert settings.think is False


@pytest.mark.parametrize("key,value", [
    ("PROVIDER", "bedrock"),
    ("ENDPOINT", "http://example.org:11434"),
    ("MODEL", " "),
    ("MAX_TOKENS", "-100"),
    ("MAX_TOKENS", "2049"),
    ("TEMPERATURE", "1.5"),
    ("THINK", "maybe"),
])
def test_invalid_settings(monkeypatch, key, value):
    monkeypatch.setenv(f"URBANPULSE_AI_{key}", value)
    with pytest.raises(ValidationError) as error:
        AgentConfig.from_env()
    assert error.value.errors()[0]["loc"] == (key.lower(),)


@pytest.fixture
def client():
    pytest.importorskip("strands", reason="Install the optional ai group for agent tests")
    with patch("ollama.AsyncClient") as factory:
        factory.return_value.chat = AsyncMock()
        yield factory


async def response(text, reason="stop", **usage):
    from ollama import ChatResponse

    yield ChatResponse(
        model="qwen3:4b", message={"role": "assistant", "content": text},
        done=True, done_reason=reason, **usage,
    )


def test_answer_and_usage(client, monkeypatch, capsys):
    from urbanpulse_311.agent import __main__ as cli

    monkeypatch.setenv("URBANPULSE_AI_MAX_TOKENS", "256")
    monkeypatch.setenv("URBANPULSE_AI_ENDPOINT", "http://localhost:11435")
    monkeypatch.setenv("URBANPULSE_AI_TEMPERATURE", "0.1")
    monkeypatch.setenv("URBANPULSE_AI_THINK", "false")
    chat = client.return_value.chat
    chat.return_value = response('{"answer":"Saved progress."}', prompt_eval_count=95, eval_count=32)
    with patch.object(cli, "perf_counter", side_effect=[1.0, 6.06]):
        cli.main()
    assert client.call_args.args[0] == "http://localhost:11435"
    chat.assert_awaited_once()
    request = chat.await_args.kwargs
    assert request["model"] == "qwen3:4b"
    system = next(m["content"] for m in request["messages"] if m["role"] == "system")
    assert "SQLite checkpoint stores that watermark" in system
    assert request["options"]["num_predict"] == 256
    assert request["options"]["temperature"] == 0.1
    assert request["think"] is False
    assert "answer" in request["format"]["required"]
    output = capsys.readouterr().out
    assert "Answer: Saved progress." in output
    assert "Response time: 5.06 seconds" in output
    assert "Input tokens:  95" in output and "Output tokens: 32" in output
    assert "Total tokens:  127" in output


def test_missing_usage(client, capsys):
    from urbanpulse_311.agent.__main__ import main

    client.return_value.chat.return_value = response('{"answer":"Example."}')
    main()
    assert capsys.readouterr().out.count("unavailable") == 3


@pytest.mark.parametrize("case,message", [
    ("offline", "Cannot reach Ollama"),
    ("length", "Output limit reached"),
    ("invalid", "incomplete or invalid answer"),
])
def test_failure_messages(client, capsys, case, message):
    from urbanpulse_311.agent.__main__ import main

    chat = client.return_value.chat
    if case == "offline":
        chat.side_effect = ConnectionError("private details")
    else:
        chat.return_value = response("partial text", "length" if case == "length" else "stop")
    with pytest.raises(SystemExit, match=message):
        main()
    chat.assert_awaited_once()
    assert "partial text" not in capsys.readouterr().out
