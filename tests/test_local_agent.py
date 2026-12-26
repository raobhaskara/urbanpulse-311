"""Exercise the local assistant without a model download or an Ollama server."""

from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from urbanpulse_311.agent.config import AgentConfig


@pytest.fixture(autouse=True)
def clean_settings(monkeypatch):
    monkeypatch.delenv("URBANPULSE_AI_DIAGNOSTICS", raising=False)
    for name in ("OPENAI_API_KEY", "URBANPULSE_OPENAI_MODEL", "URBANPULSE_OLLAMA_MODEL",
                 "URBANPULSE_OLLAMA_ENDPOINT"):
        monkeypatch.delenv(name, raising=False)
    for field in AgentConfig.model_fields:
        monkeypatch.delenv(f"URBANPULSE_AI_{field.upper()}", raising=False)


def test_cli_env_file(monkeypatch, tmp_path):
    pytest.importorskip("dotenv")
    import os
    from urbanpulse_311.agent import config

    path = tmp_path / ".env"
    path.write_text("OPENAI_API_KEY=fake-key\nURBANPULSE_AI_PROVIDER=openai\nUNRELATED=value\n")
    monkeypatch.setattr(config, "ENV_FILE", path)
    monkeypatch.setenv("OPENAI_API_KEY", " bad key ")
    monkeypatch.setenv("URBANPULSE_AI_PROVIDER", "ollama")
    monkeypatch.delenv("UNRELATED", raising=False)
    config.load_cli_settings()
    assert os.environ["OPENAI_API_KEY"] == "fake-key"
    assert AgentConfig.from_env().provider == "ollama"
    assert "UNRELATED" not in os.environ


def test_default_settings():
    settings = AgentConfig.from_env()
    assert settings.provider == "ollama"
    assert settings.model == "qwen3:4b"
    assert settings.endpoint == "http://127.0.0.1:11434"
    assert settings.max_tokens == 512
    assert settings.temperature == 0.2
    assert settings.think is False


def test_switch_provider(monkeypatch):
    monkeypatch.setenv("URBANPULSE_AI_MODEL", "legacy")
    monkeypatch.setenv("URBANPULSE_OLLAMA_MODEL", "local")
    monkeypatch.setenv("URBANPULSE_AI_PROVIDER", "openai")
    assert AgentConfig.from_env().model == "gpt-5.4-mini"
    monkeypatch.setenv("URBANPULSE_OPENAI_MODEL", "custom")
    assert AgentConfig.from_env().model == "custom"
    monkeypatch.setenv("URBANPULSE_AI_PROVIDER", "ollama")
    assert AgentConfig.from_env().model == "local"


def test_no_openai_key(client, monkeypatch):
    from urbanpulse_311.agent.local_agent import AgentError, create_model

    monkeypatch.setenv("URBANPULSE_AI_PROVIDER", "openai")
    with pytest.raises(AgentError, match="OPENAI_API_KEY"):
        create_model()


def test_openai_question(client, monkeypatch, capsys):
    from openai.types.chat import ChatCompletion
    from urbanpulse_311.agent.__main__ import main

    monkeypatch.setenv("URBANPULSE_AI_PROVIDER", "openai")
    monkeypatch.setenv("OPENAI_API_KEY", "offline-example")
    with patch("openai.AsyncOpenAI") as factory:
        create = AsyncMock(return_value=ChatCompletion(
            id="test", created=1, model="gpt-5.4-mini", object="chat.completion",
            choices=[dict(index=0, finish_reason="stop", message=dict(
                role="assistant", content='{"answer":"Saved progress."}'))],
            usage=dict(prompt_tokens=20, completion_tokens=5, total_tokens=25)))
        factory.return_value.__aenter__.return_value.chat.completions.create = create
        main()
        create.assert_awaited_once()
        assert "tools" not in create.await_args.kwargs
        assert create.await_args.kwargs["response_format"]["type"] == "json_schema"
    assert "Answer: Saved progress." in capsys.readouterr().out


@pytest.mark.parametrize("status,code,param,expected", [
    (400, "invalid_json_schema", "response_format", "parameter=response_format"),
    (400, None, None, "mentions=tools"),
    (403, "private", "private", "project permissions"),
    (404, "model_not_found", "model", "model_not_found"),
    (429, "insufficient_quota", None, "API credits"),
])
def test_safe_openai_error(client, status, code, param, expected):
    import httpx
    from openai import APIStatusError
    from unittest.mock import Mock
    from urbanpulse_311.agent.local_agent import AgentError, ask

    response = httpx.Response(status, request=httpx.Request("POST", "https://example.org"))
    error = APIStatusError("private body mentions tools", response=response,
                           body={"code": code, "param": param})
    with pytest.raises(AgentError) as caught:
        ask(Mock(side_effect=error), "question")
    message = str(caught.value)
    assert f"HTTP {status}" in message and expected in message and "private" not in message


def test_local_diagnostic(client, monkeypatch):
    import httpx
    from openai import APIStatusError
    from urbanpulse_311.agent.local_agent import openai_failure

    monkeypatch.setenv("OPENAI_API_KEY", "fake-key")
    body = {"error": {"message": "Invalid header fake-key sk-example", "other": "private"}}
    response = httpx.Response(400, request=httpx.Request("POST", "https://example.org"), json=body)
    error = APIStatusError("private", response=response, body=body)
    assert "Invalid header" not in openai_failure(error)
    monkeypatch.setenv("URBANPULSE_AI_DIAGNOSTICS", "1")
    result = openai_failure(error)
    assert "Invalid header" in result
    assert all(secret not in result for secret in ("fake-key", "sk-example", "private"))


def test_openai_gold(client, monkeypatch, tmp_path, capsys):
    import duckdb
    from openai.types.chat import ChatCompletion
    from urbanpulse_311.agent.gold_agent import main

    monkeypatch.setenv("URBANPULSE_AI_PROVIDER", "openai")
    monkeypatch.setenv("OPENAI_API_KEY", "offline-example")
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    (tmp_path / "silver").mkdir()
    with duckdb.connect(str(tmp_path / "silver" / "nyc311.duckdb")) as db:
        db.execute("create schema gold")
        db.execute("create table gold.mart_daily_requests(request_date date, total_requests bigint)")

    def completion(reason, **message):
        return ChatCompletion(id="test", created=1, model="gpt-5.4-mini", object="chat.completion",
            choices=[dict(index=0, finish_reason=reason, message=dict(role="assistant", **message))],
            usage=dict(prompt_tokens=20, completion_tokens=5, total_tokens=25))

    with patch("openai.AsyncOpenAI") as factory:
        create = AsyncMock(side_effect=[
            completion("tool_calls", tool_calls=[dict(id="lookup", type="function",
                function=dict(name="get_gold_metadata", arguments="{}"))]),
            completion("stop", content='{"answer":"Sum daily totals."}'),
        ])
        factory.return_value.__aenter__.return_value.chat.completions.create = create
        main()
        first, second = create.await_args_list
        assert factory.call_args.kwargs["base_url"] == "https://api.openai.com/v1"
        assert first.kwargs["model"] == "gpt-5.4-mini"
        assert first.kwargs["max_completion_tokens"] == 1024
        assert first.kwargs["store"] is False
        assert [t["function"]["name"] for t in first.kwargs["tools"]] == ["get_gold_metadata"]
        assert second.kwargs["response_format"]["json_schema"]["strict"]
        assert "request_date" in str(second.kwargs["messages"])
    output = capsys.readouterr().out
    assert "Sum daily totals." in output and "offline-example" not in output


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


async def lookup():
    from ollama import ChatResponse

    call = {"function": {"name": "get_gold_metadata", "arguments": {}}}
    yield ChatResponse(model="qwen3:4b", done=True, done_reason="stop",
                       message={"role": "assistant", "content": "", "tool_calls": [call]},
                       prompt_eval_count=10, eval_count=5)


@pytest.mark.parametrize("case", ["success", "missing", "skipped", "repeat"])
def test_gold_lookup(client, monkeypatch, tmp_path, capsys, case):
    import duckdb
    from urbanpulse_311.agent.gold_agent import main

    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    if case != "missing":
        (tmp_path / "silver").mkdir()
        with duckdb.connect(str(tmp_path / "silver" / "nyc311.duckdb")) as db:
            db.execute("create schema gold")
            db.execute("create table gold.mart_daily_requests(request_date date, total_requests bigint)")
    chat = client.return_value.chat
    answer = response('{"answer":"Use the daily mart."}', prompt_eval_count=20, eval_count=6)
    if case == "skipped":
        chat.side_effect = [answer]
    elif case == "repeat":
        chat.side_effect = [lookup(), lookup()]
    else:
        chat.side_effect = [lookup(), answer]
    if case == "success":
        main()
        output = capsys.readouterr().out
        assert "Tool: get_gold_metadata arguments={}" in output
        assert "Model recommendation: Use the daily mart." in output
        assert "SUM(total_requests)" in output
        assert "Total tokens:  41" in output
        first, second = chat.await_args_list
        assert "format" not in first.kwargs
        assert "answer" in second.kwargs["format"]["required"]
        assert [t["function"]["name"] for t in first.kwargs["tools"]] == ["get_gold_metadata"]
        assert any(m["role"] == "tool" and "request_date" in m["content"]
                   for m in second.kwargs["messages"])
    else:
        with pytest.raises(SystemExit, match="withheld"):
            main()
        assert "Model recommendation:" not in capsys.readouterr().out
