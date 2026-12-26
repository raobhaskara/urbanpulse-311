# Phase 10.1 · Ask a local data engineering question

This terminal example asks Qwen3 to explain watermarks and checkpoints. The Strands agent has no tools, database access or Dagster connection. It cannot inspect a pipeline run. Ollama serves the model on the same computer. No AWS account or inference service is needed.

## Run from the repository root

Use Python 3.12, uv and a running Ollama server. Check the installed models first. Run `ollama pull qwen3:4b` only if the model is missing. Downloading the model requires network access.

```powershell
ollama list
uv sync --locked --group ai
uv run --locked --group ai python -m urbanpulse_311.agent
```

The optional group installs the [Strands Ollama provider](https://strandsagents.com/latest/documentation/docs/user-guide/concepts/model-providers/ollama/) and Pydantic. The lockfile pins the resolved versions. A plain project sync can remove optional packages, so include `--group ai` when running this example.

Python executes [__main__.py](../src/urbanpulse_311/agent/__main__.py). The agent sends one fixed question and the system prompt to the model provider. The provider translates them into an Ollama chat request. Strands collects the reply and [usage metrics](https://strandsagents.com/latest/documentation/docs/user-guide/observability-evaluation/metrics/). There are no tool calls or follow-up requests in this example.

### Example observed on Windows

```text
Question: What is the difference between a watermark and a checkpoint in incremental ingestion?
Answer: The watermark marks the latest accepted source update timestamp. The checkpoint stores this watermark with the observation ID and extraction bounds for recovery.

Response time: 9.25 seconds
Input tokens:  121
Output tokens: 33
Total tokens:  154
```

An earlier answer incorrectly separated checkpoints from source timestamps. The system prompt now supplies the relationship verified in [the checkpoint schema](../src/urbanpulse_311/storage/checkpoints.py). The agent explains that supplied fact without querying SQLite. Pydantic validates the answer's shape. It cannot guarantee factual accuracy. Timing and wording can vary.

## Configure without editing Python

Defaults work without a file. To try a different limit, copy the template once, change `URBANPULSE_AI_MAX_TOKENS` to `256` in the local copy and run the commands below. Existing shell variables can override file values. Keep credentials outside the repository and synced folders.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
uv run --locked --group ai --env-file .env python -c "from urbanpulse_311.agent.config import AgentConfig; print(AgentConfig.from_env().max_tokens)"
uv run --locked --group ai --env-file .env python -m urbanpulse_311.agent
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `URBANPULSE_AI_PROVIDER` | `ollama` | Only accepted provider |
| `URBANPULSE_AI_MODEL` | `qwen3:4b` | Use a locally downloaded model shown by `ollama list` |
| `URBANPULSE_AI_ENDPOINT` | `http://127.0.0.1:11434` | Local Ollama base URL without an API path |
| `URBANPULSE_AI_MAX_TOKENS` | `512` | Output ceiling from 1 to 2,048. Shorter answers finish sooner. |
| `URBANPULSE_AI_TEMPERATURE` | `0.2` | Sampling setting from 0 to 1 |
| `URBANPULSE_AI_THINK` | `false` | Request disabled thinking where supported |

The tested model reported only `true` in its supported [thinking settings](https://docs.ollama.com/capabilities/thinking). Passing `false` does not prove that thinking stopped. Earlier unconstrained requests exhausted 128 and 192 tokens. Asking for one JSON field produced a complete answer. The current default cap is 512.

## Read the code in execution order

The package [__init__.py](../src/urbanpulse_311/agent/__init__.py) contains only a description. Importing the package does not start inference.

### 1. Read settings in [config.py](../src/urbanpulse_311/agent/config.py)

| Expression | What it does |
| --- | --- |
| `import os` | Gives Python access to the process environment. uv loads the file when requested. |
| `Literal`, `Self` | Restrict the provider name and describe the class returned by the factory. |
| `AgentConfig(BaseModel)` | Declares typed fields and the defaults listed above. |
| `Field(..., ge=..., le=...)` | Enforces inclusive bounds. The model name also needs at least one character. |
| `@field_validator("endpoint")` | Runs the URL check when an endpoint is supplied. |
| `HttpUrl(value)` | Parses an HTTP or HTTPS URL. The following condition rejects other hosts, credentials, paths, queries and fragments. |
| `rstrip("/")` | Removes the trailing slash from the base URL. |
| `@classmethod` and `from_env(cls)` | Let callers construct settings directly on the class. |
| `for field in cls.model_fields` | Visits only the six declared settings. |
| `os.getenv(...)` | Converts a field name such as `max_tokens` to the prefixed uppercase environment key and looks it up. |
| `if value is not None` | Leaves missing fields at their defaults and strips whitespace from supplied values. |
| `cls.model_validate(settings)` | Converts strings to Python types and rejects invalid settings before inference. |

### 2. Build the agent in [local_agent.py](../src/urbanpulse_311/agent/local_agent.py)

| Expression | What it does |
| --- | --- |
| `SYSTEM_PROMPT` | Sets the assistant's role, requests two short sentences and supplies context for the word watermark. |
| `Reply(BaseModel)` | Requires an answer string with at least one character. |
| `create_agent()` | Loads validated configuration and constructs a new agent for this invocation. |
| `OllamaModel(host=..., model_id=...)` | Selects the local service and model explicitly. |
| `max_tokens`, `temperature` | Set Ollama's generation budget and sampling behavior. |
| `additional_args` | Sends the thinking preference and the JSON schema generated by `Reply.model_json_schema()`. |
| `ollama_client_args` | Disables environment proxy settings and HTTP redirects for the local client. |
| `Agent(..., callback_handler=None)` | Supplies the provider and instructions and suppresses automatic streaming output. |

### 3. Execute and measure in [__main__.py](../src/urbanpulse_311/agent/__main__.py)

| Expression | What it does |
| --- | --- |
| `if __name__ == "__main__"` | Calls `main()` only when the module is executed. |
| `question` | Holds the fixed question. Change this line to experiment with another concept. |
| `agent = create_agent()` | Builds the client. A validation error reports the affected field without echoing the input value. |
| `print(..., flush=True)` | Displays the question before waiting for the answer. |
| `started = perf_counter()` | Starts a monotonic timer immediately before the call. |
| `result = agent(question)` | Runs the Strands loop and waits for the response. |
| `except ConnectionError` | Exits with instructions to check Ollama and the endpoint. |
| `except MaxTokensReachedException` | Stops without printing a partial response or automatically retrying. |
| `elapsed = perf_counter() - started` | Measures the call including model loading if needed. It excludes interpreter startup and agent construction. |
| `Reply.model_validate_json(str(result))` | Parses and checks the generated JSON. Invalid output ends the run with a short message. |
| `print(...reply.answer)` | Prints the validated text once. |
| `accumulated_usage` | Reads the provider's input and output counts. They include request and response formatting. |
| `inputs`, `outputs`, `total` | Treat zero counts as unavailable for this nonempty exchange because the adapter substitutes zero for missing data. Report the total only with both counts. |
| Final four print calls | Show elapsed seconds to two decimal places and the three counts, with missing metrics marked unavailable. |

## Offline verification

After installing the locked AI group, run the tests from the repository root.

```powershell
uv run --locked --offline --group ai python -m pytest tests/test_local_agent.py -v
```

The [tests](../tests/test_local_agent.py) replace Ollama's asynchronous client with a mock. Strands still builds requests and reads synthetic streamed responses. A mocked clock makes the elapsed-time assertion repeatable. The tests cover invalid settings, response parsing, missing usage, connection failure and token exhaustion. Without Strands, eight configuration cases run and five SDK cases skip. The default pipeline CI excludes the optional group.
