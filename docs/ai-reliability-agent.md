# UrbanPulse 311 agent and tools

## Phase 10.3.5 · Choose a question

Choose a Business Analytics suggestion and edit it before pressing Enter.
Pipeline Health and Data Quality list planned questions only. Enable Developer
mode to inspect saved tool calls, SQL and usage across the current conversation.
The [dashboard walkthrough](streamlit-dashboard.md#ai-assistant) covers startup.

## Phase 10.3.2 · Ask from Streamlit

The [AI Assistant page](streamlit-dashboard.md#ai-assistant) uses the same function as
the CLI. Phase 10.3.3 adds the query result,
execution summary, completed tools and SQL to that exchange.

## Phase 10.3.4 · Follow-up questions

Streamlit passes session exchanges to `run_analytics(question, history=history)`.
Each call creates a fresh agent. The three most recent non-error turns supply
up to 500 characters of question, 600 of answer or clarification and 600 of SQL
per turn. Earlier result tables stay local. The model resolves references, so
check the filter values in the new SQL. Each analytical answer still requires a
fresh metadata lookup and restricted query. CLI invocations remain independent.

## Phase 10.3.1 · Reuse an analytics result

The terminal and dashboard call the same Python function.
The caller supplies process settings. The CLI loads the project .env before calling.
Running this example with OpenAI selected incurs API usage.

```python
from urbanpulse_311.agent.analytics import run_analytics

reply = run_analytics("Which day had the most requests?")
if reply.status == "answer":
    print(reply.result.columns, reply.result.rows)
print(reply.status, reply.message)
```

Each call starts a new Strands agent. The result is a Pydantic object.

- `status` is `answer`, `clarification` or `error`. Read `message` for display.
- `tools` lists successful calls in order. `gold_models` lists discovered models.
- `sql` is the proposal. A rejected proposal has no `result`. A successful query
  retains its columns, rows, truncation flag and coverage even if the final explanation fails.
- `provider`, `model`, `elapsed_seconds` and token counts support a usage summary.
  Missing counts are null. `reply.model_dump(mode="json")` produces a serializable
  dictionary for redisplay without repeating the model calls.

The CLI prints the question immediately and displays the trace when the call returns.
The CLI does not persist history or stream live progress.

## Phase 10.2.5 · Ask a Gold analytics question

Close writable DuckDB connections. With the provider configured below, run from the repository root.

```powershell
uv run --locked --group ai python -m urbanpulse_311.agent.analytics "How many requests were received in December 2026?"
```

Omit the question to type it at a prompt. Each invocation is independent. If asked for a year,
rerun with the complete question. OpenAI usage is billable and sends your question, catalog,
generated query and up to 100 result rows to OpenAI. Use only questions and results suitable
for that provider. Choose Ollama for local inference.

1. [analytics.py](../src/urbanpulse_311/agent/analytics.py) registers both tools. A Strands
   hook checks each proposed batch before execution. Parallel requests and SQL before a
   successful catalog lookup are blocked.
2. The model receives the catalog and proposes SQL. The terminal displays that proposal.
   The existing SQL tool validates it, rebuilds the query and binds values locally. A
   rejected query ends the run. Review the JSON column names and matching row positions.
3. The model receives the result for a final structured answer. Compare the answer with
   the returned numbers. The three-turn cap covers metadata, SQL and explanation.
   The original tool-free and metadata-only commands are unchanged.

For December, expect SUM(total_requests) on the daily mart and a date interval ending
before January 1. COUNT(*) on that mart measures represented dates. Check the first
and last dates as well as the day count. Missing dates, null totals and truncated
results must not be interpreted as zero. SQL validation restricts operations. The
choice of aggregation, date range, clarification and explanation still depends on the model.
Try “Which five agencies received the most requests in December 2026?” to exercise
fact-table grouping, sorting and a limit.

## Phase 10.2.4 · Choose OpenAI or Ollama

Run these commands in PowerShell from the repository root. Install the optional
group once with `uv sync --locked --group ai`. Create a dedicated [API key](https://platform.openai.com/api-keys).
Use the masked prompt below to keep the key out of command history and OneDrive.
The environment variable is available in plaintext to this shell and its child processes.

```powershell
$env:URBANPULSE_AI_PROVIDER = "openai"
$env:URBANPULSE_OPENAI_MODEL = "gpt-5.4-mini"
$env:URBANPULSE_AI_MAX_TOKENS = "1024"
$env:OPENAI_API_KEY = [System.Net.NetworkCredential]::new("", (Read-Host "OpenAI API key" -AsSecureString)).Password
uv run --locked --group ai python -c "from urbanpulse_311.agent.config import AgentConfig; c=AgentConfig.from_env(); print(c.provider, c.model, c.max_tokens)"
```

The configuration preview is offline. The following commands can incur API charges.
Run the first one separately to check authentication with a fixed question.

```powershell
uv run --locked --group ai python -m urbanpulse_311.agent
uv run --locked --group ai python -m urbanpulse_311.agent.gold_agent
```

The second command sends the question and, on a successful lookup, approved Gold
catalog names, types and definitions to OpenAI. It does not send request rows or
register the SQL executor. The model gets up to two turns. The token cap applies
per turn. Strands uses Chat Completions with storage disabled and requests a strict
JSON answer after tool selection. The SDK reads the key from the environment.
No automatic provider fallback occurs. To return to local execution in this session, run

```powershell
Remove-Item Env:OPENAI_API_KEY -ErrorAction SilentlyContinue
$env:URBANPULSE_AI_PROVIDER = "ollama"
$env:URBANPULSE_AI_MAX_TOKENS = "512"
```

Both agent CLIs automatically load AI settings from the repository .env. A saved OPENAI_API_KEY is plaintext and can sync with the folder. Keep it out of .env.example. Shell settings take precedence except for an empty or malformed shell key. The examples below assume Ollama
unless they invoke a standalone tool, which uses neither model.

## Phase 10.2.3 · Run a manual Gold query

Disconnect writable DuckDB clients. From the repository root, run this PowerShell example.
Omit `--env-file .env` if you use defaults without a local file. Ollama can be stopped.

```powershell
$query = @"
SELECT SUM(total_requests) AS requests, COUNT(*) AS represented_days
FROM gold.mart_daily_requests
WHERE request_date >= DATE '2026-12-01'
  AND request_date < DATE '2027-01-01'
"@
uv run --locked --group ai --env-file .env python -m urbanpulse_311.agent.tools.sql "$query"
```

The first value sums requests. The second counts represented dates. To cross-check, keep
the filter and use `SELECT COUNT(*) FROM gold.fct_311_requests`. Missing days and
partially loaded days can affect both totals. An empty sum can be null.

[sql.py](../src/urbanpulse_311/agent/tools/sql.py) uses SQLGlot to parse a single SELECT.
It builds fresh SQL using the metadata allowlist and passes filter values as parameters.
Use one schema-qualified Gold model, plain column names, simple aliases, COUNT(*),
COUNT(column), SUM, AVG, MIN or MAX. Filters support comparisons with strings, numbers
and DATE literals joined by AND or OR. Group by columns and order by columns or aliases.
Joins, subqueries, SELECT *, file readers and writes are outside the supported subset.

DuckDB opens read-only with external access disabled. Results include column names,
rows and a truncation flag. The SQL tool returns all matching rows unless SQL specifies
LIMIT. For lists use SELECT DISTINCT, for example
`SELECT DISTINCT agency_name FROM gold.fct_311_requests WHERE agency_name IS NOT NULL AND agency_name <> '' ORDER BY agency_name`.
The local result is held in memory. Prefer filtered or aggregate queries for large datasets.
The agent sends only columns, row count and coverage to the model for results over
100 rows or 12,000 serialized characters. The dashboard displays the full multirow result.
The CLI exits with a nonzero code on rejection. Try `SELECT COUNT(*) FROM main.silver_311_current`
to see a rejected query. The separate gold_agent demo remains metadata-only.

## Phase 10.2.2 · Watch Qwen3 call a tool

Start Ollama with the local Qwen3 model available and disconnect writable DuckDB clients.
From the repository root run

```powershell
uv run --locked --group ai --env-file .env python -m urbanpulse_311.agent.gold_agent
```

1. [gold_agent.py](../src/urbanpulse_311/agent/gold_agent.py) reuses the local model settings. The first model response can request a tool, so the Phase 10.1 JSON answer format is omitted.
2. `tools=[get_gold_metadata]` tells Qwen3 what it can request. Strands runs the Python function locally when Qwen3 asks. Empty arguments `{}` mean the model supplies no database path or SQL.
3. The after-tool hook prints the actual call and available model names. Strands sends the full metadata back to Qwen3 for its second turn. Only this turn uses the Pydantic answer schema. During CPU inference the terminal can pause between lines.
4. Check the recommendation against the catalog. For December 2026, sum daily totals from December 1 inclusive to January 1 exclusive. This demo cannot verify completeness or calculate a count. Elapsed time and reported tokens cover the whole exchange.

The CLI withholds answers for a skipped or unsuccessful lookup and stops before a third model call. A token limit before the tool line means no lookup was confirmed. A limit after the model list means the lookup succeeded but the answer was incomplete. Run the direct command below to troubleshoot database access.

## Phase 10.2.1 · Inspect the Gold catalog directly

From the repository root, with the optional AI group installed and the Windows dbt Gold models built, run the [metadata tool](../src/urbanpulse_311/agent/tools/metadata.py). Omit `--env-file .env` when using defaults without a local file.

```powershell
uv run --locked --group ai --env-file .env python -m urbanpulse_311.agent.tools.metadata
```

1. The Strands `@tool` decorator describes a callable. The module calls `get_gold_metadata()` directly. There is no LLM request or registration with the Phase 10.1 agent.
2. The tool opens the existing DuckDB file under the configured data root in read-only mode. It queries `information_schema.columns` for approved Gold models and closes the connection. If another writer holds the file, disconnect the writable client or wait for the job to finish.
3. The output pairs live names and types with reviewed Python descriptions. The grain explains what one row represents. Review `MODELS` and `MEANINGS` when dbt definitions change. Missing columns are omitted and newly added fields require review.
4. For requests received in December, clarify the year. Count fact rows by `request_date` or sum `total_requests` by date in the daily mart. Counting mart rows would count represented days. Catalog metadata alone cannot establish full coverage or give a request count.

Run `uv run --locked --offline --group ai python -m pytest tests/test_agent_metadata.py -v` to check filtering and error handling with disposable catalogs.

## Phase 10.1 · Ask a local data engineering question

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
| `URBANPULSE_AI_PROVIDER` | `ollama` | Choose ollama or openai |
| `URBANPULSE_OPENAI_MODEL` | `gpt-5.4-mini` | OpenAI model. Default token cap is 1024 unless explicitly set |
| `URBANPULSE_OLLAMA_MODEL`, `URBANPULSE_OLLAMA_ENDPOINT` | See below | Override the legacy local settings below |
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
