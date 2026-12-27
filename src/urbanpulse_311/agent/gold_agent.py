"""Demonstrate one model-selected Gold metadata lookup with the selected provider."""

import json
from time import perf_counter

from pydantic import ValidationError
from strands import Agent
from strands.hooks import AfterToolCallEvent, BeforeModelCallEvent
from strands.models.ollama import OllamaModel
from strands.types.exceptions import MaxTokensReachedException

from .__main__ import print_metrics
from .local_agent import AgentError, Reply, ask, create_model, require_reply
from .tools.metadata import get_gold_metadata

QUESTION = "Which Gold table and columns should I use to count requests received in December 2026?"
PROMPT = (
    "You are a tool caller. Respond immediately with a get_gold_metadata tool call. "
    "When you have the tool result, return only one sentence naming the daily mart, "
    "date filter and aggregation. No SQL or commentary."
)


def main() -> None:
    try:
        model = create_model()
        suffix = " /no_think" if isinstance(model, OllamaModel) else ""
        agent = Agent(model=model, tools=[get_gold_metadata],
                      system_prompt=PROMPT + suffix, callback_handler=None)
    except AgentError as exc:
        raise SystemExit(str(exc)) from None
    except ValidationError:
        raise SystemExit("Invalid AI settings. Check your local configuration.") from None

    calls = 0
    verified = False

    def limit_calls(event: BeforeModelCallEvent) -> None:
        nonlocal calls
        calls += 1
        if calls > 2:
            event.cancel = "Metadata demo allows two model calls."

    def show_lookup(event: AfterToolCallEvent) -> None:
        nonlocal verified
        use = event.tool_use
        print(f"Tool: {use['name']} arguments={use['input']}", flush=True)
        verified = False
        if use["name"] != "get_gold_metadata" or use["input"] or event.result["status"] != "success":
            return
        catalog = json.loads(event.result["content"][0]["text"])
        if "error" in catalog:
            print(catalog["error"], flush=True)
            return
        print("Gold models:", ", ".join(catalog["tables"]), flush=True)
        # Only constrain the final answer after the model has requested a tool.
        require_reply(model)
        verified = True

    agent.hooks.add_callback(BeforeModelCallEvent, limit_calls)
    agent.hooks.add_callback(AfterToolCallEvent, show_lookup)
    print(f"Question: {QUESTION}", flush=True)
    started = perf_counter()
    try:
        result = ask(agent, "Use get_gold_metadata now. " + QUESTION + suffix)
    except AgentError as exc:
        raise SystemExit(str(exc)) from None
    except ConnectionError:
        raise SystemExit("Cannot reach Ollama. Check the local endpoint.") from None
    except MaxTokensReachedException:
        raise SystemExit("Output limit reached. No complete recommendation.") from None
    elapsed = perf_counter() - started
    if not verified or calls != 2 or not str(result).strip():
        raise SystemExit("No completed metadata lookup and answer. Recommendation withheld.")
    try:
        reply = Reply.model_validate_json(str(result))
    except ValidationError:
        raise SystemExit("Invalid final response. Recommendation withheld.") from None
    print(f"Model recommendation: {reply.answer}")
    print("Grain check: For the daily mart, use SUM(total_requests). COUNT counts days.")
    print("Coverage: Loaded records only. No request count was queried.")
    print_metrics(result, elapsed)


if __name__ == "__main__":
    from .config import load_cli_settings

    load_cli_settings()
    main()
