"""Ask one data engineering question from the terminal."""

from time import perf_counter

from pydantic import ValidationError
from strands.types.exceptions import MaxTokensReachedException

from .local_agent import AgentError, Reply, ask, create_agent


def main() -> None:
    question = "What is the difference between a watermark and a checkpoint in incremental ingestion?"
    try:
        agent = create_agent()
    except AgentError as exc:
        raise SystemExit(str(exc)) from None
    except ValidationError as exc:
        errors = exc.errors(include_input=False)
        details = "; ".join(f"{e['loc'][0]}: {e['msg']}" for e in errors)
        raise SystemExit(f"Invalid AI settings: {details}") from None
    print(f"Question: {question}", flush=True)
    started = perf_counter()
    try:
        result = ask(agent, question)
    except AgentError as exc:
        raise SystemExit(str(exc)) from None
    except ConnectionError:
        raise SystemExit(
            "Cannot reach Ollama. Start Ollama and check URBANPULSE_AI_ENDPOINT."
        ) from None
    except MaxTokensReachedException:
        raise SystemExit("Output limit reached. Try a shorter question or request a briefer answer.") from None
    elapsed = perf_counter() - started
    try:
        reply = Reply.model_validate_json(str(result))
    except ValidationError:
        raise SystemExit("Model returned an incomplete or invalid answer. Please retry.") from None
    print(f"Answer: {reply.answer}")
    print_metrics(result, elapsed)


def print_metrics(result, elapsed: float) -> None:
    # This provider substitutes zero for missing counts. Both texts are nonempty.
    usage = getattr(result.metrics, "accumulated_usage", None) or {}
    inputs = usage.get("inputTokens") or None
    outputs = usage.get("outputTokens") or None
    total = usage.get("totalTokens") if inputs and outputs else None
    print(f"\nResponse time: {elapsed:.2f} seconds")
    print(f"Input tokens:  {inputs or 'unavailable'}")
    print(f"Output tokens: {outputs or 'unavailable'}")
    print(f"Total tokens:  {total or 'unavailable'}")


if __name__ == "__main__":
    from .config import load_cli_settings

    load_cli_settings()
    main()
