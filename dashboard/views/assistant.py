"""Session-local Gold conversation. Only explicit submissions invoke the agent."""

import os

import streamlit as st

try:
    from urbanpulse_311.agent.analytics import run_analytics
    from urbanpulse_311.agent.config import AgentConfig, load_cli_settings, usable_key
except ImportError:
    st.info("AI Assistant requires the optional AI dependencies. Start the dashboard locally with")
    st.code("uv run --locked --group ai streamlit run dashboard/app.py", language="powershell")
    st.stop()

try:
    load_cli_settings()
    settings = AgentConfig.from_env()
except (OSError, ValueError):
    st.error("Check the local AI configuration and restart Streamlit.")
    st.stop()


def show_details(exchange: dict, developer: bool) -> None:
    """Render the saved exchange without calling a provider or opening DuckDB."""
    result = exchange.get("result")
    if result is not None:
        import pandas as pd

        rows = result["rows"]
        count = len(rows)
        st.caption(f'Query result · {count:,} {"row" if count == 1 else "rows"} returned')
        if rows:
            frame = pd.DataFrame(rows, columns=result["columns"])
            # DuckDB permits repeated column labels, while Streamlit requires unique names.
            if not frame.columns.is_unique:
                frame.columns = [f"{i}. {name}" for i, name in enumerate(frame.columns, 1)]
            formats = {col: st.column_config.NumberColumn(format="localized")
                       for col in frame.select_dtypes(include="number")}
            st.dataframe(frame, hide_index=True, width="stretch", column_config=formats,
                         height=min(350, 40 + 35 * count))
            if (2 <= count <= 10 and len(frame.columns) == 2 and frame.columns[0] == "borough"
                    and frame.columns[1] in formats and frame["borough"].is_unique):
                st.bar_chart(frame, x="borough", y=frame.columns[1], color="#00796D", height=230)
        else:
            st.info("No rows matched this query in the loaded data.")
        if result["truncated"]:
            st.warning("Only part of the result is shown.")
        st.caption(f'{result["coverage"]} Some dates may be missing or incomplete.')

    if not developer or "elapsed_seconds" not in exchange:
        return
    st.caption("Execution summary · " + " · ".join([
        {"openai": "OpenAI", "ollama": "Ollama"}.get(exchange.get("provider"), "Provider unavailable"),
        exchange.get("model") or "Model unavailable",
    ]))
    duration, *tokens = st.columns(4)
    duration.metric("Response time", f'{exchange["elapsed_seconds"]:.2f} s', border=True)
    for column, kind in zip(tokens, ("input", "output", "total")):
        value = exchange.get(f"{kind}_tokens")
        column.metric(f"{kind.title()} tokens", "—" if value is None else f"{value:,}", border=True)

    tools = exchange.get("tools", [])
    with st.expander(f"Tool activity · {len(tools)} completed"):
        if not tools:
            st.caption("No tool completed for this question.")
        for index, name in enumerate(tools, 1):
            st.markdown(f"**{index}.** `{name}` · Completed")
            if name == "get_gold_metadata":
                st.caption("Gold models · " + ", ".join(exchange["gold_models"]))
            elif name == "execute_gold_sql" and result is not None:
                st.caption(f'{len(result["rows"]):,} rows returned from DuckDB in read-only mode.')
        if exchange.get("sql") and result is None:
            st.caption("SQL was proposed. No successful query result was recorded.")
    if exchange.get("sql"):
        with st.expander("View SQL" if result is not None else "View proposed SQL"):
            st.caption("SQL submitted for validation. The tool rebuilds approved SQL and binds filter values locally.")
            st.code(exchange["sql"], language="sql")


key = "gold_chat_history"
if st.session_state.get("gold_chat_provider") != (settings.provider, settings.model):
    st.session_state[key] = []
    st.session_state["gold_chat_provider"] = (settings.provider, settings.model)
history = st.session_state[key]


def reset_chat() -> None:
    st.session_state[key] = []
    st.session_state.gold_prompt = ""
    st.session_state.business_question = None


def draft_question() -> None:
    st.session_state.gold_prompt = st.session_state.business_question or ""
    st.session_state.business_question = None


intro, controls, reset = st.columns([5, 1.6, 1.3], vertical_alignment="center")
intro.markdown("Explore NYC 311 requests by date, agency or borough.")
developer = controls.toggle("Developer mode", key="gold_developer")
reset.button("New chat", icon=":material/add_comment:", on_click=reset_chat, width="stretch")
cloud = settings.provider == "openai"
if developer:
    provider = "OpenAI" if cloud else "Ollama"
    st.badge(f"{provider} · {settings.model}", color="primary")
if cloud:
    if not usable_key(os.getenv("OPENAI_API_KEY", "")):
        st.warning("Set OPENAI_API_KEY in your local .env and restart Streamlit.")
        st.stop()
    st.caption("Sending a question uses paid OpenAI requests and shares recent context, catalog details and small results.")

suggestions = st.empty()
if not history:
    with suggestions.container(border=True):
        business, pipeline, quality = st.columns(3)
        business.selectbox("Business Analytics", [
            "How many service requests are available?",
            "Which day had the most requests?",
            "Which borough received the most complaints?",
            "List all unique agency names.",
            "Which five agencies received the most requests?",
            "What are the top ten complaint types?",
            "Which agency has the highest average resolution time?",
            "How many requests are currently open?",
            "How many requests are closed?",
            "What are the earliest and latest available request dates?",
            "Which borough has the most requests not marked Closed?",
            "How many requests did each borough receive?",
        ], index=None, placeholder="Choose a question to edit", key="business_question",
            on_change=draft_question)
        pipeline.selectbox("Pipeline Health · Coming soon", [
            "When was the last successful ingestion?",
            "Did any pipeline jobs fail today?",
            "Why did the last job fail?",
            "Show the last ten pipeline executions.",
            "When was Silver last refreshed?",
            "When were the Gold models last refreshed?",
            "Is the pipeline data stale?",
            "What is the current ingestion watermark?",
            "Are any historical partitions missing?",
            "Are any Bronze observations unprocessed?",
            "How long does incremental ingestion take?",
        ], index=None, placeholder="Preview planned questions")
        quality.selectbox("Data Quality · Coming soon", [
            "Are there any outstanding data quality issues?",
            "Which data quality checks failed?",
            "Which checks generated warnings?",
            "Why are closure date validations failing?",
            "How many records have invalid closure dates?",
            "Are there duplicate service request identifiers?",
            "Are any required fields missing?",
            "Did all dbt tests pass?",
            "Are Bronze and Silver records reconciled?",
            "When was the last successful data quality validation?",
        ], index=None, placeholder="Preview planned questions")
        st.caption("Edit a Business Analytics question below, then press Enter to send. The other categories are previews.")

typed = st.chat_input("Ask about NYC 311 or follow up…", key="gold_prompt", max_chars=1000)
question = (typed or "").strip()
if question:
    suggestions.empty()


def show_answer(exchange: dict) -> None:
    if exchange["status"] == "error":
        st.error("Analysis unavailable")
    elif exchange["status"] == "clarification":
        st.caption("Reply with the missing detail to continue.")
    if exchange["status"] != "error" or developer:
        st.text(exchange["message"])
    else:
        st.caption("Try a simpler question or check your connection.")
    show_details(exchange, developer)


for exchange in history:
    with st.chat_message("user"):
        st.text(exchange["question"])
    with st.chat_message("assistant", avatar=":material/auto_awesome:"):
        show_answer(exchange)

if question:
    with st.chat_message("user"):
        st.text(question)
    with st.chat_message("assistant", avatar=":material/auto_awesome:"):
        with st.spinner("Looking up NYC 311 records…"):
            try:
                reply = run_analytics(question, history=history.copy()) if history else run_analytics(question)
                exchange = reply.model_dump(mode="json")
            except Exception:
                exchange = {"question": question, "status": "error",
                            "message": "Could not complete the analysis. Check your provider and Gold database."}
        history.append(exchange)
        show_answer(exchange)
