"""Exercise the assistant with Streamlit's in-process runner and no provider requests."""

from pathlib import Path
import sys
from unittest.mock import Mock

import pytest
from streamlit.testing.v1 import AppTest

APP = Path(__file__).resolve().parents[1] / "dashboard/app.py"


def test_optional_agent_unavailable(monkeypatch):
    monkeypatch.setitem(sys.modules, "urbanpulse_311.agent.analytics", None)
    page = AppTest.from_file(str(APP.parent / "views/assistant.py"), default_timeout=25).run()
    assert not page.exception and not page.chat_input
    assert "optional AI dependencies" in page.info[0].value


@pytest.fixture
def assistant(monkeypatch, tmp_path):
    pytest.importorskip("strands")
    from urbanpulse_311.agent import analytics, config

    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("URBANPULSE_DASHBOARD_MODE", "local")
    monkeypatch.setenv("URBANPULSE_AI_PROVIDER", "openai")
    monkeypatch.setenv("OPENAI_API_KEY", "mock-credential")
    monkeypatch.setattr(config, "ENV_FILE", tmp_path / ".env")
    run = Mock(side_effect=lambda q, **kw: analytics.AnalyticsResult(
        question=q, status="answer", message="17 loaded requests."))
    monkeypatch.setattr(analytics, "run_analytics", run)
    app = AppTest.from_file(str(APP), default_timeout=25).run()
    app.switch_page("views/assistant.py").run()
    assert not app.exception and app.title[0].value == "AI Assistant"
    run.assert_not_called()
    return app, run


def test_question_and_rerun(assistant):
    app, run = assistant
    app.chat_input[0].set_value("How many requests?").run()
    app.run()
    assert not app.exception and len(app.chat_message) == 2
    assert app.text[-1].value == "17 loaded requests."
    app.button[-1].click().run()
    assert not app.chat_message
    run.assert_called_once_with("How many requests?", history=[], monitoring=True)


def test_chat_history_and_reset(assistant):
    from urbanpulse_311.agent.analytics import AnalyticsResult

    app, run = assistant
    run.side_effect = lambda q, **kw: AnalyticsResult(question=q, status="answer", message="BROOKLYN")
    app.chat_input[0].set_value("Which borough led in December 2026?").run()
    app.chat_input[0].set_value("What about November?").run()
    assert not app.exception and len(app.chat_message) == 4
    assert run.call_args.kwargs["history"][0]["message"] == "BROOKLYN"
    app.toggle[0].set_value(True).run()
    assert len(app.metric) == 8 and run.call_count == 2
    app.button[-1].click().run()
    assert not app.chat_message
    app.chat_input[0].set_value("What about November?").run()
    assert run.call_count == 3 and run.call_args.kwargs == {"history": [], "monitoring": True}


def test_suggestion_and_safe_error(assistant):
    app, run = assistant
    run.side_effect = RuntimeError("private details")
    draft = "Which day had the most requests?"
    assert len(app.selectbox) == 3
    for menu in (1, 2):
        app.selectbox[menu].select_index(0).run()
        assert not app.exception and app.chat_input[0].proto.value == app.selectbox[menu].options[0]
    app.selectbox[0].select(draft).run()
    assert not app.exception and app.chat_input[0].proto.value == draft
    run.assert_not_called()
    app.chat_input[0].set_value(draft + " In 2026").run()
    app.run()
    run.assert_called_once_with(draft + " In 2026", history=[], monitoring=True)
    assert not app.selectbox
    assert app.error and not app.exception
    assert "private details" not in app.text[-1].value


def test_show_full_list(assistant):
    from urbanpulse_311.agent.analytics import AnalyticsResult, QueryResult

    app, run = assistant
    run.side_effect = lambda q, **kw: AnalyticsResult(question=q, status="answer", message="121 names",
        result=QueryResult(columns=["agency_name"], rows=[[f"Agency {i}"] for i in range(121)],
                           truncated=False, coverage="Loaded records only."))
    app.chat_input[0].set_value("List all agency names").run()
    assert not app.exception and len(app.dataframe[0].value) == 121


def test_history_bound_and_truncation(assistant):
    from urbanpulse_311.agent.analytics import AnalyticsResult, QueryResult

    app, run = assistant
    app.session_state["gold_chat_history"] = [
        {"question": str(i), "status": "answer", "message": "answer"} for i in range(10)
    ]
    run.side_effect = lambda q, **kw: AnalyticsResult(
        question=q, status="answer", message="Partial results.",
        result=QueryResult(columns=["agency"], rows=[["A"]], truncated=True,
                           coverage="Loaded records only."))
    app.chat_input[0].set_value("Next question").run()
    assert not app.exception and len(app.chat_message) == 20
    assert "More rows matched" in app.warning[0].value
    history = app.session_state["gold_chat_history"]
    assert len(history) == 10 and history[0]["question"] == "1"
    app.run()
    run.assert_called_once()


def test_missing_key(assistant, monkeypatch):
    app, run = assistant
    monkeypatch.delenv("OPENAI_API_KEY")
    app.run()
    assert app.warning and not app.chat_input and not app.exception
    run.assert_not_called()


def test_borough_chart_and_reset(assistant):
    from urbanpulse_311.agent.analytics import AnalyticsResult, QueryResult

    app, run = assistant
    run.side_effect = lambda q, **kw: AnalyticsResult(
        question=q, status="answer", message="Two boroughs.",
        result=QueryResult(columns=["borough", "requests"], rows=[["BRONX", 1234], ["QUEENS", 5678]],
                           truncated=False, coverage="Loaded records only."))
    app.chat_input[0].set_value("How many requests did each borough receive?").run()
    assert not app.exception and app.dataframe and app.get("vega_lite_chart")
    assert not app.metric and not app.code
    app.button[0].click().run()
    assert len(app.selectbox) == 3 and not app.chat_message
    run.assert_called_once()


@pytest.mark.parametrize("rows", [[[17]], []])
def test_execution_summary(assistant, rows):
    from urbanpulse_311.agent.analytics import AnalyticsResult, QueryResult

    app, run = assistant
    run.side_effect = lambda q, **kw: AnalyticsResult(
        question=q, status="answer", message="Loaded results.", provider="openai", model="demo-model",
        tools=["get_gold_metadata", "execute_gold_sql"], gold_models=["mart_daily_requests"],
        sql="SELECT total_requests FROM gold.mart_daily_requests",
        result=QueryResult(columns=["total_requests"], rows=rows, truncated=False,
                           coverage="Loaded records only."),
        elapsed_seconds=1.25, input_tokens=1200, output_tokens=20, total_tokens=1220)
    app.chat_input[0].set_value("How many requests?").run()
    assert not app.metric and not app.code and not app.expander
    app.toggle[0].set_value(True).run()
    assert not app.exception
    run.assert_called_once()
    assert [m.value for m in app.metric] == ["1.25 s", "1,200", "20", "1,220"]
    assert [e.label for e in app.expander] == ["Tool activity · 2 completed", "View SQL"]
    assert "mart_daily_requests" in app.code[0].value
    captions = " ".join(c.value for c in app.caption)
    assert "demo-model" in captions and "Loaded records only" in captions
    if rows:
        assert app.dataframe[0].value.iloc[0, 0] == 17
    else:
        assert not app.dataframe and "No rows" in app.info[0].value


def test_proposed_sql_is_not_success(assistant):
    from urbanpulse_311.agent.analytics import AnalyticsResult

    app, run = assistant
    run.side_effect = lambda q, **kw: AnalyticsResult(
        question=q, status="error", message="Unsupported query.", tools=["get_gold_metadata"],
        sql="SELECT * FROM gold.mart_daily_requests", gold_models=["mart_daily_requests"])
    app.chat_input[0].set_value("Show all records").run()
    app.toggle[0].set_value(True).run()
    assert not app.exception and not app.dataframe
    assert [e.label for e in app.expander] == ["Tool activity · 1 completed", "View proposed SQL"]
    assert app.metric[-1].value == "—"


def test_failure_evidence_toggle(assistant):
    from urbanpulse_311.agent.analytics import AnalyticsResult

    app, run = assistant
    question = app.selectbox[2].options[0]
    tools = ["get_failed_runs", "get_run_failure_details"]
    run.side_effect = lambda q, **kw: AnalyticsResult(
        question=q, status="answer", message="Check the initial date.", tools=tools,
        observations=[{"tool": name, "data": {"step": i}} for i, name in enumerate(tools)])
    app.selectbox[2].select(question).run()
    run.assert_not_called()
    app.chat_input[0].set_value(question).run()
    assert not app.exception and not app.json and not app.metric
    assert app.text[-1].value == "Check the initial date."
    app.toggle[0].set_value(True).run()
    assert not app.exception and len(app.json) == 2 and not app.code
    assert [item.value for item in app.json] == ['{"step": 0}', '{"step": 1}']
    app.toggle[0].set_value(False).run()
    assert not app.json
    run.assert_called_once_with(question, history=[], monitoring=True)
