"""Real Strands loop and temporary DuckDB, with offline model turns."""

import json
from unittest.mock import AsyncMock, patch

import duckdb
import pytest

pytest.importorskip("strands")
from openai.types.chat import ChatCompletion
from urbanpulse_311.agent.analytics import AnalyticsResult, contextual_question, list_query, main, run_analytics

QUESTION = "How many requests were received in December 2026?"
SQL = """SELECT SUM(total_requests), COUNT(*) AS days, MIN(request_date), MAX(request_date)
FROM gold.mart_daily_requests
WHERE request_date >= DATE '2026-12-01' AND request_date < DATE '2027-01-01'"""


def turn(*tools, text=None):
    calls = [dict(id=name, type="function", function=dict(name=name, arguments=json.dumps(args)))
             for name, args in tools]
    return ChatCompletion(
        id="test", created=1, model="gpt-5.4-mini", object="chat.completion",
        choices=[dict(index=0, finish_reason="tool_calls" if calls else "stop",
                      message=dict(role="assistant", content=text, tool_calls=calls or None))],
        usage=dict(prompt_tokens=10, completion_tokens=5, total_tokens=15))


META = ("get_gold_metadata", {})
QUERY = ("execute_gold_sql", {"sql": SQL})


@pytest.fixture
def chat(tmp_path, monkeypatch):
    monkeypatch.setenv("URBANPULSE_AI_PROVIDER", "openai")
    monkeypatch.setenv("OPENAI_API_KEY", "offline")
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    (tmp_path / "silver").mkdir()
    with duckdb.connect(str(tmp_path / "silver/nyc311.duckdb")) as db:
        db.execute("CREATE SCHEMA gold")
        db.execute("""CREATE TABLE gold.mart_daily_requests AS SELECT * FROM (VALUES
            (DATE '2026-12-01', 5), (DATE '2026-12-03', 12), (DATE '2027-01-01', 100)
            ) t(request_date, total_requests)""")
    with patch("openai.AsyncOpenAI") as factory:
        create = AsyncMock()
        factory.return_value.__aenter__.return_value.chat.completions.create = create
        yield create


def test_unique_names_override_sample(chat, tmp_path):
    with duckdb.connect(str(tmp_path / "silver/nyc311.duckdb")) as db:
        db.execute("""CREATE TABLE gold.fct_311_requests AS
            SELECT 'Taxi and Limousine Commission' AS agency_name FROM range(150)
            UNION ALL SELECT 'Department of Buildings' UNION ALL SELECT NULL""")
    sample = "SELECT agency_name FROM gold.fct_311_requests LIMIT 100"
    chat.side_effect = [turn(META), turn(("execute_gold_sql", {"sql": sample})),
                        turn(text='{"answer":"Two agencies."}')]
    reply = run_analytics("list unique agency names only")
    assert reply.status == "answer"
    assert "DISTINCT" in reply.sql and "LIMIT" not in reply.sql
    assert reply.result.rows == [["Department of Buildings"], ["Taxi and Limousine Commission"]]
    assert "Department of Buildings" in str(chat.await_args_list[-1].kwargs["messages"][-1])


def test_list_scope():
    assert list_query("List all agency names") == list_query("list unique agency names only")
    assert list_query("List all agency names in Brooklyn") is None
    assert list_query("Show top 5 agency names") is None


def test_large_list_stays_local(chat, tmp_path):
    with duckdb.connect(str(tmp_path / "silver/nyc311.duckdb")) as db:
        db.execute("""CREATE TABLE gold.fct_311_requests AS
            SELECT 'ExampleName' || i AS agency_name FROM range(131) t(i)""")
    sql = "SELECT DISTINCT agency_name FROM gold.fct_311_requests ORDER BY agency_name ASC"
    chat.side_effect = [turn(META), turn(("execute_gold_sql", {"sql": sql})),
                        turn(text='{"answer":"131 names."}')]
    reply = run_analytics("List all agency names")
    assert len(reply.result.rows) == 131
    final = str(chat.await_args_list[-1].kwargs["messages"][-1])
    assert "local_row_count" in final and "131" in final and "ExampleName" not in final


def test_full_exchange(chat, capsys):
    chat.side_effect = [turn(META), turn(QUERY), turn(text='{"answer":"17 across two dates."}')]
    main(QUESTION)
    first, second, third = chat.await_args_list
    assert "request_date" in str(second.kwargs["messages"])
    assert "17" in str(third.kwargs["messages"][-1])
    assert "response_format" not in first.kwargs
    assert third.kwargs["response_format"]["type"] == "json_schema"
    output = capsys.readouterr().out
    assert "Generated SQL:" in output and "17 across two dates." in output
    assert "Total tokens:  45" in output


def test_context_limits():
    history = [{"status": "answer", "question": str(i), "message": "x" * 900,
                "sql": "y" * 900, "result": {"rows": [["private"]]}} for i in range(5)]
    history.append({"status": "error", "message": "private"})
    prompt = contextual_question("Next?", history)
    turns = json.loads(prompt)["recent_turns"]
    assert [t["question"] for t in turns] == ["2", "3", "4"]
    assert "private" not in prompt and len(turns[0]["message"]) == len(turns[0]["sql"]) == 600
    assert "Which year?" in contextual_question("2026", [
        {"status": "clarification", "question": "December?", "message": "Which year?"}])


def test_month_followup_runs_fresh_sql(chat, tmp_path):
    with duckdb.connect(str(tmp_path / "silver/nyc311.duckdb")) as db:
        db.execute("""CREATE TABLE gold.fct_311_requests AS SELECT * FROM (VALUES
            (DATE '2026-11-01', 'BROOKLYN', 'Noise'), (DATE '2026-11-02', 'QUEENS', 'Heat'),
            (DATE '2026-12-01', 'BROOKLYN', 'Water')) t(request_date, borough, complaint_type)""")
    history = [
        dict(status="answer", question="Which borough led in December 2026?", message="BROOKLYN"),
        dict(status="answer", question="Top five complaint types in that borough?", message="Water",
             sql="SELECT complaint_type FROM gold.fct_311_requests WHERE borough = 'BROOKLYN'"),
    ]
    sql = """SELECT complaint_type, COUNT(*) AS n FROM gold.fct_311_requests
        WHERE borough = 'BROOKLYN' AND request_date >= DATE '2026-11-01'
        AND request_date < DATE '2026-12-01' GROUP BY complaint_type ORDER BY n DESC LIMIT 5"""
    chat.side_effect = [turn(META), turn(("execute_gold_sql", {"sql": sql})),
                        turn(text='{"answer":"Noise"}')]
    reply = run_analytics("What about November?", history=history)
    prompt = str(chat.await_args_list[0].kwargs["messages"][-1])
    assert all(term in prompt for term in ("December 2026", "BROOKLYN", "November?", "Top five"))
    assert reply.tools == ["get_gold_metadata", "execute_gold_sql"]
    assert reply.result.rows == [["Noise", 1]] and reply.question == "What about November?"


def test_reusable_result(chat, capsys):
    chat.side_effect = [turn(META), turn(QUERY), turn(text='{"answer":"17 requests."}'),
                        turn(text="Which year?")]
    answer = run_analytics(QUESTION)
    assert answer.status == "answer" and answer.message == "17 requests."
    assert answer.provider == "openai" and answer.model == "gpt-5.4-mini"
    assert answer.tools == ["get_gold_metadata", "execute_gold_sql"]
    assert answer.gold_models == ["mart_daily_requests"] and answer.sql == SQL
    assert answer.result.rows == [[17, 2, "2026-12-01", "2026-12-03"]]
    assert not answer.result.truncated and answer.result.coverage == "Loaded records only."
    assert answer.total_tokens == 45 and answer.elapsed_seconds >= 0
    serialized = answer.model_dump_json()
    assert "offline" not in serialized
    assert AnalyticsResult.model_validate_json(serialized) == answer
    followup = run_analytics("December?")
    assert followup.status == "clarification" and followup.message == "Which year?"
    assert not followup.tools and followup.result is None and followup.sql is None
    assert capsys.readouterr().out == ""


def test_error_preserves_executed_query(chat):
    chat.side_effect = [turn(META), turn(QUERY), turn(text="invalid answer")]
    reply = run_analytics(QUESTION)
    assert reply.status == "error" and reply.result.rows[0][0] == 17
    assert reply.sql == SQL and reply.total_tokens == 45


def test_missing_credentials_are_data(chat, monkeypatch):
    monkeypatch.delenv("OPENAI_API_KEY")
    reply = run_analytics(QUESTION)
    assert reply.status == "error" and "OPENAI_API_KEY" in reply.message
    assert reply.total_tokens is None and not reply.tools
    chat.assert_not_awaited()


@pytest.mark.parametrize("calls", [(QUERY,), (META, QUERY)])
def test_order(chat, calls):
    chat.side_effect = [turn(*calls)]
    with patch("urbanpulse_311.agent.tools.sql.compile_query") as compile_sql:
        with pytest.raises(SystemExit, match="single metadata"):
            main(QUESTION)
        compile_sql.assert_not_called()


def test_rejected_query(chat):
    chat.side_effect = [turn(META), turn(("execute_gold_sql", {"sql": "SELECT * FROM main.secret"}))]
    with pytest.raises(SystemExit, match="Unsupported query"):
        main(QUESTION)
    assert chat.await_count == 2


def test_rejected_sql_is_not_an_executed_tool(chat):
    sql = "SELECT * FROM main.secret"
    chat.side_effect = [turn(META), turn(("execute_gold_sql", {"sql": sql}))]
    reply = run_analytics(QUESTION)
    assert reply.status == "error" and reply.sql == sql
    assert reply.result is None and reply.tools == ["get_gold_metadata"]


def test_missing_catalog(chat, monkeypatch, tmp_path):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path / "missing"))
    chat.side_effect = [turn(META)]
    with pytest.raises(SystemExit, match="unavailable"):
        main(QUESTION)
    chat.assert_awaited_once()


def test_clarification(chat, capsys):
    chat.side_effect = [turn(text="Which year?")]
    main("How many requests in December?")
    assert "Which year?" in capsys.readouterr().out
    chat.assert_awaited_once()


def test_ungrounded_answer(chat, capsys):
    chat.side_effect = [turn(text="999 requests.")]
    with pytest.raises(SystemExit, match="withheld"):
        main(QUESTION)
    assert "999" not in capsys.readouterr().out
