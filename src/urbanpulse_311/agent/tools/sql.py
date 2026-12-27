"""Single-model Gold queries. Never submit the original SQL to DuckDB."""

import json
import re
import sys
from datetime import date
from decimal import Decimal

import duckdb
import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
from strands import tool

from .metadata import MODELS, database_path

MAX_ROWS = 1_000

AGG = {exp.Count: "COUNT", exp.Sum: "SUM", exp.Avg: "AVG", exp.Min: "MIN", exp.Max: "MAX"}
OPS = {exp.EQ: "=", exp.NEQ: "<>", exp.LT: "<", exp.LTE: "<=", exp.GT: ">", exp.GTE: ">="}


def require(ok: object) -> None:
    if not ok:
        raise ValueError("Unsupported Gold query")


def compile_query(sql: str) -> tuple[str, list]:
    """Rebuild a small analytical SQL subset from checked syntax nodes."""
    require(isinstance(sql, str) and 0 < len(sql) <= 4096)
    query, = sqlglot.parse(sql, read="duckdb")
    require(type(query) is exp.Select)
    allowed = {"expressions", "from_", "where", "group", "order", "limit", "distinct"}
    require(all(k in allowed or not v for k, v in query.args.items()))
    source = query.args.get("from_")
    require(source and type(source.this) is exp.Table)
    table = source.this
    require(set(table.args) <= {"db", "this", "catalog"} and not table.catalog)
    require(type(table.this) is exp.Identifier and table.db.lower() == "gold")
    name = table.name.lower()
    require(name in MODELS)
    columns = set(MODELS[name][1].split())
    aliases = set()
    params = []

    def column(node, *, ordering=False):
        require(type(node) is exp.Column and len(node.parts) == 1)
        key = node.name.lower()
        require(key in columns or (ordering and key in aliases))
        return f'"{key}"'

    def projection(node):
        alias = ""
        if type(node) is exp.Alias:
            key = node.alias.lower()
            require(re.fullmatch("[a-z_][a-z0-9_]{0,62}", key))
            aliases.add(key)
            alias = f' AS "{key}"'
            node = node.this
        if type(node) in AGG:
            require(not node.expressions)
            if type(node) is exp.Count and type(node.this) is exp.Star:
                require(not any(node.this.args.values()))
                arg = "*"
            else:
                arg = column(node.this)
            return f"{AGG[type(node)]}({arg}){alias}"
        return column(node) + alias

    def predicate(node):
        if type(node) in (exp.And, exp.Or):
            op = "AND" if type(node) is exp.And else "OR"
            return f"({predicate(node.this)} {op} {predicate(node.expression)})"
        if type(node) is exp.Paren:
            return predicate(node.this)
        if type(node) is exp.Not and type(node.this) is exp.Is:
            require(type(node.this.expression) is exp.Null)
            return f"{column(node.this.this)} IS NOT NULL"
        if type(node) is exp.Is:
            require(type(node.expression) is exp.Null)
            return f"{column(node.this)} IS NULL"
        require(type(node) in OPS)
        value = node.expression
        if type(value) is exp.Cast:
            require(value.to.this == exp.DataType.Type.DATE and type(value.this) is exp.Literal)
            params.append(date.fromisoformat(value.this.this))
        else:
            require(type(value) is exp.Literal)
            params.append(value.this if value.is_string else Decimal(value.this))
        return f"{column(node.this)} {OPS[type(node)]} ?"

    require(query.expressions)
    fields = ", ".join(projection(x) for x in query.expressions)
    distinct = query.args.get("distinct")
    if distinct:
        require(type(distinct) is exp.Distinct and not any(distinct.args.values()))
    prefix = "SELECT DISTINCT" if distinct else "SELECT"
    statement = f'{prefix} {fields} FROM gold."{name}"'
    if where := query.args.get("where"):
        statement += " WHERE " + predicate(where.this)
    if group := query.args.get("group"):
        require(group.expressions and not any(v for k, v in group.args.items() if k != "expressions"))
        statement += " GROUP BY " + ", ".join(column(x) for x in group.expressions)
    if order := query.args.get("order"):
        require(not any(x.args.get("nulls_first") for x in order.expressions))
        statement += " ORDER BY " + ", ".join(
            column(x.this, ordering=True) + (" DESC" if x.args.get("desc") else " ASC")
            for x in order.expressions
        )
    # Probe one extra output row after aggregation, DISTINCT and ordering.
    limit = MAX_ROWS + 1
    if requested := query.args.get("limit"):
        require(type(requested) is exp.Limit and not requested.args.get("limit_options"))
        require(type(requested.expression) is exp.Literal and requested.expression.is_int)
        limit = min(limit, int(requested.expression.this))
    return f"{statement} LIMIT {limit}", params


@tool
def execute_gold_sql(sql: str) -> dict:
    """Run one read-only Gold SELECT. Use SELECT DISTINCT for lists and LIMIT only for requested rankings.

    Args:
        sql: One DuckDB SELECT on a catalogued Gold model.
    """
    try:
        statement, params = compile_query(sql)
    except (SqlglotError, ValueError, ArithmeticError, RecursionError):
        return {"error": "Unsupported query. Use one simple SELECT on an approved gold model."}
    path = database_path()
    if not path.is_absolute() or not path.is_file():
        return {"error": "Gold database unavailable."}
    try:
        with duckdb.connect(str(path), read_only=True, config={"enable_external_access": False}) as db:
            result = db.execute(statement, params)
            columns = [field[0] for field in result.description]
            rows = result.fetchmany(MAX_ROWS + 1)
    except duckdb.Error:
        return {"error": "Gold query failed. Check columns, grouping and active writers."}
    return {"columns": columns, "rows": json.loads(json.dumps(rows[:MAX_ROWS], default=str)),
            "truncated": len(rows) > MAX_ROWS, "coverage": "Loaded records only."}


if __name__ == "__main__":
    result = execute_gold_sql(" ".join(sys.argv[1:]))
    print(json.dumps(result, indent=2))
    raise SystemExit(int("error" in result))
