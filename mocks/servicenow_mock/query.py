"""A subset of ServiceNow encoded queries (`sysparm_query`) compiled to SQL.

Supported:  a=b   a!=b   aLIKEb   aSTARTSWITHb   aENDSWITHb   aINx,y   aNOT INx,y
            a>b   a>=b   a<b   a<=b   aISEMPTY   aISNOTEMPTY
joined with `^` (AND) or `^OR` (OR, binds tighter than AND as in ServiceNow),
plus `^ORDERBYfield` / `^ORDERBYDESCfield`.

Field names are checked against an allow-list and values are bound as SQL parameters,
so a query can never inject SQL.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

# Longest operators first so `!=` wins over `=` and `>=` over `>`.
_OPS = ["NOT IN", "STARTSWITH", "ENDSWITH", "LIKE", "IN", "!=", ">=", "<=", "=", ">", "<"]
_UNARY = ["ISNOTEMPTY", "ISEMPTY"]
_FIELD = re.compile(r"^[a-z_][a-z0-9_]*")


class QueryError(ValueError):
    pass


@dataclass
class Compiled:
    where: str = "1=1"
    params: list[str] = field(default_factory=list)
    order_by: str = "sys_created_on DESC"


def _term(term: str, allowed: set[str]) -> tuple[str, list[str]]:
    m = _FIELD.match(term)
    if not m:
        raise QueryError(f"bad term {term!r}")
    name, rest = m.group(0), term[m.end() :]
    if name not in allowed:
        raise QueryError(f"unknown field {name!r}")
    col = f'"{name}"'
    for op in _UNARY:
        if rest == op:
            return (
                (f"({col} IS NULL OR {col} = '')", [])
                if op == "ISEMPTY"
                else (
                    f"({col} IS NOT NULL AND {col} != '')",
                    [],
                )
            )
    for op in _OPS:
        if rest.startswith(op):
            value = rest[len(op) :]
            if op in {"IN", "NOT IN"}:
                items = [v for v in value.split(",") if v != ""]
                if not items:
                    raise QueryError(f"empty IN list in {term!r}")
                marks = ",".join("?" * len(items))
                sql_op = "IN" if op == "IN" else "NOT IN"
                return f"{col} {sql_op} ({marks})", items
            if op == "LIKE":
                return f"{col} LIKE ? ESCAPE '\\'", [f"%{_esc(value)}%"]
            if op == "STARTSWITH":
                return f"{col} LIKE ? ESCAPE '\\'", [f"{_esc(value)}%"]
            if op == "ENDSWITH":
                return f"{col} LIKE ? ESCAPE '\\'", [f"%{_esc(value)}"]
            return f"{col} {op} ?", [value]
    raise QueryError(f"no operator in {term!r}")


def _esc(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def compile_query(query: str, allowed: set[str]) -> Compiled:
    out = Compiled()
    if not query or not query.strip():
        return out
    and_groups: list[str] = []
    params: list[str] = []
    orders: list[str] = []
    for chunk in query.split("^"):
        if not chunk:
            continue
        if chunk.startswith("ORDERBYDESC") or chunk.startswith("ORDERBY"):
            desc = chunk.startswith("ORDERBYDESC")
            name = chunk[len("ORDERBYDESC") if desc else len("ORDERBY") :]
            if name not in allowed:
                raise QueryError(f"unknown order field {name!r}")
            orders.append(f'"{name}" {"DESC" if desc else "ASC"}')
            continue
        if chunk.startswith("OR") and and_groups:
            sql, p = _term(chunk[2:], allowed)
            and_groups[-1] = f"{and_groups[-1]} OR {sql}"
            params.extend(p)
            continue
        sql, p = _term(chunk, allowed)
        and_groups.append(sql)
        params.extend(p)
    if and_groups:
        out.where = " AND ".join(f"({g})" for g in and_groups)
    out.params = params
    if orders:
        out.order_by = ", ".join(orders)
    return out
