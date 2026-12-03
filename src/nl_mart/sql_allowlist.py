"""Parse the deliberately small SQLite SELECT grammar used by the L4 sample."""

import re
from dataclasses import dataclass
from math import prod

from read_sql_tokens import SelectEnvelope, Token, scan_tokens


TABLES = {
    "orders": ("order_id", "customer_id", "occurred_at", "status", "amount_minor"),
    "order_tags": ("order_id", "tag"),
}
FUNCTIONS = frozenset({"count", "sum", "min", "max", "substr"})
_TOKEN = re.compile(
    r"(?P<space>[ \t\r\n]+)|(?P<word>[A-Za-z_][A-Za-z_0-9]{0,47})|"
    r"(?P<number>[0-9]{1,12}(?:\.[0-9]{1,6})?)|"
    r"(?P<string>'[A-Za-z_0-9 :.+-]{0,40}')|(?P<symbol><=|>=|<>|[(),.;=<>*/+])",
    re.ASCII,
)
_RESERVED = frozenset(
    "with as select from join on where group by and distinct".split()
) | FUNCTIONS


class SqlRejected(ValueError):
    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(code)
        self.code = code
        self.detail = detail

    @property
    def guidance(self) -> str:
        if self.code in {"table", "column"}:
            return "허용된 소스에 그 데이터가 없습니다. 사람이 요청을 다시 확인해야 합니다."
        return self.detail or "SQL 후보 검증에 실패했습니다. 사람이 요청을 다시 확인해야 합니다."


def _syntax() -> SqlRejected:
    return SqlRejected("syntax")


def _tokens(sql: bytes) -> list[Token]:
    if type(sql) is not bytes or not 1 <= len(sql) <= 4096:
        raise _syntax()
    try:
        source = sql.decode("ascii")
    except UnicodeDecodeError:
        raise _syntax() from None
    return scan_tokens(source, _TOKEN, 512, _syntax)


@dataclass(frozen=True)
class Select:
    columns: tuple[str, ...]
    sources: tuple[str, ...]
    ctes: tuple[tuple[str, "Select"], ...] = ()

    def bounds(self, table_rows: dict[str, int]) -> tuple[int, int]:
        sizes = dict(table_rows)
        work_by_source = dict(table_rows)
        for name, cte in self.ctes:
            sizes[name], work_by_source[name] = cte._bounds(sizes, work_by_source)
        return self._bounds(sizes, work_by_source)

    def _bounds(self, sizes: dict[str, int], work: dict[str, int]) -> tuple[int, int]:
        rows = prod(max(1, sizes[name]) for name in self.sources)
        work_upper = sum(rows // max(1, sizes[name]) * work[name] for name in self.sources)
        return rows, 1 + work_upper + rows

    @property
    def joins(self) -> tuple[str, ...]:
        joins = tuple(" + ".join(node.sources) for _, node in self.ctes if len(node.sources) > 1)
        return joins + ((" + ".join(self.sources),) if len(self.sources) > 1 else ())


class _Parser(SelectEnvelope):
    def __init__(self, sql: bytes) -> None:
        super().__init__(_tokens(sql), _syntax)
        self.relations = dict(TABLES)
        self.refs: list[tuple[str | None, str]] = []

    def name(self) -> str:
        kind, value = self.token
        if kind != "word" or value in _RESERVED:
            raise SqlRejected("syntax")
        self.pos += 1
        return value

    def column(self) -> None:
        first = self.name()
        self.refs.append((first, self.name()) if self.take(".") else (None, first))

    def atom(self) -> None:
        kind, value = self.token
        if kind in ("number", "string"):
            self.pos += 1
            return
        if self.tokens[self.pos + 1:self.pos + 2] == [Token("symbol", "(")]:
            if value not in FUNCTIONS:
                raise SqlRejected("function")
            self.pos += 2
            distinct = self.take("distinct") if value == "count" else False
            if value != "count" or distinct or not self.take("*"):
                self.column()
            if value == "substr":
                for _ in range(2):
                    self.need(",")
                    if self.token.kind != "number" or "." in self.token.value:
                        raise SqlRejected("syntax")
                    self.pos += 1
            self.need(")")
            return
        self.column()

    def expression(self) -> None:
        self.atom()
        while self.token.value in ("+", "*", "/"):
            self.pos += 1
            self.atom()

    def predicates(self) -> None:
        while True:
            self.column()
            if self.token.value not in ("=", "<>", "<", "<=", ">", ">="):
                raise SqlRejected("syntax")
            self.pos += 1
            if self.token.kind in ("number", "string"):
                self.pos += 1
            else:
                self.column()
            if not self.take("and"):
                return

    def source(self, scope: dict[str, tuple[str, ...]], sources: list[str]) -> None:
        name = self.name()
        if name not in self.relations:
            raise SqlRejected("table")
        alias = self.name() if self.take("as") else name
        if alias in scope:
            raise SqlRejected("syntax")
        scope[alias] = self.relations[name]
        sources.append(name)

    @staticmethod
    def validate_refs(refs, scope) -> None:
        for qualifier, column in refs:
            if qualifier is not None:
                matches = int(column in scope.get(qualifier, ()))
            else:
                matches = sum(column in columns for columns in scope.values())
            if matches != 1:
                raise SqlRejected("column")

    def select_body(self) -> Select:
        self.refs = []
        columns = []
        while True:
            self.expression()
            self.need("as")
            columns.append(self.name())
            if not self.take(","):
                break
        if len(set(columns)) != len(columns):
            raise SqlRejected("syntax")
        self.need("from")
        scope, sources = {}, []
        self.source(scope, sources)
        projected_refs = self.refs
        while self.take("join"):
            self.source(scope, sources)
            self.need("on")
            self.refs = []
            self.predicates()
            self.validate_refs(self.refs, scope)
        self.refs = projected_refs
        if self.take("where"):
            self.predicates()
        if self.take("group"):
            self.need("by")
            self.expression()
            while self.take(","):
                self.expression()
        self.validate_refs(self.refs, scope)
        return Select(tuple(columns), tuple(sources))

    def cte(self, base_count: int) -> tuple[str, Select]:
        name = self.name()
        if name in self.relations or len(self.relations) - base_count >= 3:
            raise SqlRejected("syntax")
        self.need("as")
        self.need("(")
        # L4 keeps a flat list of up to three CTEs. Each body starts with SELECT.
        self.select_head()
        body = self.select_body()
        self.need(")")
        self.relations[name] = body.columns
        return name, body

    def parse(self) -> Select:
        base_count = len(self.relations)
        ctes = self.select_head(lambda: self.cte(base_count))
        result = self.select_body()
        self.finish_statement()
        return Select(result.columns, result.sources, ctes)


def parse_select(sql: bytes) -> Select:
    return _Parser(sql).parse()
