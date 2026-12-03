"""Bounded token scanning and the statement envelope for read-only SQL grammars."""

from collections.abc import Callable
from re import Pattern
from typing import NamedTuple, TypeVar


class Token(NamedTuple):
    kind: str
    value: str


def scan_tokens(
    source: str, pattern: Pattern[str], max_tokens: int, syntax: Callable[[], ValueError],
) -> list[Token]:
    """Scan bounded ASCII text using the caller's dialect-specific pattern."""
    tokens = []
    position = 0
    while position < len(source):
        match = pattern.match(source, position)
        if match is None:
            raise syntax()
        kind, value = match.lastgroup, match.group()
        if kind != "space":
            tokens.append(Token(kind, value.lower() if kind == "word" else value))
            if len(tokens) > max_tokens:
                raise syntax()
        position = match.end()
    tokens.append(Token("end", ""))
    return tokens


_Cte = TypeVar("_Cte")


class SelectEnvelope:
    """Consume SELECT, an optional WITH list, and a single statement ending."""

    def __init__(self, tokens: list[Token], syntax: Callable[[], ValueError]) -> None:
        self.tokens = tokens
        self.pos = 0
        self._syntax = syntax

    @property
    def token(self) -> Token:
        return self.tokens[self.pos]

    def take(self, value: str) -> bool:
        if self.token.value != value:
            return False
        self.pos += 1
        return True

    def need(self, value: str) -> None:
        if not self.take(value):
            raise self._syntax()

    def select_head(self, cte: Callable[[], _Cte] | None = None) -> tuple[_Cte, ...]:
        declarations = []
        if cte is not None and self.take("with"):
            declarations.append(cte())
            while self.take(","):
                declarations.append(cte())
        self.need("select")
        return tuple(declarations)

    def finish_statement(self) -> None:
        self.take(";")
        if self.token.kind != "end":
            raise self._syntax()
