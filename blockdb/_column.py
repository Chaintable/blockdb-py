"""Column expressions — the one way to name a field and compare it.

    from blockdb import C

    C.amount > 100
    (C.category == "Transfer") & (C.amount > 100)
    C.category.in_(["Transfer", "Deposit"])
    C["from"] == "0x0000000000000000000000000000000000000001"

`C.<name>` is the normal spelling; `C["<name>"]` is there for names that collide with Python
syntax or with an attribute (`from`, `class`, ...). Both build the same `Column`.

One expression, two destinations. It is handed either to `blockdb.operator.filter()`, which
serialises it into the operator plan BlockX runs, or to `table.filter()`, which compiles it into
the SQL `WHERE` clause blockDB's read path takes. The expression itself knows nothing about
either: `to_sql()` lives here, the operator serialisation lives in `_operator`.

**Combine with `&` `|` `~`, not `and` `or` `not`.** Python cannot overload the keywords, so
`(C.a == 1) and (C.b == 2)` would quietly evaluate to just one side. `_Expr.__bool__` raises
rather than let that happen. Mind the precedence too: `&` binds tighter than `==`, so each
comparison needs its own parentheses.
"""


def _sql_ident(name: str) -> str:
    """Backtick-quote a column name for TiDB."""
    if not isinstance(name, str) or not name:
        raise TypeError(f"column name must be a non-empty string, got {name!r}")
    if "`" in name:
        raise ValueError(f"column name must not contain a backtick: {name!r}")
    return "`" + name + "`"


def _sql_literal(v) -> str:
    """Render a Python value as a SQL literal.

    Strings are single-quoted with `'` and `\\` escaped. Bytes become the `'0x...'` string form
    rather than a bare `0x...`: the server recognises a *string* literal next to a comparison on a
    hex-typed column and binds it as that column's physical representation, which a bare hex
    literal would skip.
    """
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, (bytes, bytearray)):
        return "'0x" + bytes(v).hex() + "'"
    if isinstance(v, str):
        return "'" + v.replace("\\", "\\\\").replace("'", "''") + "'"
    raise TypeError(
        f"cannot put {type(v).__name__} in a filter; use str / int / float / bool / bytes / None")


_SQL_CMP = {
    "eq": "=",
    "ne": "!=",
    "lt": "<",
    "le": "<=",
    "gt": ">",
    "ge": ">=",
}


class _Expr:
    def __and__(self, other):
        return _BinLogical("And", self, _require_expr(other))

    def __or__(self, other):
        return _BinLogical("Or", self, _require_expr(other))

    def __invert__(self):
        return _Not(self)

    def __bool__(self):
        raise TypeError(
            "a column expression has no truth value, so Python's `and` / `or` / `not` would "
            "silently drop one side of the condition. Use `&` / `|` / `~` instead, and give each "
            "comparison its own parentheses because `&` binds tighter than `==`:\n"
            "    (C.a == 1) & (C.b == 2)        not  C.a == 1 and C.b == 2\n"
            "    ~(C.kind == 'Mint')            not  not (C.kind == 'Mint')")

    def to_sql(self) -> str:
        raise NotImplementedError


def _require_expr(other):
    if not isinstance(other, _Expr):
        raise TypeError(
            f"`&` and `|` join two column expressions, got {type(other).__name__}. A bare value "
            "on one side usually means a missing pair of parentheses: write "
            "`(C.a == 1) & (C.b == 2)`.")
    return other


class _Cmp(_Expr):
    def __init__(self, col_name: str, op_short: str, value):
        self.col_name = col_name
        self.op_short = op_short
        self.value = value

    def to_sql(self) -> str:
        column = _sql_ident(self.col_name)
        if self.value is None:
            # SQL's NULL never equals anything, so `= NULL` matches no row however it is
            # written. Only the two spellings with a defined meaning are accepted.
            if self.op_short == "eq":
                return f"{column} IS NULL"
            if self.op_short == "ne":
                return f"{column} IS NOT NULL"
            raise ValueError(
                f"None can only be compared with == or != (got {_SQL_CMP[self.op_short]}): "
                "SQL orders nothing against NULL.")
        return f"{column} {_SQL_CMP[self.op_short]} {_sql_literal(self.value)}"

    def __repr__(self):
        return f"({self.col_name} {_SQL_CMP[self.op_short]} {self.value!r})"


class _In(_Expr):
    def __init__(self, col_name: str, values: list):
        self.col_name = col_name
        self.values = values

    def to_sql(self) -> str:
        if not self.values:
            # `IN ()` is a syntax error; an empty set matches nothing.
            return "1 = 0"
        items = ", ".join(_sql_literal(v) for v in self.values)
        return f"{_sql_ident(self.col_name)} IN ({items})"

    def __repr__(self):
        return f"({self.col_name} IN {self.values!r})"


class _BinLogical(_Expr):
    def __init__(self, op_type: str, left: _Expr, right: _Expr):
        self.op_type = op_type
        self.left = left
        self.right = right

    def to_sql(self) -> str:
        keyword = "AND" if self.op_type == "And" else "OR"
        return f"({self.left.to_sql()} {keyword} {self.right.to_sql()})"

    def __repr__(self):
        return f"({self.left!r} {self.op_type.upper()} {self.right!r})"


class _Not(_Expr):
    def __init__(self, child: _Expr):
        self.child = child

    def to_sql(self) -> str:
        return f"NOT ({self.child.to_sql()})"

    def __repr__(self):
        return f"NOT {self.child!r}"


class Column:
    """One named field. Built through `C`, not constructed directly."""

    def __init__(self, name: str):
        self.name = name

    def __eq__(self, other):
        return _Cmp(self.name, "eq", other)

    def __ne__(self, other):
        return _Cmp(self.name, "ne", other)

    def __lt__(self, other):
        return _Cmp(self.name, "lt", other)

    def __le__(self, other):
        return _Cmp(self.name, "le", other)

    def __gt__(self, other):
        return _Cmp(self.name, "gt", other)

    def __ge__(self, other):
        return _Cmp(self.name, "ge", other)

    def in_(self, values):
        return _In(self.name, list(values))

    def not_in(self, values):
        return _Not(_In(self.name, list(values)))

    def __hash__(self):
        return hash(self.name)

    def __repr__(self):
        return f"Column({self.name!r})"


class _ColumnNamespace:
    """The `C` singleton: every attribute (or item) is the column of that name."""

    __slots__ = ()

    def __getattr__(self, name):
        if name.startswith("__") and name.endswith("__"):
            # Let dunder lookups fail normally; copy/pickle and repr() probe for them, and
            # answering with a Column would make this object behave very strangely.
            raise AttributeError(name)
        return Column(name)

    def __getitem__(self, name):
        return Column(name)

    def __repr__(self):
        return "C"


C = _ColumnNamespace()
