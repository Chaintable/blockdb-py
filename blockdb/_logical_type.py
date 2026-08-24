"""LogicalType — blockDB column type system.

Aligns with the type table in blockDBproto.md.
Provides a Value → Python type conversion helper for ResultSet deserialization.
"""

from enum import Enum
import functools
import json
import re


class LogicalType(str, Enum):
    STRING = "STRING"
    HASH = "HASH"
    ADDRESS = "ADDRESS"
    TOKENID = "TOKENID"
    TXID = "TXID"
    BLOCKID = "BLOCKID"
    BLOCKHEIGHT = "BLOCKHEIGHT"
    CHAINID = "CHAINID"
    TEXT = "TEXT"
    INT = "INT"
    UINT256 = "UINT256"
    FLOAT = "FLOAT"
    BOOLEAN = "BOOLEAN"
    DATE = "DATE"
    TIMESTAMP = "TIMESTAMP"
    LIST = "LIST"
    DICT = "DICT"
    OBJECT = "OBJECT"
    DATASET = "DATASET"
    LOGO = "LOGO"
    JSON = "JSON"


# SQL / DB native type -> LogicalType alias table (compared lowercase).
# The server sends both LogicalType names ("HASH") and SQL native types
# ("varchar(255)" / "INTEGER" / "timestamp(3)") in ColumnMeta.logical_type,
# and this maps the latter onto the former.
_SQL_ALIASES = {
    # strings
    "char": LogicalType.STRING,
    "varchar": LogicalType.STRING,
    "text": LogicalType.TEXT,
    "tinytext": LogicalType.TEXT,
    "mediumtext": LogicalType.TEXT,
    "longtext": LogicalType.TEXT,
    "blob": LogicalType.STRING,
    "binary": LogicalType.STRING,
    "varbinary": LogicalType.STRING,
    "tx_hash": LogicalType.TXID,
    # integers
    "int": LogicalType.INT,
    "integer": LogicalType.INT,
    "tinyint": LogicalType.INT,
    "smallint": LogicalType.INT,
    "mediumint": LogicalType.INT,
    "bigint": LogicalType.INT,
    "long": LogicalType.INT,
    # floats
    "float": LogicalType.FLOAT,
    "double": LogicalType.FLOAT,
    "decimal": LogicalType.FLOAT,
    "numeric": LogicalType.FLOAT,
    "real": LogicalType.FLOAT,
    # booleans
    "bool": LogicalType.BOOLEAN,
    "boolean": LogicalType.BOOLEAN,
    # time
    "date": LogicalType.DATE,
    "datetime": LogicalType.TIMESTAMP,
    "timestamp": LogicalType.TIMESTAMP,
    "time": LogicalType.TIMESTAMP,
}

_PARAMS_RE = re.compile(r"\s*\(.*\)\s*$")  # strips the parameters of "varchar(255)" / "timestamp(3)"


def _normalize(logical_type: str) -> "LogicalType | None":
    if not isinstance(logical_type, str):
        return None
    s = logical_type.strip()
    if not s:
        return None
    # try the LogicalType enum names (uppercase) first
    upper = s.upper()
    try:
        return LogicalType(upper)
    except ValueError:
        pass
    base = _PARAMS_RE.sub("", s)
    # After stripping parameters, try the enum names again: parameterised composite types such as
    # LIST(STRING) / DICT(STRING,INT) are sent verbatim by the server, while _SQL_ALIASES only
    # holds SQL native types (no list / dict), so checking the alias table alone would miss them
    # and fall back to identity, leaving the JSON unparsed.
    try:
        return LogicalType(base.upper())
    except ValueError:
        pass
    # then try the SQL aliases (lowercase)
    return _SQL_ALIASES.get(base.lower())


# ---------- per-type conversion functions (raw = the str/int/float/bool/bytes unwrapped from the proto Value oneof) ----------

def _restore_identity(raw):
    return raw


def _restore_str(raw):
    return str(raw) if raw is not None else None


def _restore_int(raw):
    return int(raw) if raw is not None else None


def _restore_float(raw):
    return float(raw) if raw is not None else None


def _restore_bool(raw):
    return bool(raw) if raw is not None else None


def _restore_json(raw):
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except (ValueError, TypeError):
            pass
    return raw


_RESTORERS = {
    LogicalType.STRING: _restore_str,
    LogicalType.HASH: _restore_str,
    LogicalType.ADDRESS: _restore_str,
    LogicalType.TOKENID: _restore_str,
    LogicalType.TXID: _restore_str,
    LogicalType.BLOCKID: _restore_str,
    LogicalType.CHAINID: _restore_str,
    LogicalType.TEXT: _restore_str,
    LogicalType.UINT256: _restore_str,
    LogicalType.DATASET: _restore_str,
    LogicalType.LOGO: _restore_str,
    LogicalType.BLOCKHEIGHT: _restore_int,
    LogicalType.INT: _restore_int,
    LogicalType.FLOAT: _restore_float,
    LogicalType.BOOLEAN: _restore_bool,
    # Time types are strings all the way to the user: TIMESTAMP=RFC3339, DATE='YYYY-MM-DD'; they
    # are no longer restored to datetime/date.
    LogicalType.DATE: _restore_str,
    LogicalType.TIMESTAMP: _restore_str,
    LogicalType.LIST: _restore_json,
    LogicalType.DICT: _restore_json,
    LogicalType.OBJECT: _restore_json,
    LogicalType.JSON: _restore_json,
}


# Which proto Value oneof field holds the value of each LogicalType.
#
# Used when reading a ResultSet to skip the per-cell WhichOneof: the column type already says
# which field to read, so it is read directly (see _serde.resultset_to_rows). Only the types
# whose read value is already the final Python type -- where restore is the identity -- are listed:
#   string_value -> _restore_str is the identity for str; int_value -> _restore_int is the identity
#   for int; double_value / bool_value likewise.
# LIST/DICT/OBJECT/JSON need json.loads and are not the identity, so they are deliberately left
# out and keep going through the per-cell path.
_ONEOF_FIELDS = {
    LogicalType.STRING: "string_value",
    LogicalType.HASH: "string_value",
    LogicalType.ADDRESS: "string_value",
    LogicalType.TOKENID: "string_value",
    LogicalType.TXID: "string_value",
    LogicalType.BLOCKID: "string_value",
    LogicalType.CHAINID: "string_value",
    LogicalType.TEXT: "string_value",
    LogicalType.UINT256: "string_value",
    LogicalType.DATASET: "string_value",
    LogicalType.LOGO: "string_value",
    LogicalType.DATE: "string_value",
    LogicalType.TIMESTAMP: "string_value",
    LogicalType.BLOCKHEIGHT: "int_value",
    LogicalType.INT: "int_value",
    LogicalType.FLOAT: "double_value",
    LogicalType.BOOLEAN: "bool_value",
}


@functools.lru_cache(maxsize=None)
def _resolve_cached(logical_type: str):
    return _RESTORERS.get(_normalize(logical_type), _restore_identity)


@functools.lru_cache(maxsize=None)
def _resolve_field_cached(logical_type: str):
    return _ONEOF_FIELDS.get(_normalize(logical_type))


def resolve_oneof_field(logical_type):
    """logical_type string -> which proto Value oneof field this column's value is expected in;
    None when there is no fast path.

    A non-None result is only an expectation, not a guarantee: if the server puts the value in a
    different field, reading the expected one yields that field's default (""/0/0.0/False, all
    falsy), and the caller can fall back to WhichOneof -- see _serde.resultset_to_rows.
    """
    if not isinstance(logical_type, str):
        return None
    return _resolve_field_cached(logical_type)


def resolve_restorer(logical_type):
    """logical_type string -> the conversion function (identity for unknown types).

    _normalize (enum construction + the regex that strips parameters) runs once per type string and
    is cached; ResultSet deserialisation resolves once per column and then calls it per cell rather
    than going through restore_value for every cell.
    """
    if not isinstance(logical_type, str):
        return _restore_identity
    return _resolve_cached(logical_type)


def restore_value(logical_type: str, raw):
    """Convert a raw proto Value (already unwrapped to Python primitive) to its logical Python type.

    raw is the result of unwrapping a proto Value oneof — one of str, int, float, bool, bytes.
    Returns the appropriate Python type per the blockDBproto.md type table.
    """
    return resolve_restorer(logical_type)(raw)
