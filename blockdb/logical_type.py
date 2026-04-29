"""LogicalType — blockDB column type system.

Aligns with the type table in blockDBproto.md.
Provides a Value → Python type conversion helper for ResultSet deserialization.
"""

from enum import Enum
import datetime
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


# SQL / DB native type → LogicalType 别名表（lowercase 比较）。
# server 在 ColumnMeta.logical_type 里既会发 LogicalType 名（"HASH"），
# 也会发 SQL 原生类型（"varchar(255)" / "INTEGER" / "timestamp(3)"），
# 这里把后者归一化到前者。
_SQL_ALIASES = {
    # 字符串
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
    # 整数
    "int": LogicalType.INT,
    "integer": LogicalType.INT,
    "tinyint": LogicalType.INT,
    "smallint": LogicalType.INT,
    "mediumint": LogicalType.INT,
    "bigint": LogicalType.INT,
    "long": LogicalType.INT,
    # 浮点
    "float": LogicalType.FLOAT,
    "double": LogicalType.FLOAT,
    "decimal": LogicalType.FLOAT,
    "numeric": LogicalType.FLOAT,
    "real": LogicalType.FLOAT,
    # 布尔
    "bool": LogicalType.BOOLEAN,
    "boolean": LogicalType.BOOLEAN,
    # 时间
    "date": LogicalType.DATE,
    "datetime": LogicalType.TIMESTAMP,
    "timestamp": LogicalType.TIMESTAMP,
    "time": LogicalType.TIMESTAMP,
}

_PARAMS_RE = re.compile(r"\s*\(.*\)\s*$")  # 剥掉 "varchar(255)" / "timestamp(3)" 的参数


def _normalize(logical_type: str) -> "LogicalType | None":
    if not isinstance(logical_type, str):
        return None
    s = logical_type.strip()
    if not s:
        return None
    # 先按 LogicalType 枚举名（大写）查
    upper = s.upper()
    try:
        return LogicalType(upper)
    except ValueError:
        pass
    # 剥参数后按 SQL 别名查（小写）
    base = _PARAMS_RE.sub("", s).lower()
    return _SQL_ALIASES.get(base)


def restore_value(logical_type: str, raw):
    """Convert a raw proto Value (already unwrapped to Python primitive) to its logical Python type.

    raw is the result of unwrapping a proto Value oneof — one of str, int, float, bool, bytes.
    Returns the appropriate Python type per the blockDBproto.md type table.
    """
    lt = _normalize(logical_type)
    if lt is None:
        return raw

    if lt in (LogicalType.STRING, LogicalType.HASH, LogicalType.ADDRESS,
              LogicalType.TOKENID, LogicalType.TXID, LogicalType.BLOCKID,
              LogicalType.CHAINID, LogicalType.TEXT, LogicalType.UINT256,
              LogicalType.DATASET, LogicalType.LOGO):
        return str(raw) if raw is not None else None

    if lt in (LogicalType.BLOCKHEIGHT, LogicalType.INT):
        return int(raw) if raw is not None else None

    if lt == LogicalType.FLOAT:
        return float(raw) if raw is not None else None

    if lt == LogicalType.BOOLEAN:
        return bool(raw) if raw is not None else None

    if lt == LogicalType.DATE:
        if isinstance(raw, str):
            return datetime.date.fromisoformat(raw)
        return raw

    if lt == LogicalType.TIMESTAMP:
        if raw is None:
            return None
        if isinstance(raw, (int, float)):
            return datetime.datetime.fromtimestamp(raw, tz=datetime.timezone.utc)
        if isinstance(raw, str):
            s = raw.replace("Z", "+00:00")
            try:
                return datetime.datetime.fromisoformat(s)
            except ValueError:
                return raw
        return raw

    if lt in (LogicalType.LIST, LogicalType.DICT, LogicalType.OBJECT, LogicalType.JSON):
        if isinstance(raw, str):
            import json
            try:
                return json.loads(raw)
            except (ValueError, TypeError):
                pass
        return raw

    return raw
