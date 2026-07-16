"""LogicalType — blockDB column type system.

Aligns with the type table in blockDBproto.md.
Provides a Value → Python type conversion helper for ResultSet deserialization.
"""

from enum import Enum
import datetime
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


# ---------- 逐类型转换函数（raw = proto Value oneof 解包出的 str/int/float/bool/bytes） ----------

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


def _restore_date(raw):
    if isinstance(raw, str):
        return datetime.date.fromisoformat(raw)
    return raw


def _restore_timestamp(raw):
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
    LogicalType.DATE: _restore_date,
    LogicalType.TIMESTAMP: _restore_timestamp,
    LogicalType.LIST: _restore_json,
    LogicalType.DICT: _restore_json,
    LogicalType.OBJECT: _restore_json,
    LogicalType.JSON: _restore_json,
}


@functools.lru_cache(maxsize=None)
def _resolve_cached(logical_type: str):
    return _RESTORERS.get(_normalize(logical_type), _restore_identity)


def resolve_restorer(logical_type):
    """logical_type 字符串 → 转换函数（未知类型回 identity）。

    _normalize（enum 构造 + 正则剥参数）按类型字符串只算一次并缓存；
    ResultSet 反序列化按列 resolve 一次后逐 cell 直接调用，别逐 cell 走 restore_value。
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
