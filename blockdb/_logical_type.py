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
    base = _PARAMS_RE.sub("", s)
    # 剥参数后先再试一次枚举名：LIST(STRING) / DICT(STRING,INT) 这类带参数的
    # 复合类型服务端会原样下发，而 _SQL_ALIASES 里只有 SQL 原生类型（没有
    # list / dict），只查别名表会漏掉、退回 identity 导致 JSON 不被解析。
    try:
        return LogicalType(base.upper())
    except ValueError:
        pass
    # 再按 SQL 别名查（小写）
    return _SQL_ALIASES.get(base.lower())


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
    # 时间类型统一直面字符串：TIMESTAMP=RFC3339、DATE='YYYY-MM-DD'，不再还原成 datetime/date。
    LogicalType.DATE: _restore_str,
    LogicalType.TIMESTAMP: _restore_str,
    LogicalType.LIST: _restore_json,
    LogicalType.DICT: _restore_json,
    LogicalType.OBJECT: _restore_json,
    LogicalType.JSON: _restore_json,
}


# 每个 LogicalType 的值在 proto Value 的 oneof 里落在哪个字段。
#
# 读 ResultSet 时用来跳过逐 cell 的 WhichOneof：列类型已经预告了该读哪个字段，直接读就行
# （见 _serde.resultset_to_rows）。只列「读出来就是最终 Python 类型、restore 是恒等」的那些：
#   string_value → _restore_str 对 str 是恒等；int_value → _restore_int 对 int 是恒等；
#   double_value / bool_value 同理。
# LIST/DICT/OBJECT/JSON 要 json.loads，不是恒等，故意不列 —— 它们照旧走逐 cell 的通路。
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
    """logical_type 字符串 → 该列的值预期落在 proto Value 的哪个 oneof 字段；没有快路径时 None。

    返回非 None 只是「预期」，不是保证：服务端真塞进别的字段时，读预期字段会拿到该字段的
    默认值（""/0/0.0/False，全是假值），调用方据此回退到 WhichOneof 即可，见
    _serde.resultset_to_rows。
    """
    if not isinstance(logical_type, str):
        return None
    return _resolve_field_cached(logical_type)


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
