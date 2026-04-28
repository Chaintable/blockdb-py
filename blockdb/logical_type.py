"""LogicalType — blockDB column type system.

Aligns with the type table in blockDBproto.md.
Provides a Value → Python type conversion helper for ResultSet deserialization.
"""

from enum import Enum
import datetime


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


def restore_value(logical_type: str, raw):
    """Convert a raw proto Value (already unwrapped to Python primitive) to its logical Python type.

    raw is the result of unwrapping a proto Value oneof — one of str, int, float, bool, bytes.
    Returns the appropriate Python type per the blockDBproto.md type table.
    """
    lt = logical_type.upper() if isinstance(logical_type, str) else ""
    try:
        lt = LogicalType(lt)
    except ValueError:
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
        return int(raw) if raw is not None else None

    if lt in (LogicalType.LIST, LogicalType.DICT, LogicalType.OBJECT, LogicalType.JSON):
        if isinstance(raw, str):
            import json
            try:
                return json.loads(raw)
            except (ValueError, TypeError):
                pass
        return raw

    return raw
