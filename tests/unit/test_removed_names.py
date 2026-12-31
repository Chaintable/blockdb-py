"""_removed: old names fail with a message naming the replacement, without changing live names."""
import pytest

import blockdb
from blockdb import EventTable, NormalTable, StateTable, TimeTable
from blockdb._removed import (
    BLOCK_TABLE_METHODS,
    DOCS,
    NORMAL_TABLE_METHODS,
    REMOVED_NAMES,
    TIME_TABLE_METHODS,
    RemovedAttributeError,
    RemovedNameError,
)

OLD_NAMES = sorted(REMOVED_NAMES["blockdb"])


@pytest.mark.parametrize("name", OLD_NAMES)
def test_from_import_names_the_replacement(name):
    with pytest.raises(RemovedNameError) as exc:
        exec(f"from blockdb import {name}", {})
    assert isinstance(exc.value, ImportError)
    assert f"blockdb.{name} was removed; use {REMOVED_NAMES['blockdb'][name]}" in str(exc.value)
    assert DOCS in str(exc.value)


def test_from_import_inside_a_function_and_with_other_names():
    def old_code():
        from blockdb import NormalTable, Table  # noqa: F401

    with pytest.raises(RemovedNameError, match="use NormalTable"):
        old_code()


def test_attribute_access_names_the_replacement():
    with pytest.raises(RemovedAttributeError, match=r"blockdb\.Aligned was removed; use Subscribe"):
        blockdb.Aligned


@pytest.mark.parametrize("name", OLD_NAMES)
def test_probing_an_old_name_still_answers(name):
    # Compatibility shims call hasattr/getattr with a default; those must not start raising.
    assert not hasattr(blockdb, name)
    assert getattr(blockdb, name, None) is None


def test_unknown_names_fail_as_before():
    with pytest.raises(ImportError, match="cannot import name 'NoSuchThing'") as exc:
        exec("from blockdb import NoSuchThing", {})
    assert not isinstance(exc.value, RemovedNameError)
    with pytest.raises(AttributeError) as exc:
        blockdb.NoSuchThing
    assert not isinstance(exc.value, RemovedAttributeError)


@pytest.mark.parametrize("name", OLD_NAMES)
def test_old_names_are_really_gone(name):
    assert name not in vars(blockdb)
    assert name not in blockdb.__all__


TABLES = [
    (NormalTable("demo.records"), NORMAL_TABLE_METHODS),
    (EventTable("demo.events.eth"), BLOCK_TABLE_METHODS),
    (StateTable("demo.states.eth", "0xabc"), BLOCK_TABLE_METHODS),
    (TimeTable("demo.prices"), TIME_TABLE_METHODS),
]


@pytest.mark.parametrize("table,methods", TABLES, ids=lambda v: type(v).__name__ if not isinstance(v, dict) else "")
def test_old_methods_name_the_replacement(table, methods):
    cls = type(table).__name__
    for name, hint in methods.items():
        assert not hasattr(type(table), name), f"{cls}.{name} is live; drop it from the removed table"
        with pytest.raises(RemovedAttributeError) as exc:
            getattr(table, name)
        assert f"{cls}.{name}() was removed; use {hint}" in str(exc.value)
        assert not hasattr(table, name)


def test_examples_of_method_hints():
    with pytest.raises(AttributeError, match=r"NormalTable\.get_row\(\) was removed; use get\(row_id\)"):
        NormalTable("demo.records").get_row("a")
    with pytest.raises(AttributeError, match=r"EventTable\.upsert_block\(\) was removed; use write\(rows, block_id\)"):
        EventTable("demo.events.eth").upsert_block([], "0xabc")


def test_read_hints_keep_the_block_or_time():
    # The old readers took the block or time as an argument; a hint that only said get(id) would
    # lead to code that runs and silently reads the latest value instead.
    for table, name, expected in (
        (TimeTable("demo.prices"), "get_value", "TimeTable(table_id, time_at).get(row_id)"),
        (EventTable("demo.events.eth"), "get_event", "EventTable(table_id, block_id).get(event_id)"),
        (StateTable("demo.states.eth"), "get_state", "StateTable(table_id, block_id).get(state_id)"),
    ):
        with pytest.raises(RemovedAttributeError) as exc:
            getattr(table, name)
        assert expected in str(exc.value) and "constructor" in str(exc.value)


def test_live_attributes_and_unknown_ones_are_untouched():
    t = NormalTable("demo.records")
    assert t.name == "demo.records" and callable(t.get) and repr(t) == "NormalTable('demo.records')"
    with pytest.raises(AttributeError) as exc:
        t.no_such_method
    assert not isinstance(exc.value, RemovedAttributeError)
    assert "'NormalTable' object has no attribute 'no_such_method'" in str(exc.value)
