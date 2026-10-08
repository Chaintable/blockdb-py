"""Phase 6: `C` expressions, the operator plan, and the query chain.

Every example in the phase-6 design doc is pinned here, plus the four behaviours decided while
implementing it: cascaded filters fold instead of raising, chaining never mutates the receiver,
`and` / `or` raise instead of silently dropping a side, and `None` compiles to IS [NOT] NULL.

Run: `pytest test/test_phase6_operator_query.py`. test/ is gitignored and does not go into git.
"""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from blockdb import C, NormalTable
from blockdb.operator import filter, dedup
from blockdb._query import Query


# ---------------------------------------------------------------- 文档里的写法

def test_every_expression_in_the_doc_builds():
    """六期文档「字段与操作表达」那一节，逐行。"""
    assert filter((C.category == "Transfer") & (C.amount > 100)).to_dict()
    assert filter(C.category == "Transfer").filter(C.amount > 100).to_dict()
    assert filter((C.category == "Transfer") | (C.category == "Deposit")).to_dict()
    assert filter(~(C.category == "Mint")).to_dict()
    assert filter((C.amount >= 100) & (C.amount < 1000)).to_dict()
    assert filter(C.category.in_(["Transfer", "Deposit"])).to_dict()
    assert filter(C.category.not_in(["Mint", "Burn"])).to_dict()
    assert filter(C["from"] == "0x" + "0" * 39 + "1").to_dict()

    assert dedup("tx_id").to_dict()
    assert dedup("tx_id", "log_index").to_dict()
    assert filter(C.amount > 100).dedup("tx_id", "log_index").to_dict()

    op = filter(C.amount > 100)
    assert isinstance(op.to_dict(), dict)
    assert json.loads(op.to_json()) == op.to_dict()


def test_C_attribute_and_item_name_the_same_column():
    assert (C.amount > 1).to_sql() == (C["amount"] > 1).to_sql()


def test_C_does_not_answer_dunder_lookups():
    """否则 copy / pickle / repr 探测 dunder 时会拿到一个 Column，行为会很怪。"""
    with pytest.raises(AttributeError):
        C.__deepcopy__


# ---------------------------------------------------------------- 连续 filter 折叠

def test_cascaded_filter_folds_into_one_and():
    """文档写了 filter(A).filter(B)。旧实现直接 raise，理由是会产生两个 filter 算子挡住
    谓词下推——折叠成 And 之后这个理由就不成立了，而且跟 filter(A & B) 完全等价。"""
    chained = filter(C.category == "Transfer").filter(C.amount > 100).to_dict()
    combined = filter((C.category == "Transfer") & (C.amount > 100)).to_dict()
    assert chained == combined

    relations = chained["relations"]
    assert sum(1 for r in relations if "filter" in r) == 1


def test_filter_after_dedup_stays_a_separate_step():
    """折叠只发生在相邻的 filter 之间；dedup 隔开的两个 filter 各自独立，顺序也保持。"""
    rel = filter(C.a > 1).dedup("tx_id").filter(C.b > 2).to_dict()["relations"]
    kinds = [k for r in rel for k in r]
    assert kinds == ["read", "filter", "deduplicate", "filter"]


# ---------------------------------------------------------------- 链式不改自身

def test_chaining_never_mutates_the_receiver():
    """复用一个基础 op 分两支，两支不能互相污染。"""
    base = filter(C.chain == "op")
    base_before = base.to_dict()

    a = base.dedup("tx_id")
    b = base.filter(C.amount > 0)

    assert base.to_dict() == base_before          # base 没被改
    assert "deduplicate" not in str(b.to_dict())  # b 里没有 a 的 dedup
    assert a.to_dict() != b.to_dict()


# ---------------------------------------------------------------- and / or 保护

def test_python_and_raises_instead_of_dropping_a_side():
    """`A and B` 会返回后一个真值 -> 条件静默只剩一半。必须报错。"""
    with pytest.raises(TypeError, match="truth value"):
        (C.a == 1) and (C.b == 2)


def test_python_or_and_not_raise_too():
    with pytest.raises(TypeError, match="truth value"):
        (C.a == 1) or (C.b == 2)
    with pytest.raises(TypeError, match="truth value"):
        not (C.a == 1)


def test_missing_parentheses_is_reported_not_silently_accepted():
    """`C.a == 1 & C.b == 2`：`&` 优先级高于 `==`，先算 `1 & C.b`。"""
    with pytest.raises(TypeError):
        C.a == 1 & C.b == 2


# ---------------------------------------------------------------- SQL 编译

@pytest.mark.parametrize("expr,sql", [
    (C.amount > 100, "`amount` > 100"),
    (C.amount >= 100, "`amount` >= 100"),
    (C.name == "Transfer", "`name` = 'Transfer'"),
    (C.name != "Transfer", "`name` != 'Transfer'"),
    (C.ok == True, "`ok` = TRUE"),
    (C["from"] == "0xabc", "`from` = '0xabc'"),
    (C.data == b"\xde\xad", "`data` = '0xdead'"),
    (C.a.in_([1, 2]), "`a` IN (1, 2)"),
    (C.a.not_in(["x"]), "NOT (`a` IN ('x'))"),
    (C.a.in_([]), "1 = 0"),
    ((C.a == 1) & (C.b == 2), "(`a` = 1 AND `b` = 2)"),
    ((C.a == 1) | (C.b == 2), "(`a` = 1 OR `b` = 2)"),
    (~(C.a == 1), "NOT (`a` = 1)"),
])
def test_sql_compilation(expr, sql):
    assert expr.to_sql() == sql


def test_none_compiles_to_is_null():
    """`= NULL` 在 SQL 里永远不匹配任何行，只有 IS NULL 是对的。"""
    assert (C.a == None).to_sql() == "`a` IS NULL"        # noqa: E711
    assert (C.a != None).to_sql() == "`a` IS NOT NULL"    # noqa: E711


def test_none_cannot_be_ordered():
    with pytest.raises(ValueError, match="None"):
        (C.a > None).to_sql()


def test_string_literals_are_escaped():
    assert (C.a == "O'Brien").to_sql() == "`a` = 'O''Brien'"
    assert (C.a == "back\\slash").to_sql() == "`a` = 'back\\\\slash'"


def test_a_quote_cannot_break_out_of_the_literal():
    """经典注入形状：闭引号 + 追加条件。转义后整串仍是一个字面量。"""
    sql = (C.a == "' OR '1'='1").to_sql()
    assert sql == "`a` = ''' OR ''1''=''1'"
    assert sql.count("'") % 2 == 0


def test_backtick_in_a_column_name_is_rejected():
    with pytest.raises(ValueError, match="backtick"):
        (C["we`ird"] == 1).to_sql()


def test_unsupported_value_type_is_rejected():
    with pytest.raises(TypeError, match="filter"):
        (C.a == {"not": "a scalar"}).to_sql()


# ---------------------------------------------------------------- 查询链

class _Recorder:
    """记下 SDK 到底发了什么，不连服务端。"""

    def __init__(self):
        self.calls = []

    def filter_rows(self, table, filters, order_by, limit, offset):
        self.calls.append(("filter_rows", table, filters, order_by, limit, offset))
        return [{"id": 1}]

    def scan(self, sql):
        self.calls.append(("scan", sql))
        return [{"id": 1}]

    def scan_iter(self, sql):
        self.calls.append(("scan_iter", sql))
        return iter([{"id": 1}])


@pytest.fixture
def recorder(monkeypatch):
    """两个模块都要打桩：查询链走 _query 的 _client，find 走 _table.table 的。"""
    import blockdb._query as q
    import blockdb._table.table as t
    rec = _Recorder()
    monkeypatch.setattr(q, "_client", rec)
    monkeypatch.setattr(t, "_client", rec)
    return rec


def test_query_sends_the_compiled_where(recorder):
    NormalTable("demo.records").filter(
        (C.category == "Transfer") & (C.amount > 100)
    ).query(offset=0, limit=100, order_by="amount DESC, id ASC")

    assert recorder.calls == [(
        "filter_rows", "demo.records",
        "(`category` = 'Transfer' AND `amount` > 100)",
        "amount DESC, id ASC", 100, 0,
    )]


def test_query_defaults_mean_no_paging_and_no_ordering(recorder):
    NormalTable("demo.records").filter(C.a == 1).query()
    assert recorder.calls[0][3:] == ("", 0, 0)


def test_table_query_without_a_filter_sends_an_empty_condition(recorder):
    NormalTable("demo.records").query(limit=10)
    assert recorder.calls == [("filter_rows", "demo.records", "", "", 10, 0)]


def test_scan_builds_a_backticked_statement(recorder):
    NormalTable("demo.records").filter(C.amount > 100).scan()
    assert recorder.calls == [("scan", "SELECT * FROM `demo.records` WHERE `amount` > 100")]


def test_scan_carries_no_order_by_or_limit(recorder):
    """scan 服务端禁 ORDER BY / LIMIT，所以链上这两个东西不能漏进 SQL。"""
    NormalTable("demo.records").filter(C.a == 1).scan()
    sql = recorder.calls[0][1]
    assert "ORDER BY" not in sql.upper() and "LIMIT" not in sql.upper()


def test_scan_iter_uses_the_same_statement(recorder):
    list(NormalTable("demo.records").filter(C.a == 1).scan_iter())
    assert recorder.calls[0][0] == "scan_iter"
    assert recorder.calls[0][1] == "SELECT * FROM `demo.records` WHERE `a` = 1"


def test_chained_query_filters_are_anded(recorder):
    NormalTable("demo.records").filter(C.a == 1).filter(C.b == 2).query()
    assert recorder.calls[0][2] == "(`a` = 1 AND `b` = 2)"


def test_a_query_can_be_run_more_than_once(recorder):
    q = NormalTable("demo.records").filter(C.a == 1)
    q.query()
    q.scan()
    assert [c[0] for c in recorder.calls] == ["filter_rows", "scan"]


def test_branching_a_query_does_not_touch_the_original():
    base = NormalTable("demo.records").filter(C.a == 1)
    branch = base.filter(C.b == 2)
    assert base.where == "`a` = 1"
    assert branch.where == "(`a` = 1 AND `b` = 2)"


def test_where_is_readable_for_debugging():
    q = NormalTable("t").filter(C.a == 1)
    assert isinstance(q, Query) and q.where == "`a` = 1"


def test_filter_rejects_a_non_expression():
    with pytest.raises(TypeError):
        NormalTable("demo.records").filter("amount > 100")


# ---------------------------------------------------------------- 公开面

def test_the_dead_catalyst_filter_is_gone():
    """顶层 blockdb.filter 产出的 Catalyst JSON 没有任何消费方，六期删掉它，
    同名的两个 filter 也就不存在了。"""
    import blockdb
    assert not hasattr(blockdb, "filter")
    assert "filter" not in blockdb.__all__


def test_operator_class_is_not_public():
    """会议：移除 operator 类，只能由 filter() / dedup() 起链。"""
    import blockdb
    import blockdb.operator as op_mod
    assert not hasattr(blockdb, "Operator")
    assert sorted(op_mod.__all__) == ["dedup", "filter"]


def test_dedup_replaced_deduplicate():
    op = filter(C.a > 1)
    assert hasattr(op, "dedup") and not hasattr(op, "deduplicate")


def test_dedup_needs_at_least_one_column():
    with pytest.raises(ValueError):
        dedup()


def test_dedup_accepts_C_as_well_as_strings():
    assert dedup(C.tx_id).to_dict() == dedup("tx_id").to_dict()


# ---------------------------------------------------------------- find（一期改名）

def test_find_replaces_filter_rows(recorder):
    """一期定的名字：手写 SQL 条件那条路叫 find，跟读取面其余方法一个词汇。"""
    NormalTable("demo.records").find(filters="amount > 100", order_by="id asc", limit=5)
    assert recorder.calls == [("filter_rows", "demo.records", "amount > 100", "id asc", 5, 0)]


def test_find_defaults_to_the_whole_table(recorder):
    NormalTable("demo.records").find()
    assert recorder.calls == [("filter_rows", "demo.records", "", "", 0, 0)]


def test_filter_rows_is_gone():
    assert not hasattr(NormalTable("t"), "filter_rows")


def test_find_and_the_expression_form_reach_the_same_rpc(recorder):
    """两条路都落到 FilterRows：一条自己写 SQL，一条由 C 表达式编译出来。"""
    NormalTable("demo.records").find(filters="`amount` > 100")
    NormalTable("demo.records").filter(C.amount > 100).query()
    assert [c[0] for c in recorder.calls] == ["filter_rows", "filter_rows"]
    assert recorder.calls[0][2] == recorder.calls[1][2]


# ---------------------------------------------------------------- select

def test_select_puts_the_columns_into_the_scan_statement(recorder):
    NormalTable("demo.records").filter(C.amount > 100).select(C.id, "amount").scan()
    assert recorder.calls == [
        ("scan", "SELECT `id`, `amount` FROM `demo.records` WHERE `amount` > 100")]


def test_select_before_or_after_filter_is_the_same(recorder):
    t = NormalTable("demo.records")
    t.select(C.id).filter(C.a == 1).scan()
    t.filter(C.a == 1).select(C.id).scan()
    assert recorder.calls[0] == recorder.calls[1]


def test_select_without_filter_scans_the_whole_table(recorder):
    list(NormalTable("demo.records").select(C.id, C.amount).scan_iter())
    assert recorder.calls == [("scan_iter", "SELECT `id`, `amount` FROM `demo.records`")]


def test_a_later_filter_keeps_the_selected_columns(recorder):
    NormalTable("demo.records").select(C.id).filter(C.a == 1).filter(C.b == 2).scan()
    assert recorder.calls[0][1] == "SELECT `id` FROM `demo.records` WHERE (`a` = 1 AND `b` = 2)"


def test_a_second_select_replaces_the_first(recorder):
    NormalTable("demo.records").select(C.id, C.a).select(C.b).scan()
    assert recorder.calls[0][1] == "SELECT `b` FROM `demo.records`"


def test_select_does_not_touch_the_receiver():
    base = NormalTable("demo.records").filter(C.a == 1)
    base.select(C.id)
    assert base._columns == ()


def test_query_warns_that_select_has_no_effect_and_sends_the_same_request(recorder, capsys):
    NormalTable("demo.records").filter(C.a == 1).select(C.id, C.amount).query(limit=5)
    assert recorder.calls == [("filter_rows", "demo.records", "`a` = 1", "", 5, 0)]
    err = capsys.readouterr().err
    assert "select(id, amount) has no effect on query()" in err


def test_query_without_select_does_not_warn(recorder, capsys):
    NormalTable("demo.records").filter(C.a == 1).query()
    assert capsys.readouterr().err == ""


def test_select_rejects_bad_columns():
    t = NormalTable("demo.records")
    with pytest.raises(ValueError, match="at least one"):
        t.select()
    with pytest.raises(TypeError, match="select"):
        t.select(C.a > 1)
    with pytest.raises(TypeError, match="select"):
        t.select("")
    with pytest.raises(ValueError, match="backtick"):
        t.select("a`b").scan()


# ---------------------------------------------------------------- scan with no sql

def test_table_scan_without_sql_reads_the_whole_table(recorder):
    NormalTable("token.token.sonic").scan()
    assert recorder.calls == [("scan", "SELECT * FROM `token.token.sonic`")]


def test_table_scan_iter_without_sql_reads_the_whole_table(recorder):
    list(NormalTable("token.token.sonic").scan_iter())
    assert recorder.calls == [("scan_iter", "SELECT * FROM `token.token.sonic`")]


def test_table_scan_with_sql_still_forwards_it_untouched(recorder):
    NormalTable("ignored").scan("SELECT id FROM `other.t`")
    list(NormalTable("ignored").scan_iter("SELECT id FROM `other.t`"))
    assert recorder.calls == [("scan", "SELECT id FROM `other.t`"),
                              ("scan_iter", "SELECT id FROM `other.t`")]
