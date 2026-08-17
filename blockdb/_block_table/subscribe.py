"""L2 Subscribe — 订阅 L2 block 事件，对外 yield `(table_id, Block)` 元组.

用户典型用法：
    # 单表
    sub = Subscribe(tables=[t])
    for _, block in sub.listen():
        ...

    # 多表：一般交给 Aligned 做对齐，用户不直接消费 sub
    sub = Subscribe(tables=[t1, t2, t3])
    aligned = Aligned(sub, loose_align=[...], strict_align=[...])
    for block in aligned.listen():
        ...

设计：yield `(table_id, block)` 而非裸 `Block`，因为多表场景需要 table_id
做对齐判断；`created_at` 作为重连游标是 Subscribe 内部状态，不对外 yield。

**listen() 是长驻的，只有 close()（或消费方关掉生成器）才会结束。** 流断了就重连：
服务端把流正常收尾（空闲超时、重启、rebalance 都会）和报错断开一样，都只是"这一条
连接没了"，不代表"没有更多事件了"——早先版本把前者当成正常收尾直接 return，上游一停
写，整条实时管道就跟着退出，上游恢复也没人再订阅。

重连会带上游标，服务端把断流期间的事件回放出来（prod 实测：游标 5 分钟前 → 0.3s
内收到积压事件）。但服务端的回放窗口只有 1 小时（max_lookback），游标比这更老会被
直接拒掉，所以重连前会把游标夹到 CURSOR_MAX_AGE_S 以内——夹掉的那一段块会漏，
靠调用方按高度补洞（见 blockx Pipeline.backfill）。
"""

import threading
import time

from blockdb._grpc_client import blockdb as _client
from blockdb._block_table.block import Block
from blockdb._time_str import to_epoch as _to_epoch

RECONNECT_MIN_S = 1          # 首次重连前等多久
RECONNECT_MAX_S = 30         # 退避上限：一直连不上时最多这么久试一次
RECONNECT_LOG_INTERVAL_S = 60   # 重连日志最多这么密（服务端频繁收流时别刷屏）
# 重连游标最多允许多老。服务端对 start_timestamp 有回放窗口（max_lookback，默认 1h），
# 超了直接 INVALID_ARGUMENT 拒掉。上游停写几小时的话，游标就一直停在最后一条事件上、
# 越来越老——不夹一下的话，等上游恢复时我们已经连不上了，等于白重连。留足余量取 30min。
CURSOR_MAX_AGE_S = 30 * 60


class Subscribe:
    def __init__(self, tables=None, start_at=None):
        """`start_at` = 起始游标，`None` 从最新开始。

        收两种写法：**时间字符串**（RFC3339 `'2026-08-17T00:00:00Z'` / `+08:00`，
        或 `'YYYY-MM-DD HH:MM[:SS]'`；不带时区的当 UTC）和 **epoch 秒**（int）。
        wire 上这个游标是 int64 秒（服务端 `created_at`），所以字符串在这里就换算掉。
        收字符串是因为用户手里的时间基本都是串——`block.timestamp` 就是 RFC3339；
        以前只收 int，传串会在 `listen()` 里炸出一句看不懂的
        `'<' not supported between instances of 'str' and 'int'`。
        """
        self.tables = tables or []
        self.start_at = _to_epoch(start_at)
        self._call = None       # 当前底层 gRPC call，close() 靠它叫停阻塞中的 recv
        self._stop = threading.Event()   # 置位 = 别再重连了（顺带把退避里的等待叫醒）

    def close(self):
        """叫停 listen()：取消当前订阅流，正卡在等事件的迭代随即结束。

        可以从**别的线程**调用（gRPC 允许跨线程 cancel）——这正是它存在的意义：
        消费方主线程被 `for ... in listen()` 阻塞时，没有别的办法关掉订阅。
        """
        self._stop.set()
        self._cancel_call()

    def _cancel_call(self):
        """只取消当前这条流，不影响"还要不要继续订"（listen() 收摊时用）。"""
        call, self._call = self._call, None
        if call is not None:
            try:
                call.cancel()
            except Exception:   # 已经断了/已取消，无所谓
                pass

    def _table_ids(self):
        # 去重（保序）：两栖表既是 Aligned 的 trigger 又是 depends，调用方常写成
        # `loose + strict` 直接传进来，同一张表会出现两次，订两遍只会白收一份重复事件。
        seen = set()
        ids = []
        for t in self.tables:
            name = getattr(t, "name", t)
            if name not in seen:
                seen.add(name)
                ids.append(name)
        return ids

    def listen(self):
        """长驻 yield `(table_id, Block)`；流断了就退避重连，直到 close()。"""
        start = self.start_at
        table_ids = self._table_ids()
        wait = RECONNECT_MIN_S
        last_log = 0.0
        muted = 0        # 上次打印之后又悄悄重连了几次（服务端每来一条就收流时会很密）
        try:
            while not self._stop.is_set():
                start = _fresh_enough(start)   # 游标太老服务端会拒（见 CURSOR_MAX_AGE_S）
                try:
                    for ev in _client.subscribe_l2(table_ids, start,
                                                   self._remember_call):
                        if ev.created_at:
                            start = ev.created_at   # 重连游标：从最后一条事件之后续
                        wait = RECONNECT_MIN_S      # 收到事件 = 这条连接是好的，退避归零
                        yield ev.table_id, Block.from_block_data(ev.block)
                    why = "服务端正常结束了订阅流"
                except Exception as e:   # noqa: BLE001 —— 任何异常都只是"这条连接没了"
                    if self._stop.is_set():
                        break            # 是我们自己 cancel 的，不是故障
                    if start is not None and _rejected_request(e):
                        # 服务端嫌请求不对，最常见就是游标超出回放窗口。带着同一个游标
                        # 重试多少次都一样，干脆丢掉游标只听新块（漏的块靠补洞找回）。
                        start = None
                        why = f"服务端拒了这次订阅（{e}）→ 丢掉游标、只听新块"
                    else:
                        why = f"订阅流中断（{type(e).__name__}: {e}）"
                if self._stop.is_set():
                    break
                # 打出来：以前这里是静默 continue，连不上时表现为"卡住不动"，没法排查。
                # 但也别刷屏——最多每 RECONNECT_LOG_INTERVAL_S 打一行，中间的记个数。
                now = time.monotonic()
                if now - last_log >= RECONNECT_LOG_INTERVAL_S:
                    more = f"（这之前还重连了 {muted} 次）" if muted else ""
                    cursor = "带游标续（服务端回放断流期间的事件）" if start is not None \
                        else "不带游标，只听新块"
                    print(f"[subscribe] {why} → {wait}s 后重连{more}"
                          f"（{len(table_ids)} 张表，{cursor}）", flush=True)
                    last_log, muted = now, 0
                else:
                    muted += 1
                if self._stop.wait(wait):   # 等退避；close() 会立刻把它叫醒
                    break
                wait = min(wait * 2, RECONNECT_MAX_S)
        finally:
            # 消费方 break/close 生成器时，别把底层流漏在那。只取消流、不置 _stop，
            # 这样同一个 Subscribe 还能再 listen() 一次（close() 过的除外）。
            self._cancel_call()

    def _remember_call(self, call):
        self._call = call
        if self._stop.is_set():   # close() 和新建流撞上了：补一刀，别留下没人管的流
            self._cancel_call()


def _fresh_enough(start):
    """把重连游标夹进服务端的回放窗口内（见 CURSOR_MAX_AGE_S）。None 原样返回。"""
    if start is None:
        return None
    floor = int(time.time()) - CURSOR_MAX_AGE_S
    return floor if start < floor else start


def _rejected_request(e) -> bool:
    """服务端明确说"你这个请求不行"（INVALID_ARGUMENT），而不是连接层面的故障。"""
    try:
        import grpc
        return isinstance(e, grpc.RpcError) and e.code() == grpc.StatusCode.INVALID_ARGUMENT
    except Exception:   # 没装 grpc / 拿不到 code：当普通故障处理
        return False
