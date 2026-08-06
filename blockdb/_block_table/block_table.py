"""L2 BlockTable — blockDB block-level table.

薄包装：delegate 到 `grpc_client.blockdb`。
"""

from blockdb._grpc_client import blockdb as _client


class BlockTable:
    def __init__(self, name: str):
        self.name = name

    def __repr__(self):
        return f"BlockTable({self.name!r})"

    def get_state(self, state_id, current_block=None):
        return _client.get_state(self.name, state_id, current_block)

    def get_event(self, event_id, current_block=None):
        return _client.get_event(self.name, event_id, current_block)

    def get_block_rows(self, block):
        return _client.get_block_rows(self.name, block)

    def upsert_block(self, block, rows, sync: bool = False):
        """写入/更新某个 block 的行。"""
        return _client.upsert_block(self.name, block, rows, sync)

    def upsert_block_bundle(self, bundle, rows, sync: bool = False):
        """按 bundle 批量写入/更新行。"""
        return _client.upsert_block_bundle(self.name, bundle, rows, sync)

    def batch_upsert_block_bundle(self, bundle, rows):
        """按 bundle 大批量写：行数据经 S3 上传，gRPC 上只过元信息，返回 job_id。

        行数很多（gRPC 单消息塞不下）时用这个；行数不多用 upsert_block_bundle 更直接。
        整个 bundle 按覆盖写处理。导入在服务端异步执行，本方法返回不代表数据已落库，
        也拿不到导入结果；提交后想反悔用 cancel_batch_write_job(job_id)。
        """
        return _client.batch_upsert_block_bundle(self.name, bundle, rows)

    def cancel_batch_write_job(self, job_id):
        """取消一个已提交的 batch write job（幂等；已经导完的取消不回滚）。"""
        return _client.cancel_batch_write_job(self.name, job_id)

    @property
    def meta(self):
        raise NotImplementedError("Phase 8 — Meta proto 未定稿")
