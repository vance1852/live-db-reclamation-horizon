"""版本管理与在线回收引擎的语义核对。"""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from run_timeline import run_timeline
from versionstore import StoreError, VersionStore

FIXTURES = Path(__file__).parent / "fixtures"


def build_db(path, *, segments=(), versions=(), transactions=(), consumers=(), readers=()):
    """按内存中的行生成一个与装载产物同构的数据库文件。"""
    with closing(sqlite3.connect(path)) as db:
        db.executescript(
            """
            CREATE TABLE segments(id TEXT PRIMARY KEY, range_id TEXT, lo INTEGER, hi INTEGER, bytes INTEGER);
            CREATE TABLE versions(range_id TEXT, row_key TEXT, pos INTEGER, op TEXT, value TEXT);
            CREATE TABLE transactions(id TEXT PRIMARY KEY, begin_pos INTEGER, commit_pos INTEGER, ranges TEXT);
            CREATE TABLE consumers(id TEXT PRIMARY KEY, ranges TEXT, cursor INTEGER, until INTEGER);
            CREATE TABLE readers(id TEXT PRIMARY KEY, range_id TEXT, cut INTEGER);
            """
        )
        db.executemany("INSERT INTO segments VALUES(?,?,?,?,?)", segments)
        db.executemany("INSERT INTO versions VALUES(?,?,?,?,?)", versions)
        db.executemany("INSERT INTO transactions VALUES(?,?,?,?)", transactions)
        db.executemany("INSERT INTO consumers VALUES(?,?,?,?)", consumers)
        db.executemany("INSERT INTO readers VALUES(?,?,?)", readers)
        db.commit()
    return path


class StoreCase(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "test.db"

    def open_store(self, capacity=10**9):
        return VersionStore(self.path, capacity_bytes=capacity)


class FixtureReplayTest(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    def replay(self, case):
        return run_timeline(FIXTURES / case, Path(self.directory.name) / f"{case}.db")

    def test_active_reader_and_idle_range(self):
        results = self.replay("active-reader-and-idle-range")
        self.assertEqual(len(results), 5)
        vacuum_south, read_stay, close, vacuum_north, final = results

        # 消费者 south-track 仍确认在 10，s0 内只有旧版本，可回收。
        self.assertEqual(vacuum_south["result"]["reclaimed"], ["s0"])
        self.assertEqual(vacuum_south["result"]["reclaimed_bytes"], 390)
        # 读会话按原断面读到已提交行。
        self.assertEqual(read_stay["result"]["value"], "甲")
        self.assertEqual(read_stay["result"]["cut"], 6)
        self.assertTrue(close["result"]["ok"])
        # 读会话关闭后 north 无保留承诺；south 的消费者不牵制无关范围。
        self.assertEqual(vacuum_north["result"]["reclaimed"], ["n0"])

        status = final["result"]
        # 删除始终未确认：字节继续计费，未决部分保留。
        self.assertEqual(status["capacity"]["usage"], 840)
        self.assertEqual(status["capacity"]["uncertain_bytes"], 840)
        self.assertFalse(status["capacity"]["over_budget"])
        self.assertEqual(
            {op["segment_id"] for op in status["pending_operations"]}, {"s0", "n0"}
        )
        consumer = status["consumers"]["south-track"]
        self.assertEqual(consumer["cursor"], 10)
        self.assertTrue(consumer["position_valid"])

    def test_range_vacuum_crosses_consumer_expiry(self):
        results = self.replay("range-vacuum-crosses-consumer-expiry")
        self.assertEqual(len(results), 14)
        (vac_e1, close, vac_w, changes, expire, vac_e2, unknown,
         write, restart, resume, confirm, initialize, changes_w, final) = results

        # 读会话 cut=7 与消费者游标 9 共同保留 east，e1/e2 都不能回收。
        self.assertEqual(vac_e1["result"]["reclaimed"], [])
        self.assertTrue(close["result"]["ok"])
        # west 的保留位置是 min(9, 18)=9，w1 [0,9] 可回收。
        self.assertEqual(vac_w["result"]["reclaimed"], ["w1"])

        # 消费者按自己的已确认位置接到完整事务：跨范围的 cross 整体投递。
        outcome = changes["result"]
        self.assertTrue(outcome["ok"])
        self.assertEqual([t["id"] for t in outcome["transactions"]], ["cross", "implicit@16", "w"])
        cross = outcome["transactions"][0]
        self.assertEqual(
            {(v["range_id"], v["row_key"], v["value"]) for v in cross["versions"]},
            {("east", "x", "新"), ("west", "y", "新")},
        )
        self.assertEqual(outcome["transactions"][1]["versions"][0]["op"], "delete")
        self.assertEqual(outcome["cursor"], 18)

        self.assertEqual(expire["result"]["status"], "expired")
        # 过期后 east 只剩当前状态承诺，e1 可回收、含现值的 e2 不可。
        self.assertEqual(vac_e2["result"]["reclaimed"], ["e1"])
        self.assertEqual(unknown["result"]["state"], "unknown")

        # 删除未确认仍计费：2200 + 420 = 2620 超出 2500 预算；
        # 唯一活跃消费者过期也释放不了字节，只能推迟并保留未决部分。
        self.assertTrue(write["result"]["ok"])
        self.assertEqual(write["result"]["usage"], 2620)
        self.assertTrue(write["result"]["over_budget"])
        self.assertEqual(write["result"]["relief"], [])

        # 重启依据持久记录继续未决回收，而不是当作已完成。
        self.assertEqual(restart["result"]["recovered"]["continued"], ["w1"])
        self.assertEqual(restart["result"]["recovered"]["damaged"], [])

        # 过期消费者的旧位置失效，要求重新初始化而不是当作已收到。
        self.assertFalse(resume["result"]["ok"])
        self.assertEqual(resume["result"]["reason"], "consumer_expired")
        self.assertEqual(resume["result"]["required"], "reinitialize")

        # 确认删除后释放字节，回落到预算内。
        self.assertEqual(confirm["result"]["released_bytes"], 400)
        self.assertEqual(confirm["result"]["usage"], 2220)

        # 重新初始化后的读取位置可查询。
        self.assertEqual(initialize["result"]["position"], 22)
        west_changes = changes_w["result"]
        self.assertTrue(west_changes["ok"])
        self.assertEqual(west_changes["transactions"], [])
        self.assertEqual(west_changes["cursor"], 18)

        status = final["result"]
        self.assertEqual(status["capacity"]["usage"], 2220)
        self.assertEqual(status["capacity"]["uncertain_bytes"], 450)
        self.assertFalse(status["capacity"]["over_budget"])
        self.assertEqual(
            [op["segment_id"] for op in status["pending_operations"]], ["w1"]
        )
        self.assertEqual(status["consumers"]["c-cross"]["cursor"], 22)
        self.assertTrue(status["consumers"]["c-cross"]["position_valid"])
        self.assertEqual(status["ranges"]["east"]["releasable_bytes"], 0)
        self.assertEqual(status["ranges"]["west"]["releasable_bytes"], 0)


class SnapshotReadTest(StoreCase):
    def test_read_session_keeps_original_cut(self):
        build_db(
            self.path,
            segments=[("a1", "r1", 0, 9, 100), ("b1", "r1", 10, 20, 100)],
            versions=[("r1", "k", 3, "put", "甲"), ("r1", "k", 10, "put", "乙")],
            readers=[("rd", "r1", 6)],
        )
        with self.open_store() as store:
            self.assertEqual(store.read("rd", "k")["value"], "甲")
            store.write("r1", "k", 21, "丙", 50)
            # 新写不影响已固定的断面。
            self.assertEqual(store.read("rd", "k")["value"], "甲")
            store.close_reader("rd")
            with self.assertRaises(StoreError) as ctx:
                store.read("rd", "k")
            self.assertEqual(ctx.exception.code, "unknown_reader")

    def test_delete_opacity_and_open_reader_guard(self):
        build_db(
            self.path,
            segments=[("a1", "r1", 0, 9, 100), ("b1", "r1", 10, 20, 100)],
            versions=[("r1", "k", 3, "put", "甲"), ("r1", "k", 8, "delete", None)],
        )
        with self.open_store() as store:
            store.open_reader("gone", "r1", 9)
            self.assertIsNone(store.read("gone", "k")["value"])
            store.open_reader("early", "r1", 5)
            self.assertEqual(store.read("early", "k")["value"], "甲")

    def test_close_reader_only_releases_own_promise(self):
        build_db(
            self.path,
            segments=[("a1", "r1", 0, 9, 100), ("b1", "r1", 10, 20, 100)],
            versions=[
                ("r1", "k", 3, "put", "甲"),
                ("r1", "k", 10, "put", "乙"),
                ("r1", "k", 15, "put", "丙"),
            ],
            consumers=[("c", "r1", 5, 50)],
            readers=[("rd6", "r1", 6), ("rd8", "r1", 8)],
        )
        with self.open_store() as store:
            self.assertEqual(store.vacuum_request("r1")["reclaimed"], [])
            store.close_reader("rd6")
            # 别的消费者不因此前进，另一读会话的承诺仍然有效。
            self.assertEqual(store.vacuum_request("r1")["reclaimed"], [])
            self.assertEqual(store.consumer_status("c")["cursor"], 5)
            store.close_reader("rd8")
            outcome = store.vacuum_request("r1")
            self.assertEqual(outcome["reclaimed"], ["a1"])
            self.assertEqual(store.consumer_status("c")["cursor"], 5)
            # 消费者仍可按自己的位置接到完整变更。
            changes = store.read_changes("c")
            self.assertTrue(changes["ok"])
            self.assertEqual([t["commit_pos"] for t in changes["transactions"]], [10, 15])


class TransactionReclaimTest(StoreCase):
    def setUp(self):
        super().setUp()
        build_db(
            self.path,
            segments=[
                ("a1", "r1", 0, 9, 100), ("b1", "r1", 10, 20, 100),
                ("a2", "r2", 0, 9, 100), ("b2", "r2", 10, 20, 100),
            ],
            versions=[
                ("r1", "k", 5, "put", "旧"), ("r1", "k", 13, "put", "新"),
                ("r2", "k", 5, "put", "旧"), ("r2", "k", 13, "put", "新"),
            ],
            transactions=[("t", 10, 13, "r1|r2")],
            consumers=[("c", "r1", 9, 50)],
        )

    def test_cross_range_transaction_not_cut(self):
        with self.open_store() as store:
            # 消费者只订 r1，但事务 t 涉及 r2：跨分区承诺约束相关范围。
            self.assertEqual(store.vacuum_request("r2")["reclaimed"], ["a2"])
            self.assertEqual(store.vacuum_request("r1")["reclaimed"], ["a1"])
            # 含事务版本的 b1/b2 都不能从中段剪断。
            self.assertEqual(store.vacuum_request("r1")["reclaimed"], [])
            self.assertEqual(store.vacuum_request("r2")["reclaimed"], [])

            # 只订 r1 的消费者也接到完整事务（含 r2 的版本）。
            changes = store.read_changes("c")
            self.assertTrue(changes["ok"])
            self.assertEqual(len(changes["transactions"]), 1)
            self.assertEqual(
                {v["range_id"] for v in changes["transactions"][0]["versions"]},
                {"r1", "r2"},
            )
            self.assertEqual(changes["cursor"], 13)

            # 确认后写入更新版本，事务旧版本所在段才可回收。
            store.write("r1", "k", 21, "现", 40)
            store.write("r2", "k", 21, "现", 40)
            self.assertEqual(store.vacuum_request("r1")["reclaimed"], ["b1"])
            self.assertEqual(store.vacuum_request("r2")["reclaimed"], ["b2"])


class ConsumerLifecycleTest(StoreCase):
    def setUp(self):
        super().setUp()
        build_db(
            self.path,
            segments=[("a1", "r1", 0, 9, 300), ("b1", "r1", 10, 20, 300)],
            versions=[("r1", "k", 3, "put", "旧"), ("r1", "k", 12, "put", "新")],
            consumers=[("c", "r1", 5, 50)],
        )

    def test_expired_consumer_must_reinitialize(self):
        with self.open_store() as store:
            store.expire("c")
            outcome = store.read_changes("c")
            self.assertFalse(outcome["ok"])
            self.assertEqual(outcome["reason"], "consumer_expired")
            status = store.consumer_status("c")
            self.assertFalse(status["position_valid"])
            self.assertEqual(status["required_action"], "reinitialize")
            outcome = store.initialize("c", "r1")
            self.assertEqual(outcome["position"], 12)
            self.assertTrue(store.consumer_status("c")["position_valid"])
            self.assertEqual(store.read_changes("c")["transactions"], [])

    def test_reclaimed_position_not_treated_as_received(self):
        with self.open_store() as store:
            # c 确认到 5，a1 中只有 3 号版本：无人引用，可回收。
            self.assertEqual(store.vacuum_request("r1")["reclaimed"], ["a1"])
            # 已确认位置在删除区间之后的消费者不受影响。
            self.assertEqual(store.read_changes("c")["cursor"], 12)
            # 新申领若落在已回收区间内则拒绝，而不是当作已收到。
            with self.assertRaises(StoreError) as ctx:
                store.subscribe("late", "r1", 2, 50)
            self.assertEqual(ctx.exception.code, "position_reclaimed")
            store.subscribe("fine", "r1", 5, 50)
            self.assertTrue(store.read_changes("fine")["ok"])
            # 活跃消费者用仍受保护的旧引用续接是允许的。
            self.assertTrue(store.resume("c", 12)["ok"])

    def test_resume_rejects_expired_and_unknown_positions(self):
        with self.open_store() as store:
            self.assertEqual(store.resume("c", 99)["reason"], "position_unknown")
            store.expire("c")
            self.assertEqual(store.resume("c", 5)["reason"], "consumer_expired")


class VacuumRecoveryTest(StoreCase):
    def setUp(self):
        super().setUp()
        build_db(
            self.path,
            segments=[("a1", "r1", 0, 9, 400), ("b1", "r1", 10, 20, 400)],
            versions=[("r1", "k", 3, "put", "旧"), ("r1", "k", 12, "put", "新")],
        )

    def test_unconfirmed_unlink_stays_billed(self):
        with self.open_store(capacity=1000) as store:
            self.assertEqual(store.vacuum_request("r1")["reclaimed"], ["a1"])
            self.assertEqual(store.usage(), 800)
            self.assertEqual(store.uncertain_bytes(), 400)
            outcome = store.unlink_confirm("a1")
            self.assertEqual(outcome["released_bytes"], 400)
            self.assertEqual(store.usage(), 400)

    def test_restart_continues_pending_and_cancels_planned(self):
        with self.open_store() as store:
            store.vacuum_request("r1")
            # 模拟另一次回收只到计划阶段就崩溃。
            with store._db:
                store._db.execute(
                    "INSERT INTO vs_ops VALUES('b1','r1',10,20,400,12,'planned')"
                )
            recovered = store.restart()["recovered"]
            self.assertEqual(recovered["continued"], ["a1"])
            self.assertEqual(recovered["cancelled"], ["b1"])
            # 取消的段恢复为 live，版本仍在；未决的 a1 等待确认。
            self.assertEqual(store.vacuum_request("r1")["reclaimed"], [])
            with closing(sqlite3.connect(self.path)) as db:
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM versions").fetchone()[0], 1
                )
            store.unlink_confirm("a1")
            self.assertEqual(store.usage(), 400)

    def test_missing_segment_is_damaged_not_readable(self):
        with self.open_store(capacity=1000) as store:
            store.vacuum_request("r1")
            # 模拟文件丢失：段行消失但删除从未确认。
            with store._db:
                store._db.execute("DELETE FROM segments WHERE id='a1'")
            recovered = store.restart()["recovered"]
            self.assertEqual(recovered["damaged"], ["a1"])
            # 容量中保留不确定部分。
            self.assertEqual(store.uncertain_bytes(), 400)
            self.assertEqual(store.usage(), 800)
            status = store.status()
            self.assertTrue(status["ranges"]["r1"]["damaged"])
            # 不能认为所有关系都可读取：旧位置申领被拒绝。
            with self.assertRaises(StoreError) as ctx:
                store.subscribe("c", "r1", 0, 50)
            self.assertEqual(ctx.exception.code, "position_reclaimed")
            with self.assertRaises(StoreError) as ctx:
                store.open_reader("rd", "r1", 5)
            self.assertEqual(ctx.exception.code, "snapshot_reclaimed")


class BudgetTest(StoreCase):
    def test_over_budget_expires_blocking_consumer(self):
        build_db(
            self.path,
            segments=[("a1", "r1", 0, 9, 300), ("b1", "r1", 10, 20, 300)],
            versions=[("r1", "k", 3, "put", "旧"), ("r1", "k", 12, "put", "新")],
            consumers=[("c", "r1", 0, 50)],
        )
        with self.open_store(capacity=1000) as store:
            # 消费者游标 0 保留全部历史，回收无法进行。
            self.assertEqual(store.vacuum_request("r1")["reclaimed"], [])
            outcome = store.write("r1", "k2", 21, "v", 500)
            self.assertTrue(outcome["ok"])
            self.assertEqual(outcome["usage"], 1100)
            self.assertTrue(outcome["over_budget"])
            # 明确要求最阻塞的消费者重新初始化；已接受的提交保留。
            self.assertEqual(outcome["relief"][0]["consumer"], "c")
            self.assertEqual(outcome["relief"][0]["required"], "reinitialize")
            self.assertEqual(store.consumer_status("c")["status"], "expired")
            # 段删除确认前字节仍计费；已接受的提交保留。
            self.assertEqual(store.usage(), 1100)
            # 确认删除后回落到预算内。
            store.unlink_confirm("a1")
            self.assertEqual(store.usage(), 800)
            self.assertFalse(store.capacity_report()["over_budget"])


class ConcurrencyTest(StoreCase):
    def test_local_connections_run_concurrently(self):
        build_db(
            self.path,
            segments=[("a1", "r1", 0, 9, 100)],
            versions=[("r1", "k", 3, "put", "甲")],
        )
        with self.open_store() as store:
            # 本机另一个连接开启长读，引擎连接继续更新。
            with closing(sqlite3.connect(self.path)) as other:
                other.execute("PRAGMA busy_timeout=5000")
                other.execute("BEGIN")
                self.assertEqual(
                    other.execute("SELECT COUNT(*) FROM versions").fetchone()[0], 1
                )
                store.write("r1", "k", 10, "乙", 50)
                # 长读保持自己的断面，提交后才看到新写。
                self.assertEqual(
                    other.execute("SELECT COUNT(*) FROM versions").fetchone()[0], 1
                )
                other.commit()
                self.assertEqual(
                    other.execute("SELECT COUNT(*) FROM versions").fetchone()[0], 2
                )


class StatusTest(StoreCase):
    def test_status_reports_retention_and_positions(self):
        build_db(
            self.path,
            segments=[("a1", "r1", 0, 9, 100), ("b1", "r1", 10, 20, 100)],
            versions=[("r1", "k", 3, "put", "旧"), ("r1", "k", 12, "put", "新")],
            consumers=[("c", "r1", 5, 50)],
            readers=[("rd", "r1", 6)],
        )
        with self.open_store() as store:
            status = store.status()
            r1 = status["ranges"]["r1"]
            self.assertEqual(r1["horizon"], 5)
            self.assertEqual(
                {(p["kind"], p["id"]) for p in r1["pins"]},
                {("reader", "rd"), ("consumer", "c")},
            )
            self.assertEqual(r1["releasable_bytes"], 0)
            store.expire("c")
            store.close_reader("rd")
            status = store.status()
            self.assertEqual(status["ranges"]["r1"]["releasable_bytes"], 100)
            self.assertEqual(status["ranges"]["r1"]["reclaimable_segments"], ["a1"])
            store.initialize("c", "r1")
            self.assertEqual(status["consumers"]["c"]["cursor"], 5)
            self.assertEqual(store.consumer_status("c")["cursor"], 12)


if __name__ == "__main__":
    unittest.main()
