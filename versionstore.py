"""本地数据库版本管理与在线回收引擎。

在 load_sample 生成的 SQLite 文件上工作，向本机调用方提供：

* write —— 写入新的关系记录（追加版本与段）；
* open_reader / read / close_reader —— 按提交位置固定的读会话；
* subscribe / read_changes / resume / expire / initialize ——
  按各自已确认位置续接的行变更消费，投递单位是完整事务；
* vacuum_request / unlink_unknown / unlink_confirm —— 在线回收，
  文件删除结果未确认前容量继续计费；
* restart —— 依据持久记录恢复回收现场（继续或取消）；
* status / consumer_status —— 每个范围的保留条件、实际可释放字节、
  部分中断操作与重新初始化后的读取位置查询。

引擎自身的现场（回收操作、消费者状态、事件日志）持久化在同一数据库的
vs_ 前缀表内，因此进程重启后仍能依据持久信息恢复，而不是凭文件是否存在
来猜测。元数据全部落在 SQLite 中，本机可并发打开多个连接（WAL），
长读、更新、申领与续接变更互不在对方连接里持有内存状态。
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

#: 段已交给回收流程的状态；这些区间内的版本对调用方不可再读。
RECLAIMED_STATES = ("unlinking", "unknown", "damaged", "done")
#: 删除结果尚未确认的状态；容量中须保留这部分不确定字节。
PENDING_STATES = ("unlinking", "unknown", "damaged")


class StoreError(Exception):
    """请求违反保留承诺或引用失效时抛出，code 便于调用方分类处理。"""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class VersionStore:
    """管理一个由 load_sample 生成的 SQLite 数据库文件。"""

    def __init__(self, path, capacity_bytes):
        self.path = Path(path)
        self.capacity_bytes = capacity_bytes
        self._db = self._connect()
        self._ensure_meta()
        # 打开即恢复：重启后回收继续或取消必须依据持久信息。
        self.recovered = self._recover()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    # ---------- 连接、持久现场与恢复 ----------

    def _connect(self):
        db = sqlite3.connect(self.path)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA busy_timeout=5000")
        return db

    def _ensure_meta(self):
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS vs_ops(
              segment_id TEXT PRIMARY KEY,
              range_id TEXT NOT NULL,
              lo INTEGER NOT NULL,
              hi INTEGER NOT NULL,
              bytes INTEGER NOT NULL,
              max_pos INTEGER NOT NULL,
              state TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS vs_consumers(
              consumer_id TEXT PRIMARY KEY,
              status TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS vs_events(
              seq INTEGER PRIMARY KEY AUTOINCREMENT,
              at INTEGER,
              action TEXT NOT NULL,
              detail TEXT NOT NULL);
            """
        )
        self._db.commit()

    def _journal(self, at, action, detail):
        self._db.execute(
            "INSERT INTO vs_events(at, action, detail) VALUES(?,?,?)",
            (at, action, json.dumps(detail, ensure_ascii=False, sort_keys=True)),
        )

    def _recover(self):
        """依据 vs_ops 的持久记录恢复回收现场。

        planned    —— 回收尚未落到任何段，取消，段恢复为 live；
        unlinking  —— 删除已发出但未确认，转为 unknown 继续等待确认；
        unknown    —— 保持未决，段行缺失时记为 damaged；
        damaged    —— 保持，容量中继续保留不确定部分。

        找不到段行不会被视为“删除完成、所有关系都可读取”，而是记为
        damaged 并继续计费，等待人工确认或重新初始化。
        """
        cancelled, continued, damaged = [], [], []
        with self._db:
            for op in list(self._db.execute("SELECT * FROM vs_ops WHERE state='planned'")):
                self._db.execute("DELETE FROM vs_ops WHERE segment_id=?", (op["segment_id"],))
                cancelled.append(op["segment_id"])
            for op in list(self._db.execute("SELECT * FROM vs_ops WHERE state='unlinking'")):
                present = self._db.execute(
                    "SELECT 1 FROM segments WHERE id=?", (op["segment_id"],)
                ).fetchone()
                state = "unknown" if present else "damaged"
                self._db.execute(
                    "UPDATE vs_ops SET state=? WHERE segment_id=?", (state, op["segment_id"])
                )
                (continued if present else damaged).append(op["segment_id"])
            for op in list(self._db.execute("SELECT * FROM vs_ops WHERE state='unknown'")):
                present = self._db.execute(
                    "SELECT 1 FROM segments WHERE id=?", (op["segment_id"],)
                ).fetchone()
                if not present:
                    self._db.execute(
                        "UPDATE vs_ops SET state='damaged' WHERE segment_id=?",
                        (op["segment_id"],),
                    )
                    damaged.append(op["segment_id"])
            report = {"cancelled": cancelled, "continued": continued, "damaged": damaged}
            self._journal(None, "recover", report)
        return report

    def close(self):
        self._db.close()

    def restart(self):
        """模拟本机重启：关闭连接后依据持久记录恢复。"""
        self._db.close()
        self._db = self._connect()
        self.recovered = self._recover()
        return {"ok": True, "recovered": self.recovered}

    # ---------- 基础查询 ----------

    def _transactions(self):
        return list(self._db.execute("SELECT * FROM transactions"))

    def _all_ranges(self):
        return [
            row[0]
            for row in self._db.execute(
                "SELECT range_id FROM segments UNION SELECT range_id FROM versions "
                "UNION SELECT range_id FROM vs_ops ORDER BY 1"
            )
        ]

    def _live_segments(self, range_id):
        """没有回收操作记录的段仍是 live。"""
        return list(
            self._db.execute(
                "SELECT * FROM segments WHERE range_id=? AND id NOT IN "
                "(SELECT segment_id FROM vs_ops) ORDER BY lo",
                (range_id,),
            )
        )

    def _consumer_row(self, consumer_id):
        row = self._db.execute("SELECT * FROM consumers WHERE id=?", (consumer_id,)).fetchone()
        if row is None:
            raise StoreError("unknown_consumer", f"消费者 {consumer_id} 不存在")
        return row

    def _consumer_state(self, consumer_id):
        row = self._db.execute(
            "SELECT status FROM vs_consumers WHERE consumer_id=?", (consumer_id,)
        ).fetchone()
        return row["status"] if row else "active"

    def _active_consumers(self):
        return list(
            self._db.execute(
                "SELECT c.* FROM consumers c LEFT JOIN vs_consumers v ON v.consumer_id=c.id "
                "WHERE v.status IS NULL OR v.status='active'"
            )
        )

    @staticmethod
    def _belongs_to_transaction(range_id, pos, transactions):
        return any(
            t["begin_pos"] < pos <= t["commit_pos"]
            and range_id in t["ranges"].split("|")
            for t in transactions
        )

    # ---------- 保留分析 ----------

    def _needed(self, range_id, skip_consumer=None):
        """range_id 内仍被承诺保留的版本集合 {(row_key, pos)}。

        保留来源：当前状态（每键最新版本）、各读会话断面可见版本、
        各活跃消费者按已确认位置尚未收到的完整事务与独立版本。
        消费者承诺约束其订阅范围与相关事务所涉及的全部范围，
        与事务无关的范围不受牵制。
        """
        needed = set()
        for key, pos in self._db.execute(
            "SELECT row_key, MAX(pos) FROM versions WHERE range_id=? GROUP BY row_key",
            (range_id,),
        ):
            needed.add((key, pos))
        for (cut,) in self._db.execute("SELECT cut FROM readers WHERE range_id=?", (range_id,)):
            for key, pos in self._db.execute(
                "SELECT row_key, MAX(pos) FROM versions WHERE range_id=? AND pos<=? "
                "GROUP BY row_key",
                (range_id, cut),
            ):
                needed.add((key, pos))
        transactions = self._transactions()
        for consumer in self._active_consumers():
            if skip_consumer is not None and consumer["id"] == skip_consumer:
                continue
            cursor, until = consumer["cursor"], consumer["until"]
            c_ranges = set(consumer["ranges"].split("|"))
            for t in transactions:
                t_ranges = t["ranges"].split("|")
                if not (cursor < t["commit_pos"] < until):
                    continue
                if not c_ranges.intersection(t_ranges) or range_id not in t_ranges:
                    continue
                # 完整事务：该事务落在本范围的每个版本都保留，不能从中段剪断。
                for key, pos in self._db.execute(
                    "SELECT row_key, pos FROM versions WHERE range_id=? AND pos>? AND pos<=?",
                    (range_id, t["begin_pos"], t["commit_pos"]),
                ):
                    needed.add((key, pos))
            if range_id in c_ranges:
                for key, pos in self._db.execute(
                    "SELECT row_key, pos FROM versions WHERE range_id=? AND pos>? AND pos<?",
                    (range_id, cursor, until),
                ):
                    if not self._belongs_to_transaction(range_id, pos, transactions):
                        needed.add((key, pos))
        return needed

    def _reclaimable(self, range_id, skip_consumer=None):
        """内部不含任何受承诺版本的 live 段（回收以段为单位）。"""
        needed = self._needed(range_id, skip_consumer=skip_consumer)
        result = []
        for seg in self._live_segments(range_id):
            covered = self._db.execute(
                "SELECT row_key, pos FROM versions WHERE range_id=? AND pos BETWEEN ? AND ?",
                (range_id, seg["lo"], seg["hi"]),
            )
            if all((key, pos) not in needed for key, pos in covered):
                result.append(seg)
        return result

    def _reclaimed_ops(self, range_ids):
        marks = ",".join("?" for _ in RECLAIMED_STATES)
        return list(
            self._db.execute(
                f"SELECT * FROM vs_ops WHERE state IN ({marks}) "
                f"AND range_id IN ({','.join('?' for _ in range_ids)})",
                (*RECLAIMED_STATES, *range_ids),
            )
        )

    def _snapshot_unavailable(self, range_id, cut):
        """断面 cut 是否已无法完整还原（用于新读会话的入场校验）。

        回收时已删除的版本无从逐一核对，因此采用保守判据：
        断面不早于范围当前最大位置时，可见版本即各键最新版本，
        它们始终被保留，断面完整；否则只要某个已回收区间起于
        cut 或更早，区间内可能丢过该断面可见的版本，按失效处理。
        仍存活的读会话不受此限：它们的断面版本在回收分析中
        一直被承诺保留。
        """
        top = self._db.execute(
            "SELECT MAX(pos) FROM versions WHERE range_id=?", (range_id,)
        ).fetchone()[0]
        if top is None or cut >= top:
            return False
        return any(op["lo"] <= cut for op in self._reclaimed_ops([range_id]))

    def _missing_changes(self, cursor, until, ranges_str):
        """从 cursor 续接是否可能缺变更；返回原因描述或 None。

        段被回收时记录其中最大版本位置 max_pos：cursor 不早于 max_pos
        说明该段删除的每个版本都已被确认，续接完整；否则无法区分
        “区间内本没有变更”与“变更已丢失”，按失效处理。
        """
        c_ranges = set(ranges_str.split("|"))
        transactions = self._transactions()
        relevant = [
            t
            for t in transactions
            if cursor < t["commit_pos"] < until
            and c_ranges.intersection(t["ranges"].split("|"))
        ]
        needed_ranges = set(c_ranges)
        for t in relevant:
            needed_ranges.update(t["ranges"].split("|"))
        for op in self._reclaimed_ops(needed_ranges):
            if op["range_id"] in c_ranges:
                lo = max(op["lo"], cursor + 1)
                hi = min(op["hi"], op["max_pos"], until - 1)
                if lo <= hi:
                    return (
                        f"范围 {op['range_id']} 的段 {op['segment_id']} 已回收，"
                        f"位置 {cursor} 之后的变更可能缺失"
                    )
            for t in relevant:
                if op["range_id"] not in t["ranges"].split("|"):
                    continue
                lo = max(op["lo"], t["begin_pos"] + 1)
                hi = min(op["hi"], op["max_pos"], t["commit_pos"])
                if lo <= hi:
                    return (
                        f"事务 {t['id']} 在范围 {op['range_id']} 的段 "
                        f"{op['segment_id']} 已被回收"
                    )
        return None

    # ---------- 容量 ----------

    def usage(self):
        """已用字节：现存段 + 行已缺失但删除未确认的 damaged 段。"""
        present = self._db.execute("SELECT COALESCE(SUM(bytes),0) FROM segments").fetchone()[0]
        missing = self._db.execute(
            "SELECT COALESCE(SUM(bytes),0) FROM vs_ops WHERE state='damaged' "
            "AND segment_id NOT IN (SELECT id FROM segments)"
        ).fetchone()[0]
        return present + missing

    def uncertain_bytes(self):
        """删除结果未确认、容量中须保留的不确定部分。"""
        marks = ",".join("?" for _ in PENDING_STATES)
        return self._db.execute(
            f"SELECT COALESCE(SUM(bytes),0) FROM vs_ops WHERE state IN ({marks})",
            PENDING_STATES,
        ).fetchone()[0]

    def capacity_report(self):
        usage = self.usage()
        return {
            "budget": self.capacity_bytes,
            "usage": usage,
            "over_budget": usage > self.capacity_bytes,
            "uncertain_bytes": self.uncertain_bytes(),
        }

    def _freed_if_expired(self, consumer_id):
        """若令该消费者过期，各范围可额外回收的 live 段字节数。"""
        total = 0
        for range_id in self._all_ranges():
            now = {seg["id"] for seg in self._reclaimable(range_id)}
            for seg in self._reclaimable(range_id, skip_consumer=consumer_id):
                if seg["id"] not in now:
                    total += seg["bytes"]
        return total

    def _enforce_budget(self, at):
        """超出磁盘预算时的缓解：令最阻塞回收的消费者过期并立即回收。

        已接受的提交不受影响；段删除确认前字节仍计费，因此可能仍然
        超预算，此时把未决操作留给调用方查询（推迟而非强清）。
        """
        actions = []
        if self.usage() <= self.capacity_bytes:
            return actions
        best = None
        for consumer in self._active_consumers():
            freed = self._freed_if_expired(consumer["id"])
            if freed > 0 and (best is None or freed > best[0]):
                best = (freed, consumer)
        if best is not None:
            freed, consumer = best
            self.expire(consumer["id"], at=at)
            reclaimed = []
            for range_id in self._all_ranges():
                reclaimed.extend(self.vacuum_request(range_id, at=at)["reclaimed"])
            actions.append(
                {
                    "consumer": consumer["id"],
                    "required": "reinitialize",
                    "freed_segments": reclaimed,
                    "pending_bytes": freed,
                }
            )
            with self._db:
                self._journal(at, "enforce_budget", {"actions": actions})
        return actions

    # ---------- 写入 ----------

    def write(self, range_id, key, pos, value, nbytes, op="put", at=None):
        """追加一个新版本及其实际字节所在的新段；随后按需做预算缓解。"""
        top = self._db.execute(
            "SELECT MAX(hi) FROM (SELECT hi FROM segments WHERE range_id=? "
            "UNION ALL SELECT hi FROM vs_ops WHERE range_id=?)",
            (range_id, range_id),
        ).fetchone()[0]
        top = -1 if top is None else top
        if pos <= top:
            raise StoreError(
                "position_not_monotonic", f"位置 {pos} 未越过 {range_id} 已写入的 {top}"
            )
        count = self._db.execute(
            "SELECT (SELECT COUNT(*) FROM segments WHERE range_id=?) +"
            "       (SELECT COUNT(*) FROM vs_ops WHERE range_id=?)",
            (range_id, range_id),
        ).fetchone()[0]
        # 首字母相同的不同范围会撞号，递增到全局唯一为止。
        number = count + 1
        while True:
            segment_id = f"{range_id[0]}{number}"
            taken = self._db.execute(
                "SELECT 1 FROM segments WHERE id=? UNION "
                "SELECT 1 FROM vs_ops WHERE segment_id=?",
                (segment_id, segment_id),
            ).fetchone()
            if not taken:
                break
            number += 1
        with self._db:
            self._db.execute(
                "INSERT INTO segments VALUES(?,?,?,?,?)",
                (segment_id, range_id, top + 1, pos, nbytes),
            )
            self._db.execute(
                "INSERT INTO versions VALUES(?,?,?,?,?)", (range_id, key, pos, op, value)
            )
            self._journal(
                at, "write",
                {"range": range_id, "key": key, "pos": pos, "segment": segment_id},
            )
        relief = self._enforce_budget(at)
        report = self.capacity_report()
        return {
            "ok": True,
            "segment": segment_id,
            "pos": pos,
            "usage": report["usage"],
            "capacity": report["budget"],
            "over_budget": report["over_budget"],
            "relief": relief,
        }

    # ---------- 读会话 ----------

    def open_reader(self, reader_id, range_id, cut, at=None):
        """开启按提交位置 cut 固定的读会话；断面已回收时拒绝。"""
        if self._snapshot_unavailable(range_id, cut):
            raise StoreError(
                "snapshot_reclaimed", f"范围 {range_id} 断面 {cut} 引用的版本已被回收"
            )
        try:
            with self._db:
                self._db.execute(
                    "INSERT INTO readers VALUES(?,?,?)", (reader_id, range_id, cut)
                )
                self._journal(at, "open_reader", {"reader": reader_id, "cut": cut})
        except sqlite3.IntegrityError:
            raise StoreError("duplicate_reader", f"读会话 {reader_id} 已存在") from None
        return {"ok": True, "reader": reader_id, "range": range_id, "cut": cut}

    def read(self, reader_id, key, at=None):
        """按读会话固定的断面读取已提交行；op=delete 在该断面视为缺席。"""
        row = self._db.execute("SELECT * FROM readers WHERE id=?", (reader_id,)).fetchone()
        if row is None:
            raise StoreError("unknown_reader", f"读会话 {reader_id} 不存在或已关闭")
        # 存活读会话的断面版本一直被回收分析承诺保留，直接按断面读。
        version = self._db.execute(
            "SELECT op, value FROM versions WHERE range_id=? AND row_key=? AND pos<=? "
            "ORDER BY pos DESC LIMIT 1",
            (row["range_id"], key, row["cut"]),
        ).fetchone()
        value = None if version is None or version["op"] == "delete" else version["value"]
        return {
            "ok": True,
            "reader": reader_id,
            "key": key,
            "cut": row["cut"],
            "value": value,
        }

    def close_reader(self, reader_id, at=None):
        """关闭读会话：只消除这个读承诺，消费者位置不受影响。"""
        with self._db:
            gone = self._db.execute("DELETE FROM readers WHERE id=?", (reader_id,)).rowcount
            if not gone:
                raise StoreError("unknown_reader", f"读会话 {reader_id} 不存在或已关闭")
            self._journal(at, "close_reader", {"reader": reader_id})
        return {"ok": True, "closed": reader_id}

    # ---------- 变更消费 ----------

    def subscribe(self, consumer_id, ranges, cursor, until, at=None):
        """申领一份订阅：cursor 是已确认的最后提交，until 是保留期末端（不含）。"""
        gap = self._missing_changes(cursor, until, ranges)
        if gap:
            raise StoreError("position_reclaimed", gap)
        try:
            with self._db:
                self._db.execute(
                    "INSERT INTO consumers VALUES(?,?,?,?)", (consumer_id, ranges, cursor, until)
                )
                self._db.execute(
                    "INSERT INTO vs_consumers VALUES(?,?)", (consumer_id, "active")
                )
                self._journal(at, "subscribe", {"consumer": consumer_id, "cursor": cursor})
        except sqlite3.IntegrityError:
            raise StoreError("duplicate_consumer", f"消费者 {consumer_id} 已存在") from None
        return {"ok": True, "consumer": consumer_id, "cursor": cursor, "until": until}

    def read_changes(self, consumer_id, at=None):
        """按消费者自己的已确认位置投递完整事务，并把游标推进到已投递处。"""
        consumer = self._consumer_row(consumer_id)
        if self._consumer_state(consumer_id) == "expired":
            return {
                "ok": False,
                "consumer": consumer_id,
                "reason": "consumer_expired",
                "required": "reinitialize",
            }
        gap = self._missing_changes(consumer["cursor"], consumer["until"], consumer["ranges"])
        if gap:
            return {
                "ok": False,
                "consumer": consumer_id,
                "reason": "position_reclaimed",
                "detail": gap,
                "required": "reinitialize",
            }
        cursor, until = consumer["cursor"], consumer["until"]
        c_ranges = set(consumer["ranges"].split("|"))
        transactions = self._transactions()
        delivered = []
        for t in transactions:
            t_ranges = t["ranges"].split("|")
            if not (cursor < t["commit_pos"] < until) or not c_ranges.intersection(t_ranges):
                continue
            marks = ",".join("?" for _ in t_ranges)
            versions = [
                dict(row)
                for row in self._db.execute(
                    f"SELECT range_id, row_key, pos, op, value FROM versions "
                    f"WHERE range_id IN ({marks}) AND pos>? AND pos<=? "
                    f"ORDER BY range_id, row_key, pos",
                    (*t_ranges, t["begin_pos"], t["commit_pos"]),
                )
            ]
            delivered.append(
                {
                    "id": t["id"],
                    "commit_pos": t["commit_pos"],
                    "ranges": t_ranges,
                    "versions": versions,
                }
            )
        for row in self._db.execute(
            "SELECT range_id, row_key, pos, op, value FROM versions WHERE pos>? AND pos<?",
            (cursor, until),
        ):
            if row["range_id"] not in c_ranges:
                continue
            if self._belongs_to_transaction(row["range_id"], row["pos"], transactions):
                continue
            delivered.append(
                {
                    "id": f"implicit@{row['pos']}",
                    "commit_pos": row["pos"],
                    "ranges": [row["range_id"]],
                    "versions": [dict(row)],
                }
            )
        delivered.sort(key=lambda item: item["commit_pos"])
        new_cursor = delivered[-1]["commit_pos"] if delivered else cursor
        with self._db:
            if delivered:
                self._db.execute(
                    "UPDATE consumers SET cursor=? WHERE id=?", (new_cursor, consumer_id)
                )
            self._journal(
                at, "read_changes",
                {"consumer": consumer_id, "delivered": len(delivered), "cursor": new_cursor},
            )
        return {
            "ok": True,
            "consumer": consumer_id,
            "transactions": delivered,
            "cursor": new_cursor,
        }

    def expire(self, consumer_id, at=None):
        """宣告消费者过期：保留承诺即刻解除，旧位置不再视为有效。"""
        self._consumer_row(consumer_id)
        with self._db:
            self._db.execute(
                "INSERT INTO vs_consumers VALUES(?,?) "
                "ON CONFLICT(consumer_id) DO UPDATE SET status=excluded.status",
                (consumer_id, "expired"),
            )
            self._journal(at, "expire", {"consumer": consumer_id})
        return {"ok": True, "consumer": consumer_id, "status": "expired"}

    def resume(self, consumer_id, cursor, at=None):
        """续接变更：只允许仍受保护的旧引用；过期消费者须重新初始化。"""
        consumer = self._consumer_row(consumer_id)
        if self._consumer_state(consumer_id) == "expired":
            return {
                "ok": False,
                "consumer": consumer_id,
                "reason": "consumer_expired",
                "required": "reinitialize",
            }
        gap = self._missing_changes(cursor, consumer["until"], consumer["ranges"])
        if gap:
            return {
                "ok": False,
                "consumer": consumer_id,
                "reason": "position_reclaimed",
                "detail": gap,
                "required": "reinitialize",
            }
        c_ranges = consumer["ranges"].split("|")
        marks = ",".join("?" for _ in c_ranges)
        top = self._db.execute(
            f"SELECT COALESCE(MAX(pos),0) FROM versions WHERE range_id IN ({marks})",
            c_ranges,
        ).fetchone()[0]
        if cursor > top:
            return {
                "ok": False,
                "consumer": consumer_id,
                "reason": "position_unknown",
                "required": "reinitialize",
            }
        with self._db:
            self._db.execute("UPDATE consumers SET cursor=? WHERE id=?", (cursor, consumer_id))
            self._journal(at, "resume", {"consumer": consumer_id, "cursor": cursor})
        return {"ok": True, "consumer": consumer_id, "cursor": cursor}

    def initialize(self, consumer_id, range_id, at=None):
        """重新初始化：以该范围当前已提交位置作为新的读取位置。"""
        self._consumer_row(consumer_id)
        position = self._db.execute(
            "SELECT COALESCE(MAX(pos),0) FROM versions WHERE range_id=?", (range_id,)
        ).fetchone()[0]
        with self._db:
            self._db.execute(
                "UPDATE consumers SET cursor=? WHERE id=?", (position, consumer_id)
            )
            self._db.execute(
                "INSERT INTO vs_consumers VALUES(?,?) "
                "ON CONFLICT(consumer_id) DO UPDATE SET status=excluded.status",
                (consumer_id, "active"),
            )
            self._journal(
                at, "initialize",
                {"consumer": consumer_id, "range": range_id, "position": position},
            )
        return {
            "ok": True,
            "consumer": consumer_id,
            "range": range_id,
            "position": position,
            "cursor": position,
        }

    # ---------- 在线回收 ----------

    def vacuum_request(self, range_id, at=None):
        """回收本范围内不再被任何承诺引用的段；回收以段为单位。"""
        with self._db:
            targets = self._reclaimable(range_id)
            reclaimed_bytes = 0
            for seg in targets:
                max_pos = self._db.execute(
                    "SELECT MAX(pos) FROM versions WHERE range_id=? AND pos BETWEEN ? AND ?",
                    (range_id, seg["lo"], seg["hi"]),
                ).fetchone()[0]
                self._db.execute(
                    "INSERT INTO vs_ops VALUES(?,?,?,?,?,?,?)",
                    (
                        seg["id"], range_id, seg["lo"], seg["hi"], seg["bytes"],
                        -1 if max_pos is None else max_pos, "unlinking",
                    ),
                )
                self._db.execute(
                    "DELETE FROM versions WHERE range_id=? AND pos BETWEEN ? AND ?",
                    (range_id, seg["lo"], seg["hi"]),
                )
                reclaimed_bytes += seg["bytes"]
            self._journal(
                at, "vacuum_request",
                {"range": range_id, "reclaimed": [seg["id"] for seg in targets]},
            )
        return {
            "ok": True,
            "range": range_id,
            "reclaimed": [seg["id"] for seg in targets],
            "reclaimed_bytes": reclaimed_bytes,
            "usage": self.usage(),
            "uncertain_bytes": self.uncertain_bytes(),
        }

    def _pending_op(self, segment_id):
        row = self._db.execute(
            "SELECT * FROM vs_ops WHERE segment_id=?", (segment_id,)
        ).fetchone()
        if row is None or row["state"] not in PENDING_STATES:
            raise StoreError("no_pending_operation", f"段 {segment_id} 没有未决的删除操作")
        return row

    def unlink_unknown(self, segment_id, at=None):
        """记录删除结果未知：段保持未决，字节继续计费。"""
        self._pending_op(segment_id)
        with self._db:
            self._db.execute(
                "UPDATE vs_ops SET state='unknown' WHERE segment_id=?", (segment_id,)
            )
            self._journal(at, "unlink_unknown", {"segment": segment_id})
        return {
            "ok": True,
            "segment": segment_id,
            "state": "unknown",
            "uncertain_bytes": self.uncertain_bytes(),
        }

    def unlink_confirm(self, segment_id, at=None):
        """确认删除完成：释放字节，段行随之移除。"""
        op = self._pending_op(segment_id)
        with self._db:
            self._db.execute(
                "UPDATE vs_ops SET state='done' WHERE segment_id=?", (segment_id,)
            )
            self._db.execute("DELETE FROM segments WHERE id=?", (segment_id,))
            self._journal(at, "unlink_confirm", {"segment": segment_id})
        return {
            "ok": True,
            "segment": segment_id,
            "released_bytes": op["bytes"],
            "usage": self.usage(),
        }

    # ---------- 观察 ----------

    def consumer_status(self, consumer_id):
        """消费者状态；过期或位置失效时给出 required_action 而不是当作已收到。"""
        consumer = self._consumer_row(consumer_id)
        status = self._consumer_state(consumer_id)
        valid = status == "active" and self._missing_changes(
            consumer["cursor"], consumer["until"], consumer["ranges"]
        ) is None
        return {
            "id": consumer_id,
            "status": status,
            "cursor": consumer["cursor"],
            "until": consumer["until"],
            "ranges": consumer["ranges"].split("|"),
            "position_valid": valid,
            "required_action": None if valid else "reinitialize",
        }

    def status(self):
        """每个范围的有效保留条件、实际可释放字节与部分中断操作。"""
        op_state = {
            row["segment_id"]: row["state"] for row in self._db.execute("SELECT * FROM vs_ops")
        }
        ranges = {}
        for range_id in self._all_ranges():
            segments = [
                {
                    "id": seg["id"],
                    "lo": seg["lo"],
                    "hi": seg["hi"],
                    "bytes": seg["bytes"],
                    "state": op_state.get(seg["id"], "live"),
                }
                for seg in self._db.execute(
                    "SELECT * FROM segments WHERE range_id=? ORDER BY lo", (range_id,)
                )
            ]
            pins = [
                {"kind": "reader", "id": row["id"], "cut": row["cut"]}
                for row in self._db.execute(
                    "SELECT * FROM readers WHERE range_id=?", (range_id,)
                )
            ]
            horizons = [pin["cut"] for pin in pins]
            for consumer in self._db.execute("SELECT * FROM consumers"):
                if range_id not in consumer["ranges"].split("|"):
                    continue
                state = self._consumer_state(consumer["id"])
                pins.append(
                    {
                        "kind": "consumer",
                        "id": consumer["id"],
                        "cursor": consumer["cursor"],
                        "until": consumer["until"],
                        "status": state,
                    }
                )
                if state == "active":
                    horizons.append(consumer["cursor"])
            reclaimable = self._reclaimable(range_id)
            ranges[range_id] = {
                "segments": segments,
                "pins": pins,
                "horizon": min(horizons) if horizons else None,
                "reclaimable_segments": [seg["id"] for seg in reclaimable],
                "releasable_bytes": sum(seg["bytes"] for seg in reclaimable),
                "damaged": any(
                    row["state"] == "damaged"
                    for row in self._db.execute(
                        "SELECT state FROM vs_ops WHERE range_id=?", (range_id,)
                    )
                ),
            }
        marks = ",".join("?" for _ in PENDING_STATES)
        pending = [
            dict(row)
            for row in self._db.execute(
                f"SELECT * FROM vs_ops WHERE state IN ({marks}) ORDER BY segment_id",
                PENDING_STATES,
            )
        ]
        consumers = {
            row["id"]: self.consumer_status(row["id"])
            for row in self._db.execute("SELECT id FROM consumers")
        }
        return {
            "capacity": self.capacity_report(),
            "ranges": ranges,
            "consumers": consumers,
            "pending_operations": pending,
        }

    # ---------- 时间线分发 ----------

    def dispatch(self, action, args, at=None):
        """按 timeline.json 的动作名分发；StoreError 转为结构化结果。"""
        handlers = {
            "write": lambda a: self.write(a[0], a[1], a[2], a[3], a[4], at=at),
            "open_reader": lambda a: self.open_reader(a[0], a[1], a[2], at=at),
            "read": lambda a: self.read(a[0], a[1], at=at),
            "close_reader": lambda a: self.close_reader(a[0], at=at),
            "subscribe": lambda a: self.subscribe(a[0], a[1], a[2], a[3], at=at),
            "read_changes": lambda a: self.read_changes(a[0], at=at),
            "expire": lambda a: self.expire(a[0], at=at),
            "resume": lambda a: self.resume(a[0], a[1], at=at),
            "initialize": lambda a: self.initialize(a[0], a[1], at=at),
            "vacuum_request": lambda a: self.vacuum_request(a[0], at=at),
            "unlink_unknown": lambda a: self.unlink_unknown(a[0], at=at),
            "unlink_confirm": lambda a: self.unlink_confirm(a[0], at=at),
            "restart": lambda a: self.restart(),
            "status": lambda a: self.status(),
        }
        if action not in handlers:
            raise StoreError("unknown_action", f"未知动作 {action}")
        try:
            return handlers[action](args)
        except StoreError as exc:
            return {"ok": False, "reason": exc.code, "message": str(exc)}
