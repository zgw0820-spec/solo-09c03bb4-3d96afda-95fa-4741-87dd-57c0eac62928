"""SQLite 连接与建表。

表结构设计要点：

- ``build_files``   登记阶段写入：每个构建预期有哪些分片、每个文件有哪些
                    可执行行/分支（来自构建登记，不随上报变化）。
- ``reports``       每个 (build, shard) 当前生效的一份尝试（只保留最高尝试号）。
- ``coverage_rows`` 命中明细：某条行/分支被哪份**当前生效**报告命中。
                    换报 = 在一个事务里删除旧报告明细 + 写入新报告明细，
                    聚合视图随之整体切换，旧版本在事务期间仍可完整查询，
                    失败回滚后沿用旧版。
- ``shard_attempts`` / ``attempt_coverage_rows``
                    诊断“间歇漏测”用的历史窗口：每个 (build, shard) 保留
                    最近 ``RECENT_ATTEMPTS``（3）次**生效尝试**的尝试号与
                    当时的命中明细。只有被接受的上报才会写入；同号重发不占
                    名额，被拒绝的旧尝试号不留痕。窗口推进与现行覆盖的替换
                    在同一个写事务内提交/回滚。
"""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from collections.abc import Iterator

from .config import settings

SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS builds (
    build_id        TEXT PRIMARY KEY,
    expected_shards INTEGER NOT NULL CHECK (expected_shards > 0),
    created_at      TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 注：不用 WITHOUT ROWID —— 其主键列隐式 NOT NULL，无法在行条目里
-- 用 NULL 的 branch_no 与分支条目共存。
CREATE TABLE IF NOT EXISTS build_files (
    build_id        TEXT NOT NULL REFERENCES builds(build_id) ON DELETE CASCADE,
    path            TEXT NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('line', 'branch')),
    -- 行：line_no 为行号，branch_no 为 NULL
    -- 分支：line_no 为源行号，branch_no 为 coverage.py 的分支编号（arcs 中目标行号）
    line_no         INTEGER NOT NULL,
    branch_no       INTEGER,
    UNIQUE (build_id, path, kind, line_no, branch_no)
);

CREATE TABLE IF NOT EXISTS reports (
    build_id    TEXT NOT NULL REFERENCES builds(build_id) ON DELETE CASCADE,
    shard       INTEGER NOT NULL CHECK (shard >= 0),
    attempt     INTEGER NOT NULL CHECK (attempt >= 1),
    received_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (build_id, shard)
);

CREATE TABLE IF NOT EXISTS coverage_rows (
    build_id  TEXT NOT NULL REFERENCES builds(build_id) ON DELETE CASCADE,
    shard     INTEGER NOT NULL,
    path      TEXT NOT NULL,
    kind      TEXT NOT NULL CHECK (kind IN ('line', 'branch')),
    line_no   INTEGER NOT NULL,
    branch_no INTEGER,
    UNIQUE (build_id, shard, path, kind, line_no, branch_no)
);

CREATE INDEX IF NOT EXISTS idx_coverage_lookup
    ON coverage_rows (build_id, path, kind, line_no, branch_no);
CREATE INDEX IF NOT EXISTS idx_build_files_build
    ON build_files (build_id, path);
CREATE INDEX IF NOT EXISTS idx_reports_build
    ON reports (build_id, shard);

-- 诊断窗口：每个分片最近 3 次“生效尝试”的元数据。
-- 旧库迁移时，先把 reports 中仍生效的当前尝试回填为窗口里的第一条。
CREATE TABLE IF NOT EXISTS shard_attempts (
    build_id    TEXT NOT NULL REFERENCES builds(build_id) ON DELETE CASCADE,
    shard       INTEGER NOT NULL CHECK (shard >= 0),
    attempt     INTEGER NOT NULL CHECK (attempt >= 1),
    received_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (build_id, shard, attempt)
);

-- 每次生效尝试各自的命中快照（不像 coverage_rows 那样换报即删）。
CREATE TABLE IF NOT EXISTS attempt_coverage_rows (
    build_id  TEXT NOT NULL REFERENCES builds(build_id) ON DELETE CASCADE,
    shard     INTEGER NOT NULL,
    attempt   INTEGER NOT NULL,
    path      TEXT NOT NULL,
    kind      TEXT NOT NULL CHECK (kind IN ('line', 'branch')),
    line_no   INTEGER NOT NULL,
    branch_no INTEGER,
    UNIQUE (build_id, shard, attempt, path, kind, line_no, branch_no)
);

CREATE INDEX IF NOT EXISTS idx_attempt_coverage_lookup
    ON attempt_coverage_rows (build_id, shard, attempt, path);
CREATE INDEX IF NOT EXISTS idx_shard_attempts_lookup
    ON shard_attempts (build_id, shard, attempt);
"""


def _connect(db_path: str) -> sqlite3.Connection:
    os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    conn = sqlite3.connect(
        db_path,
        timeout=settings.busy_timeout_ms / 1000.0,
        isolation_level=None,  # 显式事务，BEGIN IMMEDIATE 控制写锁
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {settings.busy_timeout_ms}")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


_conn: sqlite3.Connection | None = None


def init_db(db_path: str | None = None) -> sqlite3.Connection:
    """初始化（或复用）全局连接并执行建表 DDL。"""
    global _conn
    if _conn is None:
        _conn = _connect(db_path or settings.db_path)
        _conn.executescript(SCHEMA)
        backfill_history(_conn)
    return _conn


def get_conn() -> sqlite3.Connection:
    """FastAPI 依赖：返回已初始化的连接。"""
    return init_db()


@contextmanager
def write_transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """立即取写锁的事务。

    BEGIN IMMEDIATE 让并发换报串行化；等待期间读请求仍走 WAL 快照，
    看到的是完整旧版本。事务内任何异常都会回滚，旧版数据继续生效。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except Exception:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


@contextmanager
def read_transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """同一快照的只读事务：诊断所需的多次 SELECT 必须读同一个已提交状态。

    WAL 下事务内第一条 SELECT 确定读快照，之后历史窗口与“其他分片现行命中”
    的查询都来自这一快照，不会读到中途提交的新版本。结束一律 ROLLBACK
    （只读事务，COMMIT/ROLLBACK 等价）。若共享连接上已有打开的事务（例如
    同连接的写事务正在进行——正常请求路径不会出现），不嵌套 BEGIN，直接
    复用其事务上下文且不替它结束事务。
    """
    if conn.in_transaction:
        yield conn
        return
    conn.execute("BEGIN")
    try:
        yield conn
    finally:
        if conn.in_transaction:
            conn.execute("ROLLBACK")


def backfill_history(conn: sqlite3.Connection) -> int:
    """旧库迁移：从“仍生效的尝试”开始留存诊断窗口。

    旧版本只有 ``reports``（每分片当前尝试号）与 ``coverage_rows``（该尝试
    的现行命中），更早尝试的明细已在换报时删除、无法找回。因此首次在旧库上
    启动时，把每个分片**当前仍生效**的这一次尝试回填为窗口中的第一条记录，
    窗口计数从 1 开始；之后只有更新的生效上报才会把窗口推进到 2、3……。

    幂等：已回填/已由新代码写入的尝试不会重复插入。返回回填的分片尝试数。
    """
    with write_transaction(conn) as tx:
        tx.execute(
            """
            INSERT OR IGNORE INTO shard_attempts
                (build_id, shard, attempt, received_at)
            SELECT r.build_id, r.shard, r.attempt, r.received_at
            FROM reports r
            """
        )
        seeded = tx.execute("SELECT changes() AS c").fetchone()["c"]

        # coverage_rows 只含当前生效尝试的命中；按 reports.attempt 复制成
        # 该尝试的历史快照。新库中这些行通常已由上报路径写过，OR IGNORE 跳过。
        tx.execute(
            """
            INSERT OR IGNORE INTO attempt_coverage_rows
                (build_id, shard, attempt, path, kind, line_no, branch_no)
            SELECT c.build_id, c.shard, r.attempt,
                   c.path, c.kind, c.line_no, c.branch_no
            FROM coverage_rows c
            JOIN reports r
              ON r.build_id = c.build_id AND r.shard = c.shard
            """
        )
        return int(seeded or 0)


def reset_for_tests(db_path: str) -> sqlite3.Connection:
    """测试辅助：关闭全局连接并按给定路径重新初始化。"""
    global _conn
    if _conn is not None:
        _conn.close()
    _conn = None
    _conn = _connect(db_path)
    _conn.executescript(SCHEMA)
    backfill_history(_conn)
    return _conn
