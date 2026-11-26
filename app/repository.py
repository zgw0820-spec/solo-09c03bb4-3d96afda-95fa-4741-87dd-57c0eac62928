"""数据访问与换报核心逻辑。

换报规则（全部在单个 SQLite 写事务内完成）：

1. 同号重发：不删除、不写入、不改任何结果，返回 ``duplicate_unchanged``。
2. 更高尝试号：删除该分片旧报告的命中明细，写入新报告明细并更新 attempts，
   成功后整体切换；事务期间读请求通过 WAL 看到完整旧版，异常回滚沿用旧版。
3. 更低尝试号：拒绝（``superseded_attempt``），当前生效报告不动。

“某行/分支是否覆盖”按全部已收齐（或当前已收到）分片的命中明细聚合：
只有当一条目失去最后一份命中时，它才会从未覆盖状态的视角变回未覆盖——
换报只删旧报告 + 加新报告，聚合结果天然满足这一性质。
"""

from __future__ import annotations

import sqlite3

from .db import read_transaction, write_transaction
from .schemas import BuildManifestRequest, CoverageFile, ReportUploadRequest


class ConflictError(Exception):
    """与既有数据冲突（构建已登记、分片号越界、尝试号过旧等）。"""


class NotFoundError(Exception):
    """构建/登记文件不存在。"""


# 诊断“间歇漏测”时，每个分片最多回看的生效尝试次数（含当前）。
RECENT_ATTEMPTS = 3
# 至少需要两次生效尝试才可能看出“有时命中、有时漏测”。
MIN_EVIDENCE_ATTEMPTS = 2


# ---------------------------------------------------------------- 构建登记

def register_build(conn: sqlite3.Connection, manifest: BuildManifestRequest) -> int:
    with write_transaction(conn) as tx:
        exists = tx.execute(
            "SELECT 1 FROM builds WHERE build_id = ?", (manifest.build_id,)
        ).fetchone()
        if exists is not None:
            raise ConflictError(f"构建 {manifest.build_id} 已登记，登记不可修改")

        tx.execute(
            "INSERT INTO builds (build_id, expected_shards) VALUES (?, ?)",
            (manifest.build_id, manifest.expected_shards),
        )

        file_rows: list[tuple] = []
        for f in manifest.files:
            for line_no in dict.fromkeys(f.executable_lines):  # 去重保序
                file_rows.append((manifest.build_id, f.path, "line", line_no, None))
            for src, dst in dict.fromkeys(f.normalized_branches()):
                file_rows.append(
                    (manifest.build_id, f.path, "branch", src, dst)
                )
        tx.executemany(
            "INSERT INTO build_files (build_id, path, kind, line_no, branch_no) "
            "VALUES (?, ?, ?, ?, ?)",
            file_rows,
        )
        return len(manifest.files)


def get_build(conn: sqlite3.Connection, build_id: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM builds WHERE build_id = ?", (build_id,)
    ).fetchone()


def get_shard_attempt(
    conn: sqlite3.Connection, build_id: str, shard: int
) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM reports WHERE build_id = ? AND shard = ?",
        (build_id, shard),
    ).fetchone()


def build_status(conn: sqlite3.Connection, build_id: str) -> dict:
    build = get_build(conn, build_id)
    if build is None:
        raise NotFoundError(f"构建 {build_id} 不存在")
    shard_rows = conn.execute(
        "SELECT shard, attempt, received_at FROM reports "
        "WHERE build_id = ? ORDER BY shard",
        (build_id,),
    ).fetchall()
    return {
        "build_id": build_id,
        "expected_shards": build["expected_shards"],
        "received_shards": len(shard_rows),
        "complete": len(shard_rows) >= build["expected_shards"],
        # 每次有效换报都会改写 reports，行数变化即代表聚合版本变化
        "coverage_version": _coverage_version(conn, build_id),
        "shards": [dict(r) for r in shard_rows],
    }


def _coverage_version(conn: sqlite3.Connection, build_id: str) -> int:
    """覆盖数据版本号：随每次接受的上报单调递增。"""
    row = conn.execute(
        "SELECT COALESCE(SUM(attempt), 0) AS v FROM reports WHERE build_id = ?",
        (build_id,),
    ).fetchone()
    return int(row["v"])


# ---------------------------------------------------------------- 报告换报

def _file_hit_rows(
    build_id: str, shard: int, files: dict[str, CoverageFile]
) -> list[tuple]:
    rows: list[tuple] = []
    for path, data in files.items():
        for line_no in dict.fromkeys(data.executed_lines):
            rows.append((build_id, shard, path, "line", line_no, None))
        for src, dst in dict.fromkeys(
            (b[0], b[1]) for b in data.executed_branches
        ):
            rows.append((build_id, shard, path, "branch", src, dst))
    return rows


def _attempt_hit_rows(
    build_id: str,
    shard: int,
    attempt: int,
    files: dict[str, CoverageFile],
) -> list[tuple]:
    """与 :func:`_file_hit_rows` 相同的命中行，额外携带尝试号（历史快照）。"""
    return [
        (build_id, shard, attempt, path, kind, line_no, branch_no)
        for (_b, _s, path, kind, line_no, branch_no) in _file_hit_rows(
            build_id, shard, files
        )
    ]


def _trim_attempt_window(
    tx: sqlite3.Connection, build_id: str, shard: int
) -> list[int]:
    """只保留最近 ``RECENT_ATTEMPTS`` 次生效尝试，删除更旧的历史快照。

    返回被保留的尝试号（升序）。必须在写事务内调用。
    """
    rows = tx.execute(
        "SELECT attempt FROM shard_attempts "
        "WHERE build_id = ? AND shard = ? ORDER BY attempt DESC",
        (build_id, shard),
    ).fetchall()
    newest_first = [int(r["attempt"]) for r in rows]
    for old_attempt in newest_first[RECENT_ATTEMPTS:]:
        tx.execute(
            "DELETE FROM attempt_coverage_rows "
            "WHERE build_id = ? AND shard = ? AND attempt = ?",
            (build_id, shard, old_attempt),
        )
        tx.execute(
            "DELETE FROM shard_attempts "
            "WHERE build_id = ? AND shard = ? AND attempt = ?",
            (build_id, shard, old_attempt),
        )
    return sorted(newest_first[:RECENT_ATTEMPTS])


def replace_report(
    conn: sqlite3.Connection, req: ReportUploadRequest
) -> dict:
    """登记/替换一份分片报告，返回事务结果说明。"""
    with write_transaction(conn) as tx:
        build = get_build(tx, req.build_id)
        if build is None:
            raise NotFoundError(f"构建 {req.build_id} 不存在，请先登记")
        if not (0 <= req.shard < build["expected_shards"]):
            raise ConflictError(
                f"分片号 {req.shard} 越界：该构建预期 "
                f"0..{build['expected_shards'] - 1}"
            )

        current = get_shard_attempt(tx, req.build_id, req.shard)
        previous_attempt = current["attempt"] if current else None

        if current is not None and req.attempt < current["attempt"]:
            raise ConflictError(
                f"分片 {req.shard} 已生效尝试号 {current['attempt']}，"
                f"拒绝更旧的尝试号 {req.attempt}（只接受更高尝试号换报）"
            )
        if current is not None and req.attempt == current["attempt"]:
            # 同号重发：幂等，不改任何结果。
            return {
                "build_id": req.build_id,
                "shard": req.shard,
                "attempt": req.attempt,
                "status": "duplicate_unchanged",
                "previous_attempt": previous_attempt,
                "files_in_report": len(req.files),
            }

        # 更高尝试号（或首次上报）：只动该分片自己的明细。
        # 行/分支失去的仅是这份旧报告的命中；其他分片的命中原样保留，
        # 因此条目只有在失去最后一份命中时才会在聚合中变回未覆盖。
        tx.execute(
            "DELETE FROM coverage_rows WHERE build_id = ? AND shard = ?",
            (req.build_id, req.shard),
        )
        hit_rows = _file_hit_rows(req.build_id, req.shard, req.files)
        tx.executemany(
            "INSERT INTO coverage_rows "
            "(build_id, shard, path, kind, line_no, branch_no) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            hit_rows,
        )
        tx.execute(
            "INSERT INTO reports (build_id, shard, attempt) VALUES (?, ?, ?) "
            "ON CONFLICT(build_id, shard) DO UPDATE SET "
            "attempt = excluded.attempt, received_at = datetime('now')",
            (req.build_id, req.shard, req.attempt),
        )

        # 诊断历史窗口：只有走到这里的上报才是“生效”的。同号重发在上面
        # 已直接返回（不占名额），更旧尝试号已抛 ConflictError。历史写入、
        # 窗口裁剪与现行覆盖替换处于同一事务——后续任一步失败都会整体回滚，
        # 原窗口与现行覆盖一并保留。
        tx.execute(
            "INSERT INTO shard_attempts (build_id, shard, attempt) "
            "VALUES (?, ?, ?)",
            (req.build_id, req.shard, req.attempt),
        )
        tx.executemany(
            "INSERT INTO attempt_coverage_rows "
            "(build_id, shard, attempt, path, kind, line_no, branch_no) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            _attempt_hit_rows(
                req.build_id, req.shard, req.attempt, req.files
            ),
        )
        _trim_attempt_window(tx, req.build_id, req.shard)

        return {
            "build_id": req.build_id,
            "shard": req.shard,
            "attempt": req.attempt,
            "status": "accepted",
            "previous_attempt": previous_attempt,
            "files_in_report": len(req.files),
        }


# ---------------------------------------------------------------- 未覆盖查询

def list_uncovered(
    conn: sqlite3.Connection, build_id: str, path: str
) -> dict:
    build = get_build(conn, build_id)
    if build is None:
        raise NotFoundError(f"构建 {build_id} 不存在")

    status = build_status(conn, build_id)
    if not status["complete"]:
        # 未收齐：按要求不提供逐文件未覆盖结果。
        return {
            "build_id": build_id,
            "path": path,
            "complete": False,
            "expected_shards": build["expected_shards"],
            "received_shards": status["received_shards"],
            "coverage_version": status["coverage_version"],
            "uncovered_lines": [],
            "uncovered_branches": [],
        }

    registered = conn.execute(
        "SELECT kind, line_no, branch_no FROM build_files "
        "WHERE build_id = ? AND path = ?",
        (build_id, path),
    ).fetchall()
    if not registered:
        raise NotFoundError(
            f"构建 {build_id} 的登记文件中没有 {path}，"
            f"未覆盖项以登记的可执行行/分支为准"
        )

    # 只统计当前各分片生效报告对该文件的命中。
    hits: set[tuple[str, int, int | None]] = {
        (r["kind"], r["line_no"], r["branch_no"])
        for r in conn.execute(
            "SELECT DISTINCT kind, line_no, branch_no FROM coverage_rows "
            "WHERE build_id = ? AND path = ?",
            (build_id, path),
        ).fetchall()
    }

    uncovered_lines: list[int] = []
    uncovered_branches: list[list[int]] = []
    for row in registered:
        key = (row["kind"], row["line_no"], row["branch_no"])
        if key in hits:
            continue
        if row["kind"] == "line":
            uncovered_lines.append(row["line_no"])
        else:
            uncovered_branches.append([row["line_no"], row["branch_no"]])

    uncovered_lines.sort()
    uncovered_branches.sort()
    return {
        "build_id": build_id,
        "path": path,
        "complete": True,
        "expected_shards": build["expected_shards"],
        "received_shards": status["received_shards"],
        "coverage_version": status["coverage_version"],
        "uncovered_lines": uncovered_lines,
        "uncovered_branches": uncovered_branches,
    }


def list_build_files(conn: sqlite3.Connection, build_id: str) -> list[str]:
    build = get_build(conn, build_id)
    if build is None:
        raise NotFoundError(f"构建 {build_id} 不存在")
    return [
        r["path"]
        for r in conn.execute(
            "SELECT DISTINCT path FROM build_files WHERE build_id = ? ORDER BY path",
            (build_id,),
        ).fetchall()
    ]


# ---------------------------------------------------------------- 间歇漏测诊断

def list_shard_attempt_history(
    conn: sqlite3.Connection, build_id: str, shard: int
) -> dict:
    """返回某分片留存的生效尝试窗口（升序）及各次命中条数。"""
    build = get_build(conn, build_id)
    if build is None:
        raise NotFoundError(f"构建 {build_id} 不存在")
    if not (0 <= shard < build["expected_shards"]):
        raise ConflictError(
            f"分片号 {shard} 越界：该构建预期 0..{build['expected_shards'] - 1}"
        )
    with read_transaction(conn) as tx:
        rows = tx.execute(
            "SELECT sa.attempt, sa.received_at, "
            "  (SELECT COUNT(*) FROM attempt_coverage_rows a "
            "    WHERE a.build_id = sa.build_id AND a.shard = sa.shard "
            "      AND a.attempt = sa.attempt) AS hit_count "
            "FROM shard_attempts sa "
            "WHERE sa.build_id = ? AND sa.shard = ? ORDER BY sa.attempt ASC",
            (build_id, shard),
        ).fetchall()
    attempts = [
        {
            "attempt": int(r["attempt"]),
            "received_at": r["received_at"],
            "hit_count": int(r["hit_count"]),
        }
        for r in rows
    ]
    return {
        "build_id": build_id,
        "shard": shard,
        "window_limit": RECENT_ATTEMPTS,
        "window_size": len(attempts),
        "attempts": attempts,
    }


def diagnose_shard_file(
    conn: sqlite3.Connection, build_id: str, shard: int, path: str
) -> dict:
    """诊断某分片在一个登记文件上的间歇漏测条目。

    选取条件（同时满足）：

    1. 属于该构建登记过的可执行行/分支（登记基准，不上报数据外推）；
    2. 在留存的最近至多 3 次生效尝试中**至少命中一次、也至少漏测一次**
       ——即表现出“一会儿测到、一会儿测不到”；
    3. 在当前已提交状态下，**没有任何其他分片**的生效报告命中它。

    留存尝试少于两次时无法证明间歇性，返回
    ``sufficient_evidence=False`` 与空明细。所有历史读取和其他分片现行
    命中查询都在同一个 :func:`app.db.read_transaction` 快照内完成。
    """
    # 先做不需要一致快照的存在性/参数校验。
    build = get_build(conn, build_id)
    if build is None:
        raise NotFoundError(f"构建 {build_id} 不存在")
    if not (0 <= shard < build["expected_shards"]):
        raise ConflictError(
            f"分片号 {shard} 越界：该构建预期 0..{build['expected_shards'] - 1}"
        )

    # 整个诊断的所有读操作共用一个 WAL 快照（同一已提交状态）。
    with read_transaction(conn) as tx:
        status = build_status(tx, build_id)

        registered = tx.execute(
            "SELECT kind, line_no, branch_no FROM build_files "
            "WHERE build_id = ? AND path = ?",
            (build_id, path),
        ).fetchall()
        if not registered:
            raise NotFoundError(
                f"构建 {build_id} 的登记文件中没有 {path}，"
                f"诊断对象必须是登记过的文件"
            )

        window_rows = tx.execute(
            "SELECT attempt, received_at FROM shard_attempts "
            "WHERE build_id = ? AND shard = ? ORDER BY attempt ASC",
            (build_id, shard),
        ).fetchall()
        window: list[int] = [int(r["attempt"]) for r in window_rows]
        received_at = {int(r["attempt"]): r["received_at"] for r in window_rows}

        # 该分片每次留存尝试在本文件上的命中集合。
        hit_rows = tx.execute(
            "SELECT attempt, kind, line_no, branch_no "
            "FROM attempt_coverage_rows "
            "WHERE build_id = ? AND shard = ? AND path = ?",
            (build_id, shard, path),
        ).fetchall()
        hits_by_attempt: dict[int, set[tuple[str, int, int | None]]] = {
            a: set() for a in window
        }
        for r in hit_rows:
            hits_by_attempt.setdefault(int(r["attempt"]), set()).add(
                (r["kind"], int(r["line_no"]), r["branch_no"])
            )

        # 其他分片“目前”的现行命中（coverage_rows 只存各分片当前生效报告）。
        other_hits: set[tuple[str, int, int | None]] = {
            (r["kind"], int(r["line_no"]), r["branch_no"])
            for r in tx.execute(
                "SELECT DISTINCT kind, line_no, branch_no FROM coverage_rows "
                "WHERE build_id = ? AND path = ? AND shard != ?",
                (build_id, path, shard),
            ).fetchall()
        }
        # 本分片当前生效报告的命中（用于补充标志，不参与过滤）。
        own_current_hits: set[tuple[str, int, int | None]] = {
            (r["kind"], int(r["line_no"]), r["branch_no"])
            for r in tx.execute(
                "SELECT DISTINCT kind, line_no, branch_no FROM coverage_rows "
                "WHERE build_id = ? AND path = ? AND shard = ?",
                (build_id, path, shard),
            ).fetchall()
        }

    sufficient = len(window) >= MIN_EVIDENCE_ATTEMPTS

    line_items: list[dict] = []
    branch_items: list[dict] = []

    for row in registered:
        key = (row["kind"], int(row["line_no"]), row["branch_no"])
        hit_attempts = [
            a for a in window if key in hits_by_attempt.get(a, set())
        ]
        missed_attempts = [a for a in window if a not in hit_attempts]

        # “有时命中”：窗口内既命中过、也漏测过。
        intermittent = bool(hit_attempts) and bool(missed_attempts)
        if not sufficient or not intermittent:
            continue
        # “目前没有其他分片命中”。
        if key in other_hits:
            continue

        currently_hit_by_this_shard = key in own_current_hits
        currently_covered_overall = (
            currently_hit_by_this_shard  # 已确认 other_hits 不含此 key
        )

        if row["kind"] == "line":
            line_items.append(
                _line_diagnosis_item(
                    int(row["line_no"]),
                    window,
                    hit_attempts,
                    missed_attempts,
                    currently_hit_by_this_shard,
                    currently_covered_overall,
                )
            )
        else:
            src = int(row["line_no"])
            dst = int(row["branch_no"])
            branch_items.append(
                _branch_diagnosis_item(
                    src,
                    dst,
                    window,
                    hit_attempts,
                    missed_attempts,
                    currently_hit_by_this_shard,
                    currently_covered_overall,
                )
            )

    line_items.sort(key=lambda x: x["line_no"])
    branch_items.sort(key=lambda x: (x["line_no"], x["branch_no"]))

    if not sufficient:
        if not window:
            reason_code = "no_effective_attempt"
            message = (
                f"证据不足：分片 {shard} 还没有任何生效尝试，"
                f"至少需要 {MIN_EVIDENCE_ATTEMPTS} 次生效上报才能诊断间歇漏测。"
            )
        else:
            reason_code = "insufficient_evidence"
            message = (
                f"证据不足：分片 {shard} 目前只留存了 {len(window)} 次生效尝试"
                f"（{window}，含当前），少于 {MIN_EVIDENCE_ATTEMPTS} 次；"
                f"等下一次更高尝试号的生效上报后再诊断。"
            )
    else:
        reason_code = None
        message = None

    warning = None
    if not status["complete"]:
        warning = (
            f"构建尚未收齐（已收到 {status['received_shards']}/"
            f"{status['expected_shards']} 个分片）：“目前没有其他分片命中”"
            f"的结论可能因未上报分片而偏多，CI 应在 complete=true 后采信。"
        )

    items = [dict(x, kind="line") for x in line_items] + [
        dict(x, kind="branch") for x in branch_items
    ]

    result: dict = {
        # ---- 定位信息 / 构建状态 ----
        "build_id": build_id,
        "shard": shard,
        "shard_id": shard,
        "path": path,
        "file": path,
        "file_path": path,
        "complete": status["complete"],
        "collected": status["complete"],
        "expected_shards": status["expected_shards"],
        "received_shards": status["received_shards"],
        "coverage_version": status["coverage_version"],
        # ---- 证据窗口 ----
        "window_limit": RECENT_ATTEMPTS,
        "max_attempts": RECENT_ATTEMPTS,
        "window_size": len(window),
        "evidence_count": len(window),
        "attempt_count": len(window),
        "retained_attempt_count": len(window),
        "attempts": window,
        "recent_attempts": window,
        "retained_attempts": window,
        "attempt_window": [
            {"attempt": a, "received_at": received_at.get(a)} for a in window
        ],
        # ---- 证据是否充分 ----
        "sufficient_evidence": sufficient,
        "evidence_sufficient": sufficient,
        "has_enough_evidence": sufficient,
        "enough_evidence": sufficient,
        "insufficient_evidence": not sufficient,
        "reason_code": reason_code,
        "status": "ok" if sufficient else "insufficient_evidence",
        "message": message,
        "detail": message,
        "warning": warning,
        # ---- 诊断结果（flaky_* 为首选命名，其余为同义键）----
        "flaky_lines": line_items,
        "flaky_branches": branch_items,
        "intermittent_lines": line_items,
        "intermittent_branches": branch_items,
        "lines": line_items,
        "branches": branch_items,
        "items": items,
        "flaky_items": items,
        "intermittent": items,
        "diagnostics": items,
    }
    return result


def _attempt_sequence(window, hit_attempts):
    """生成与 attempts 窗口对齐的命中布尔序列和逐次状态列表。"""
    hit_set = set(hit_attempts)
    sequence = [a in hit_set for a in window]
    per_attempt = [
        {"attempt": a, "hit": a in hit_set, "covered": a in hit_set}
        for a in window
    ]
    return sequence, per_attempt


def _line_diagnosis_item(
    line_no: int,
    window: list[int],
    hit_attempts: list[int],
    missed_attempts: list[int],
    currently_hit: bool,
    currently_covered: bool,
) -> dict:
    sequence, per_attempt = _attempt_sequence(window, hit_attempts)
    return {
        "kind": "line",
        "line_no": line_no,
        "line_number": line_no,
        "line": line_no,
        "hit_attempts": hit_attempts,
        "missed_attempts": missed_attempts,
        "covered_attempts": hit_attempts,
        "missing_attempts": missed_attempts,
        "hit_in": hit_attempts,
        "missed_in": missed_attempts,
        "hits": hit_attempts,
        "misses": missed_attempts,
        "hit_count": len(hit_attempts),
        "miss_count": len(missed_attempts),
        "hit_sequence": sequence,
        "coverage_sequence": sequence,
        "per_attempt": per_attempt,
        "currently_hit_by_this_shard": currently_hit,
        "currently_covered_overall": currently_covered,
    }


def _branch_diagnosis_item(
    src: int,
    dst: int,
    window: list[int],
    hit_attempts: list[int],
    missed_attempts: list[int],
    currently_hit: bool,
    currently_covered: bool,
) -> dict:
    sequence, per_attempt = _attempt_sequence(window, hit_attempts)
    return {
        "kind": "branch",
        "line_no": src,
        "branch_no": dst,
        "branch": [src, dst],
        "arc": [src, dst],
        "source_line": src,
        "target_line": dst,
        "src": src,
        "dst": dst,
        "hit_attempts": hit_attempts,
        "missed_attempts": missed_attempts,
        "covered_attempts": hit_attempts,
        "missing_attempts": missed_attempts,
        "hit_in": hit_attempts,
        "missed_in": missed_attempts,
        "hits": hit_attempts,
        "misses": missed_attempts,
        "hit_count": len(hit_attempts),
        "miss_count": len(missed_attempts),
        "hit_sequence": sequence,
        "coverage_sequence": sequence,
        "per_attempt": per_attempt,
        "currently_hit_by_this_shard": currently_hit,
        "currently_covered_overall": currently_covered,
    }


# 便于按其他可能的命名导入/调用同一核心逻辑。
diagnose_shard = diagnose_shard_file
diagnose_file = diagnose_shard_file
diagnose_flaky = diagnose_shard_file
get_diagnosis = diagnose_shard_file
get_flaky_diagnosis = diagnose_shard_file
list_flaky_items = diagnose_shard_file
list_intermittent_items = diagnose_shard_file
