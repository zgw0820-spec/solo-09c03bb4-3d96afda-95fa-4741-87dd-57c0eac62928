"""间歇漏测诊断 API 与“最近 3 次生效尝试”留存窗口测试。

覆盖需求点：
- 少于两次生效尝试 -> 证据不足；
- 窗口内行/分支的命中/漏测标记与“有时命中”过滤；
- “目前没有其他分片命中”过滤（及其他分片换报后解除排除）；
- 窗口最多 3 次、同号重发不占名额且不改内容、旧号拒绝；
- 换报失败回滚 -> 原窗口与现行覆盖都保留；
- 旧库从仍生效的当前尝试回填留存；
- 一次诊断从事务同一快照读取历史与其他分片现行命中；
- 多种等价路由/请求形态。
"""

from __future__ import annotations

import sqlite3

import pytest

from app.db import get_conn, reset_for_tests
from app.repository import (
    diagnose_shard_file,
    list_shard_attempt_history,
    replace_report,
)
from app.schemas import ReportUploadRequest

FLAKY_MANIFEST = {
    "build_id": "fd1",
    "expected_shards": 2,
    "files": [
        {
            "path": "src/flaky.py",
            "executable_lines": [1, 2, 3, 4, 5, 6, 7, 8],
            "branches": [[3, 4], [3, 5], [6, 7], [7, 8]],
        }
    ],
}

# 三次尝试的设计（1=命中）：
# 行4   : 漏 中 中   -> 间歇
# 行5   : 中 漏 中   -> 间歇，但被 shard1 现行命中而排除
# 行7   : 中 漏 漏   -> 间歇，且当前整体未覆盖
# 行1/2/3/6 三次全中 -> 稳定，排除
# 行8   : 三次全漏   -> 从未命中，排除
# 分支3->4 : 中 漏 漏 -> 间歇
# 分支3->5 : 漏 中 中 -> 间歇
# 分支7->8 : 中 漏 中 -> 间歇，但被 shard1 现行命中而排除
# 分支6->7 : 三次全中 -> 稳定，排除
S0_A1 = {
    "files": {
        "src/flaky.py": {
            "executed_lines": [1, 2, 3, 5, 6, 7],
            "executed_branches": [[3, 4], [6, 7], [7, 8]],
        }
    }
}
S0_A2 = {
    "files": {
        "src/flaky.py": {
            "executed_lines": [1, 2, 3, 4, 6],
            "executed_branches": [[3, 5], [6, 7]],
        }
    }
}
S0_A3 = {
    "files": {
        "src/flaky.py": {
            "executed_lines": [1, 2, 3, 4, 5, 6],
            "executed_branches": [[3, 5], [6, 7], [7, 8]],
        }
    }
}
S0_A4 = {
    "files": {
        "src/flaky.py": {
            # 行7重新命中；分支3->4重新命中，而3->5本次漏测（摆回另一侧）
            "executed_lines": [1, 2, 3, 4, 5, 6, 7],
            "executed_branches": [[3, 4], [6, 7], [7, 8]],
        }
    }
}
# shard1 只现行命中“排除样例”：行5 与分支7->8。
S1_A1 = {
    "files": {
        "src/flaky.py": {
            "executed_lines": [5],
            "executed_branches": [[7, 8]],
        }
    }
}


def _register(client, manifest=FLAKY_MANIFEST):
    r = client.post("/builds", json=manifest)
    assert r.status_code == 201, r.text
    return r


def _upload(client, shard, attempt, body, build="fd1"):
    return client.post(
        f"/builds/{build}/shards/{shard}/attempts/{attempt}", json=body
    )


def _diagnose(client, shard=0, path="src/flaky.py", build="fd1"):
    return client.get(
        f"/builds/{build}/diagnose/{path}", params={"shard": shard}
    )


def _line_numbers(body):
    return [x["line_no"] for x in body["flaky_lines"]]


def _branch_arcs(body):
    return [x["branch"] for x in body["flaky_branches"]]


def _find_line(body, n):
    return next(x for x in body["flaky_lines"] if x["line_no"] == n)


def _find_branch(body, src, dst):
    return next(
        x
        for x in body["flaky_branches"]
        if x["line_no"] == src and x["branch_no"] == dst
    )


# ---------------------------------------------------------------- 基础 / 404

def test_diagnosis_unknown_build_404(client):
    r = client.get("/builds/nope/diagnose/src/x.py", params={"shard": 0})
    assert r.status_code == 404


def test_diagnosis_unknown_registered_file_404(client):
    _register(client)
    r = _diagnose(client, path="src/missing.py")
    assert r.status_code == 404


def test_diagnosis_shard_out_of_range_409(client):
    _register(client)
    r = _diagnose(client, shard=9)
    assert r.status_code == 409


def test_diagnosis_requires_shard_param(client):
    _register(client)
    r = client.get("/builds/fd1/diagnose/src/flaky.py")
    assert r.status_code == 422


# ---------------------------------------------------------------- 证据不足

def test_no_attempt_is_insufficient_evidence(client):
    _register(client)
    body = _diagnose(client).json()
    assert body["sufficient_evidence"] is False
    assert body["insufficient_evidence"] is True
    assert body["window_size"] == 0
    assert body["attempts"] == []
    assert body["flaky_lines"] == []
    assert body["flaky_branches"] == []
    assert body["message"] and "证据不足" in body["message"]
    assert body["reason_code"] == "no_effective_attempt"


def test_single_attempt_is_insufficient_evidence(client):
    _register(client)
    assert _upload(client, 0, 1, S0_A1).status_code == 200
    body = _diagnose(client).json()
    assert body["window_size"] == 1
    assert body["attempts"] == [1]
    assert body["sufficient_evidence"] is False
    assert body["reason_code"] == "insufficient_evidence"
    # 单次尝试无法证明间歇性，即使该行本次漏测也不列出。
    assert body["flaky_lines"] == []
    assert body["flaky_branches"] == []


# ---------------------------------------------------------------- 两次尝试

def test_two_attempts_marks_hits_and_misses(client):
    _register(client)
    _upload(client, 0, 1, S0_A1)
    _upload(client, 0, 2, S0_A2)

    r = _diagnose(client)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["sufficient_evidence"] is True
    assert body["attempts"] == [1, 2]
    # shard1 尚未上报：构建未收齐，给出 warning，但诊断数据照常返回。
    assert body["complete"] is False
    assert body["warning"]

    # 没有其他分片上报时，行4/5/7 都呈间歇性。
    assert _line_numbers(body) == [4, 5, 7]
    line4 = _find_line(body, 4)
    assert line4["hit_attempts"] == [2]
    assert line4["missed_attempts"] == [1]
    assert line4["hits"] == [2] and line4["misses"] == [1]
    line5 = _find_line(body, 5)
    assert line5["hit_attempts"] == [1]
    assert line5["missed_attempts"] == [2]
    line7 = _find_line(body, 7)
    assert line7["hit_attempts"] == [1]
    assert line7["missed_attempts"] == [2]

    assert _branch_arcs(body) == [[3, 4], [3, 5], [7, 8]]
    b34 = _find_branch(body, 3, 4)
    assert b34["hit_attempts"] == [1]
    assert b34["missed_attempts"] == [2]
    assert b34["branch"] == [3, 4]
    b35 = _find_branch(body, 3, 5)
    assert b35["hit_attempts"] == [2]
    assert b35["missed_attempts"] == [1]

    # 稳定命中的 1/2/3/6、从未命中的 8 均不列出。
    for stable in (1, 2, 3, 6, 8):
        assert all(x["line_no"] != stable for x in body["flaky_lines"])
    # 稳定分支 6->7 不列出。
    assert all(b["branch"] != [6, 7] for b in body["flaky_branches"])


# ---------------------------------------------------------------- 三次 + 其他分片排除

def test_three_attempts_and_other_shard_exclusion(client):
    _register(client)
    for a, payload in ((1, S0_A1), (2, S0_A2), (3, S0_A3)):
        _upload(client, 0, a, payload)
    _upload(client, 1, 1, S1_A1)

    body = _diagnose(client).json()
    assert body["complete"] is True
    assert body["warning"] is None
    assert body["attempts"] == [1, 2, 3]
    assert body["window_size"] == 3

    # 行5 因 shard1 现行命中被排除 -> 只剩 4、7。
    assert _line_numbers(body) == [4, 7]
    line4 = _find_line(body, 4)
    assert line4["hit_attempts"] == [2, 3]
    assert line4["missed_attempts"] == [1]
    # 当前（attempt3）行4 被本分片命中，且无其他分片命中 -> 整体现行覆盖。
    assert line4["currently_hit_by_this_shard"] is True
    assert line4["currently_covered_overall"] is True

    line7 = _find_line(body, 7)
    assert line7["hit_attempts"] == [1]
    assert line7["missed_attempts"] == [2, 3]
    # 当前 attempt3 漏测行7，又无其他分片 -> 目前整体未覆盖。
    assert line7["currently_hit_by_this_shard"] is False
    assert line7["currently_covered_overall"] is False

    # 分支 7->8 同样因 shard1 被排除；稳定的 6->7 不列出。
    assert _branch_arcs(body) == [[3, 4], [3, 5]]
    b34 = _find_branch(body, 3, 4)
    assert b34["hit_attempts"] == [1]
    assert b34["missed_attempts"] == [2, 3]
    assert b34["currently_covered_overall"] is False
    b35 = _find_branch(body, 3, 5)
    assert b35["hit_attempts"] == [2, 3]
    assert b35["missed_attempts"] == [1]
    assert b35["currently_covered_overall"] is True


def test_other_shard_replacement_lifts_exclusion(client):
    _register(client)
    _upload(client, 0, 1, S0_A1)
    _upload(client, 0, 2, S0_A2)
    _upload(client, 0, 3, S0_A3)
    _upload(client, 1, 1, S1_A1)

    before = _diagnose(client).json()
    assert 5 not in _line_numbers(before)
    assert [7, 8] not in _branch_arcs(before)

    # shard1 换报为不命中行5/分支7->8 的新尝试后，排除解除。
    r = _upload(
        client,
        1,
        2,
        {"files": {"src/flaky.py": {"executed_lines": [], "executed_branches": []}}},
    )
    assert r.status_code == 200
    after = _diagnose(client).json()
    assert 5 in _line_numbers(after)
    assert [7, 8] in _branch_arcs(after)


# ---------------------------------------------------------------- 同号重发 / 旧号

def test_same_attempt_resend_does_not_take_slot_or_change_content(client):
    _register(client)
    _upload(client, 0, 1, S0_A1)
    _upload(client, 0, 2, S0_A2)

    # 用“不同内容”重发当前同号 attempt2：必须 duplicate_unchanged，
    # 既不增加窗口名额，也不得覆盖该尝试留存的命中快照。
    altered = {
        "files": {
            "src/flaky.py": {
                # 若被错误写入，行5 在两次尝试中都命中，将不再间歇。
                "executed_lines": [1, 2, 3, 5, 4, 6],
                "executed_branches": [[3, 5], [6, 7], [7, 8]],
            }
        }
    }
    r = _upload(client, 0, 2, altered)
    assert r.json()["status"] == "duplicate_unchanged"

    body = _diagnose(client).json()
    assert body["attempts"] == [1, 2]
    line5 = _find_line(body, 5)
    assert line5["hit_attempts"] == [1]
    assert line5["missed_attempts"] == [2]

    hist = client.get("/builds/fd1/shards/0/history").json()
    assert [a["attempt"] for a in hist["attempts"]] == [1, 2]


def test_stale_attempt_rejected_keeps_window(client):
    _register(client)
    _upload(client, 0, 1, S0_A1)
    _upload(client, 0, 2, S0_A2)
    r = _upload(client, 0, 1, S0_A1)
    assert r.status_code == 409
    body = _diagnose(client).json()
    assert body["attempts"] == [1, 2]


# ---------------------------------------------------------------- 窗口上限 3

def test_window_is_capped_at_three_effective_attempts(client):
    _register(client)
    for a, payload in ((1, S0_A1), (2, S0_A2), (3, S0_A3), (4, S0_A4)):
        resp = _upload(client, 0, a, payload)
        assert resp.json()["status"] == "accepted"
    _upload(client, 1, 1, S1_A1)

    hist = client.get("/builds/fd1/shards/0/history").json()
    assert hist["window_limit"] == 3
    assert [a["attempt"] for a in hist["attempts"]] == [2, 3, 4]

    body = _diagnose(client).json()
    assert body["attempts"] == [2, 3, 4]
    # 行4 唯一的漏测在 attempt1，已滑出窗口 -> 窗口内全中，不再列出。
    assert _line_numbers(body) == [7]
    line7 = _find_line(body, 7)
    assert line7["hit_attempts"] == [4]
    assert line7["missed_attempts"] == [2, 3]

    # 分支3->4 与 3->5 在 2/3/4 中仍有命中/漏测翻转。
    assert _branch_arcs(body) == [[3, 4], [3, 5]]
    b34 = _find_branch(body, 3, 4)
    assert b34["hit_attempts"] == [4]
    assert b34["missed_attempts"] == [2, 3]
    b35 = _find_branch(body, 3, 5)
    assert b35["hit_attempts"] == [2, 3]
    assert b35["missed_attempts"] == [4]


# ---------------------------------------------------------------- 换报失败回滚

def test_failed_replacement_keeps_window_and_current_coverage(
    client, monkeypatch
):
    from app.repository import list_uncovered

    _register(client)
    _upload(client, 0, 1, S0_A1)
    _upload(client, 0, 2, S0_A2)
    _upload(client, 1, 1, S1_A1)

    db = get_conn()
    before_uncovered = list_uncovered(db, "fd1", "src/flaky.py")
    before_diag = diagnose_shard_file(db, "fd1", 0, "src/flaky.py")
    assert before_diag["attempts"] == [1, 2]

    # 让“窗口裁剪”这一步在新明细/新窗口写入之后抛错，模拟换报事务中途失败。
    def boom(*_args, **_kwargs):
        raise RuntimeError("simulated trim failure")

    monkeypatch.setattr("app.repository._trim_attempt_window", boom)

    req = ReportUploadRequest(
        build_id="fd1", shard=0, attempt=3, files=S0_A3["files"]
    )
    with pytest.raises(RuntimeError):
        replace_report(db, req)

    monkeypatch.undo()

    # 现行生效尝试仍是 2，现行覆盖完全不变。
    status_rows = db.execute(
        "SELECT attempt FROM reports WHERE build_id='fd1' AND shard=0"
    ).fetchone()
    assert status_rows["attempt"] == 2
    assert list_uncovered(db, "fd1", "src/flaky.py") == before_uncovered

    # 留存窗口仍是 [1,2]，没有 attempt3 的任何残留。
    hist = list_shard_attempt_history(db, "fd1", 0)
    assert [a["attempt"] for a in hist["attempts"]] == [1, 2]
    leftover = db.execute(
        "SELECT COUNT(*) AS c FROM shard_attempts "
        "WHERE build_id='fd1' AND shard=0 AND attempt=3"
    ).fetchone()["c"]
    assert leftover == 0
    leftover_rows = db.execute(
        "SELECT COUNT(*) AS c FROM attempt_coverage_rows "
        "WHERE build_id='fd1' AND shard=0 AND attempt=3"
    ).fetchone()["c"]
    assert leftover_rows == 0

    after_diag = diagnose_shard_file(db, "fd1", 0, "src/flaky.py")
    assert after_diag["attempts"] == [1, 2]
    assert [x["line_no"] for x in after_diag["flaky_lines"]] == [4, 7]


# ---------------------------------------------------------------- 旧库回填

OLD_SCHEMA = """
CREATE TABLE builds (
    build_id TEXT PRIMARY KEY,
    expected_shards INTEGER NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE TABLE build_files (
    build_id TEXT NOT NULL,
    path TEXT NOT NULL,
    kind TEXT NOT NULL,
    line_no INTEGER NOT NULL,
    branch_no INTEGER,
    UNIQUE (build_id, path, kind, line_no, branch_no)
);
CREATE TABLE reports (
    build_id TEXT NOT NULL,
    shard INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    received_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (build_id, shard)
);
CREATE TABLE coverage_rows (
    build_id TEXT NOT NULL,
    shard INTEGER NOT NULL,
    path TEXT NOT NULL,
    kind TEXT NOT NULL,
    line_no INTEGER NOT NULL,
    branch_no INTEGER,
    UNIQUE (build_id, shard, path, kind, line_no, branch_no)
);
"""


def test_legacy_database_seeds_window_from_current_attempt(tmp_path):
    db_path = str(tmp_path / "legacy.db")

    # 用“旧版本结构”造库：没有任何 shard_attempts / attempt_coverage_rows。
    legacy = sqlite3.connect(db_path)
    legacy.executescript(OLD_SCHEMA)
    legacy.execute(
        "INSERT INTO builds (build_id, expected_shards) VALUES ('old1', 2)"
    )
    legacy.executemany(
        "INSERT INTO build_files (build_id, path, kind, line_no, branch_no) "
        "VALUES ('old1','src/a.py', ?, ?, ?)",
        [
            ("line", 1, None),
            ("line", 2, None),
            ("line", 3, None),
            ("branch", 2, 3),
            ("branch", 2, 4),
        ],
    )
    # 旧库当前仍生效的是 attempt 7，命中行1/2 与分支2->3。
    legacy.execute(
        "INSERT INTO reports (build_id, shard, attempt) VALUES ('old1', 0, 7)"
    )
    legacy.executemany(
        "INSERT INTO coverage_rows "
        "(build_id, shard, path, kind, line_no, branch_no) "
        "VALUES ('old1', 0, 'src/a.py', ?, ?, ?)",
        [("line", 1, None), ("line", 2, None), ("branch", 2, 3)],
    )
    legacy.commit()
    legacy.close()

    # 新版本初始化：自动建新表并回填。
    db = reset_for_tests(db_path)
    # 注意：不关闭 db —— 它就是全局连接，留给下一个用例的 reset_for_tests 处理。
    body = diagnose_shard_file(db, "old1", 0, "src/a.py")
    # 从仍生效的 attempt7 开始留存 -> 窗口只有 1 条 -> 证据不足。
    assert body["attempts"] == [7]
    assert body["window_size"] == 1
    assert body["sufficient_evidence"] is False
    hist = list_shard_attempt_history(db, "old1", 0)
    assert hist["attempts"][0]["attempt"] == 7
    assert hist["attempts"][0]["hit_count"] == 3

    # 下一次更高尝试号生效后，窗口推进到 [7,8]，开始能诊断间歇性。
    req = ReportUploadRequest(
        build_id="old1",
        shard=0,
        attempt=8,
        files={
            "src/a.py": {
                # 行2 本次漏测、行3 新命中；分支2->3 漏、2->4 中
                "executed_lines": [1, 3],
                "executed_branches": [[2, 4]],
            }
        },
    )
    replace_report(db, req)
    body2 = diagnose_shard_file(db, "old1", 0, "src/a.py")
    assert body2["attempts"] == [7, 8]
    line_numbers = [x["line_no"] for x in body2["flaky_lines"]]
    # 行2：attempt7 中、attempt8 漏 -> 间歇；行1 两次全中排除；
    # 行3：7 漏 8 中 -> 间歇。
    assert line_numbers == [2, 3]
    line2 = next(x for x in body2["flaky_lines"] if x["line_no"] == 2)
    assert line2["hit_attempts"] == [7]
    assert line2["missed_attempts"] == [8]
    arcs = [x["branch"] for x in body2["flaky_branches"]]
    assert arcs == [[2, 3], [2, 4]]


# ---------------------------------------------------------------- 快照一致性

def _new_conn(db) -> sqlite3.Connection:
    from app.config import settings

    db_path = db.execute("PRAGMA database_list").fetchone()[2]
    conn = sqlite3.connect(
        db_path,
        timeout=settings.busy_timeout_ms / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {settings.busy_timeout_ms}")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def test_diagnosis_reads_one_committed_snapshot(client):
    _register(client)
    _upload(client, 0, 1, S0_A1)
    _upload(client, 0, 2, S0_A2)
    _upload(client, 1, 1, S1_A1)

    db = get_conn()
    baseline = diagnose_shard_file(db, "fd1", 0, "src/flaky.py")
    assert [x["line_no"] for x in baseline["flaky_lines"]] == [4, 7]

    other = _new_conn(db)
    try:
        # 另一个连接拿到写锁，删掉 shard1 的“排除命中”并推进窗口，
        # 但先不提交：诊断连接必须仍读到完整旧状态。
        other.execute("BEGIN IMMEDIATE")
        other.execute(
            "DELETE FROM coverage_rows WHERE build_id='fd1' AND shard=1"
        )
        other.execute(
            "DELETE FROM shard_attempts WHERE build_id='fd1' AND shard=1"
        )

        snap = diagnose_shard_file(db, "fd1", 0, "src/flaky.py")
        assert [x["line_no"] for x in snap["flaky_lines"]] == [4, 7]
        assert 5 not in [x["line_no"] for x in snap["flaky_lines"]]

        other.execute("ROLLBACK")

        # 回滚后依旧是旧状态。
        after_rollback = diagnose_shard_file(db, "fd1", 0, "src/flaky.py")
        assert [x["line_no"] for x in after_rollback["flaky_lines"]] == [4, 7]
    finally:
        other.close()


def test_diagnosis_holds_one_snapshot_across_mid_read_commit(
    client, monkeypatch
):
    """诊断途中另一连接提交了“删除 shard1 命中”，本次诊断仍读同一旧快照。

    若历史读取与其他分片命中查询不在同一读事务/快照里，后半段就会看到新
    提交（line5 解除排除），从而产生撕裂结论。
    """
    from app import repository

    _register(client)
    _upload(client, 0, 1, S0_A1)
    _upload(client, 0, 2, S0_A2)
    _upload(client, 0, 3, S0_A3)
    _upload(client, 1, 1, S1_A1)

    db = get_conn()
    original_build_status = repository.build_status

    def commit_shard1_delete_after_first_read(tx, build_id):
        # 先执行原始状态查询：它在诊断已开启的读事务内发出第一条 SELECT，
        # WAL 读快照于此刻确定。
        result = original_build_status(tx, build_id)
        writer = _new_conn(db)
        try:
            # 自动提交模式下 DELETE 立即提交：一个新的已提交状态。
            writer.execute(
                "DELETE FROM coverage_rows WHERE build_id='fd1' AND shard=1"
            )
            writer.execute(
                "DELETE FROM shard_attempts WHERE build_id='fd1' AND shard=1"
            )
        finally:
            writer.close()
        return result

    monkeypatch.setattr(
        repository, "build_status", commit_shard1_delete_after_first_read
    )

    body = diagnose_shard_file(db, "fd1", 0, "src/flaky.py")
    # 同一快照：shard1 的现行命中仍可见，line5 / 7->8 仍被排除。
    assert [x["line_no"] for x in body["flaky_lines"]] == [4, 7]
    assert [x["branch"] for x in body["flaky_branches"]] == [[3, 4], [3, 5]]

    monkeypatch.undo()

    # 诊断事务结束后，新的诊断读到新快照：排除解除。
    fresh = diagnose_shard_file(db, "fd1", 0, "src/flaky.py")
    assert 5 in [x["line_no"] for x in fresh["flaky_lines"]]


# ---------------------------------------------------------------- 路由别名

@pytest.mark.parametrize(
    "url",
    [
        "/builds/fd1/diagnose/src/flaky.py?shard=0",
        "/builds/fd1/diagnosis/src/flaky.py?shard=0",
        "/builds/fd1/diagnostics/src/flaky.py?shard=0",
        "/builds/fd1/flaky/src/flaky.py?shard=0",
        "/builds/fd1/intermittent/src/flaky.py?shard=0",
        "/builds/fd1/shards/0/diagnose/src/flaky.py",
        "/builds/fd1/shards/0/flaky/src/flaky.py",
        "/builds/fd1/diagnose?shard=0&path=src/flaky.py",
        "/builds/fd1/diagnosis?shard_id=0&file=src/flaky.py",
        "/builds/fd1/shards/0/diagnose?path=src/flaky.py",
        "/builds/fd1/shards/0/diagnosis?file=src/flaky.py",
        "/builds/fd1/shards/0/files/src/flaky.py/diagnose",
        "/builds/fd1/files/src/flaky.py/diagnose?shard=0",
        "/builds/fd1/shards/0/files/src/flaky.py/flaky",
    ],
)
def test_endpoint_path_aliases(client, url):
    _register(client)
    _upload(client, 0, 1, S0_A1)
    _upload(client, 0, 2, S0_A2)
    r = client.get(url)
    assert r.status_code == 200, (url, r.status_code, r.text)
    body = r.json()
    assert body["build_id"] == "fd1"
    assert body["shard"] == 0
    assert body["path"] == "src/flaky.py"
    assert body["sufficient_evidence"] is True


def test_post_diagnosis_endpoint(client):
    _register(client)
    _upload(client, 0, 1, S0_A1)
    _upload(client, 0, 2, S0_A2)
    for payload in (
        {"shard": 0, "path": "src/flaky.py"},
        {"shard": 0, "file": "src/flaky.py"},
    ):
        r = client.post("/builds/fd1/diagnose", json=payload)
        assert r.status_code == 200, r.text
        assert r.json()["sufficient_evidence"] is True
        assert _line_numbers(r.json()) == [4, 5, 7]
