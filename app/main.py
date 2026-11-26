"""FastAPI 应用：构建登记、报告上报（含换报）、未覆盖查询。"""

from __future__ import annotations

import sqlite3
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from . import repository
from .coverage_parser import CoverageParseError, parse_report_payload
from .db import get_conn, init_db
from .schemas import (
    BuildManifestRequest,
    BuildResponse,
    BuildStatus,
    DiagnosisRequest,
    ReportAccepted,
    UncoveredResponse,
)


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="Coverage Collector",
    version="1.0.0",
    description=(
        "接收 coverage.py JSON 报告的分片覆盖收集服务。"
        "支持按尝试号换报、事务化重算与逐文件未覆盖查询。"
    ),
    lifespan=lifespan,
)


@app.exception_handler(sqlite3.OperationalError)
def _sqlite_busy_handler(_: Request, exc: sqlite3.OperationalError) -> JSONResponse:
    # 写锁等待超时等：提示客户端重试，不破坏既有版本。
    return JSONResponse(
        status_code=503,
        content={"detail": f"数据库暂时不可用，请重试: {exc}"},
    )


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


# ---------------------------------------------------------------- 构建登记

@app.post("/builds", response_model=BuildResponse, status_code=201)
def register_build(
    manifest: BuildManifestRequest,
    conn: sqlite3.Connection = Depends(get_conn),
) -> BuildResponse:
    try:
        n_files = repository.register_build(conn, manifest)
    except repository.ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return BuildResponse(
        build_id=manifest.build_id,
        expected_shards=manifest.expected_shards,
        registered_files=n_files,
    )


@app.get("/builds/{build_id}", response_model=BuildStatus)
def get_build_status(
    build_id: str, conn: sqlite3.Connection = Depends(get_conn)
) -> BuildStatus:
    try:
        return BuildStatus(**repository.build_status(conn, build_id))
    except repository.NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/builds/{build_id}/files")
def list_files(
    build_id: str, conn: sqlite3.Connection = Depends(get_conn)
) -> dict[str, Any]:
    try:
        return {"build_id": build_id, "files": repository.list_build_files(conn, build_id)}
    except repository.NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


# ---------------------------------------------------------------- 报告上报

@app.post(
    "/builds/{build_id}/shards/{shard}/attempts/{attempt}",
    response_model=ReportAccepted,
)
async def upload_report(
    build_id: str,
    shard: int,
    attempt: int,
    request: Request,
    conn: sqlite3.Connection = Depends(get_conn),
) -> ReportAccepted:
    """上报一份 coverage.py JSON 报告。

    路径携带分片号与尝试号；请求体为 coverage.py ``coverage json`` 的原始产物
    （顶层含 ``files``）。换报语义见 :mod:`app.repository`。
    """
    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="请求体不是合法 JSON") from exc

    try:
        req = parse_report_payload(build_id, shard, attempt, payload)
    except CoverageParseError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    try:
        result = repository.replace_report(conn, req)
    except repository.NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except repository.ConflictError as exc:
        # 尝试号过旧：当前生效版本不动。
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return ReportAccepted(**result)


# ---------------------------------------------------------------- 未覆盖查询

@app.get(
    "/builds/{build_id}/uncovered/{path:path}",
    response_model=UncoveredResponse,
)
def get_uncovered(
    build_id: str,
    path: str,
    conn: sqlite3.Connection = Depends(get_conn),
) -> UncoveredResponse:
    """按文件查未覆盖行/分支。

    只有构建的预期分片全部收齐后才返回结果；未收齐时 ``complete=false``
    且列表为空。换报事务进行中读到的始终是一份完整旧版（WAL 快照）。
    """
    try:
        return UncoveredResponse(
            **repository.list_uncovered(conn, build_id, path)
        )
    except repository.NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


# ---------------------------------------------------------------- 间歇漏测诊断
#
# 路径形态保持宽松：首选与 /uncovered/{path} 一致的
#   GET /builds/{id}/diagnose/{文件路径}?shard=N
# 同时登记若干等价路径/参数别名，方便不同 CI 封装直接接入。

def _run_diagnosis(
    conn: sqlite3.Connection, build_id: str, shard: int, path: str
) -> dict:
    try:
        return repository.diagnose_shard_file(conn, build_id, shard, path)
    except repository.NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except repository.ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


def diagnose_by_file_path(
    build_id: str,
    path: str,
    shard: int | None = None,
    shard_id: int | None = None,
    conn: sqlite3.Connection = Depends(get_conn),
) -> dict:
    """文件路径放在 URL 中的诊断入口（shard 走查询参数）。"""
    selected = shard if shard is not None else shard_id
    if selected is None:
        raise HTTPException(
            status_code=422, detail="必须通过 shard 查询参数指定分片号"
        )
    return _run_diagnosis(conn, build_id, selected, path)


def diagnose_by_shard_path(
    build_id: str,
    shard: int,
    path: str,
    conn: sqlite3.Connection = Depends(get_conn),
) -> dict:
    """分片号与文件路径都在 URL 中的诊断入口。"""
    return _run_diagnosis(conn, build_id, shard, path)


def diagnose_by_query(
    build_id: str,
    shard: int | None = None,
    shard_id: int | None = None,
    shard_no: int | None = None,
    path: str | None = None,
    file: str | None = None,
    file_path: str | None = None,
    filename: str | None = None,
    conn: sqlite3.Connection = Depends(get_conn),
) -> dict:
    """文件路径也走查询参数的诊断入口：/diagnose?shard=0&path=src/x.py。"""
    selected = shard if shard is not None else (shard_id if shard_id is not None else shard_no)
    target_path = path or file or file_path or filename
    if selected is None:
        raise HTTPException(
            status_code=422, detail="必须通过 shard 查询参数指定分片号"
        )
    if not target_path:
        raise HTTPException(
            status_code=422,
            detail="必须通过 path（或 file/file_path）查询参数指定登记文件",
        )
    return _run_diagnosis(conn, build_id, selected, target_path)


def diagnose_shard_exact(
    build_id: str,
    shard: int,
    path: str | None = None,
    file: str | None = None,
    file_path: str | None = None,
    filename: str | None = None,
    conn: sqlite3.Connection = Depends(get_conn),
) -> dict:
    """/builds/{id}/shards/{n}/diagnose?path=... 形态（文件走查询参数）。"""
    target_path = path or file or file_path or filename
    if not target_path:
        raise HTTPException(
            status_code=422,
            detail="必须通过 path（或 file/file_path）查询参数指定登记文件",
        )
    return _run_diagnosis(conn, build_id, shard, target_path)


def diagnose_by_post_body(
    build_id: str,
    body: DiagnosisRequest,
    conn: sqlite3.Connection = Depends(get_conn),
) -> dict:
    """POST 版诊断入口：请求体 {"shard": 0, "path": "src/calc.py"}。"""
    try:
        target_path = body.resolved_path()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return _run_diagnosis(conn, build_id, body.shard, target_path)


def shard_history(
    build_id: str,
    shard: int,
    conn: sqlite3.Connection = Depends(get_conn),
) -> dict:
    try:
        return repository.list_shard_attempt_history(conn, build_id, shard)
    except repository.NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except repository.ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


def shard_history_by_query(
    build_id: str,
    shard: int | None = None,
    shard_id: int | None = None,
    conn: sqlite3.Connection = Depends(get_conn),
) -> dict:
    selected = shard if shard is not None else shard_id
    if selected is None:
        raise HTTPException(
            status_code=422, detail="必须通过 shard 查询参数指定分片号"
        )
    return shard_history(build_id, selected, conn)


# 文件路径在 URL 内、shard 在查询参数 —— 首选形态及同义词。
for _verb in (
    "diagnose", "diagnosis", "diagnostics",
    "flaky", "flaky-lines", "intermittent",
):
    app.add_api_route(
        f"/builds/{{build_id}}/{_verb}/{{path:path}}",
        diagnose_by_file_path,
        methods=["GET"],
        name=f"diagnose_by_file_path_{_verb}",
        summary=f"间歇漏测诊断（/{_verb}/{{path}}?shard=N）",
    )

# shard 也在 URL 内的形态。
for _verb in (
    "diagnose", "diagnosis", "diagnostics",
    "flaky", "flaky-lines", "intermittent",
):
    app.add_api_route(
        f"/builds/{{build_id}}/shards/{{shard}}/{_verb}/{{path:path}}",
        diagnose_by_shard_path,
        methods=["GET"],
        name=f"diagnose_by_shard_path_{_verb}",
        summary=f"间歇漏测诊断（/shards/N/{_verb}/{{path}}）",
    )

# 文件路径走查询参数的精确路径形态。
for _verb in ("diagnose", "diagnosis", "diagnostics", "flaky"):
    app.add_api_route(
        f"/builds/{{build_id}}/{_verb}",
        diagnose_by_query,
        methods=["GET"],
        name=f"diagnose_by_query_{_verb}",
        summary="间歇漏测诊断（?shard=N&path=...）",
    )
    app.add_api_route(
        f"/builds/{{build_id}}/{_verb}",
        diagnose_by_post_body,
        methods=["POST"],
        name=f"diagnose_post_{_verb}",
        summary="间歇漏测诊断（POST JSON）",
    )

# /builds/{id}/shards/{n}/diagnose?path=...（分片在路径、文件在查询）。
for _verb in (
    "diagnose", "diagnosis", "diagnostics",
    "flaky", "flaky-lines", "intermittent",
):
    app.add_api_route(
        f"/builds/{{build_id}}/shards/{{shard}}/{_verb}",
        diagnose_shard_exact,
        methods=["GET"],
        name=f"diagnose_shard_exact_{_verb}",
        summary=f"间歇漏测诊断（/shards/N/{_verb}?path=...）",
    )

# “文件资源 + 诊断后缀”形态：/shards/{n}/files/{path}/diagnose，
# 以及不带 shard 前缀、shard 走查询的 /files/{path}/diagnose?shard=N。
for _verb in ("diagnose", "diagnosis", "flaky"):
    app.add_api_route(
        f"/builds/{{build_id}}/shards/{{shard}}/files/{{path:path}}/{_verb}",
        diagnose_by_shard_path,
        methods=["GET"],
        name=f"diagnose_shard_file_suffix_{_verb}",
        summary=f"间歇漏测诊断（/shards/N/files/{{path}}/{_verb}）",
    )
    app.add_api_route(
        f"/builds/{{build_id}}/files/{{path:path}}/{_verb}",
        diagnose_by_file_path,
        methods=["GET"],
        name=f"diagnose_file_suffix_{_verb}",
        summary=f"间歇漏测诊断（/files/{{path}}/{_verb}?shard=N）",
    )

# 留存窗口查看入口（便于 CI/排障核对“最近 3 次生效尝试”）。
app.add_api_route(
    "/builds/{build_id}/shards/{shard}/history",
    shard_history,
    methods=["GET"],
    name="shard_history_path",
    summary="分片留存的生效尝试窗口",
)
app.add_api_route(
    "/builds/{build_id}/history",
    shard_history_by_query,
    methods=["GET"],
    name="shard_history_query",
    summary="分片留存的生效尝试窗口（?shard=N）",
)
