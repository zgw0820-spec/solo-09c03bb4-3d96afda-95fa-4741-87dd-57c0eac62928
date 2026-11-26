# Coverage Collector

CI 合入前的覆盖收集服务：用 FastAPI 接收 [coverage.py](https://coverage.readthedocs.io/)
的 JSON 报告，按 **构建 / 分片 / 尝试号** 存入 SQLite，并在所有预期分片收齐后，
按文件返回未覆盖的行与分支。

## 核心语义

1. **先登记，后上报**：`POST /builds` 登记一个构建的预期分片数，以及每个文件的
   可执行行（`executable_lines`）与分支（`branches`，`[源行, 目标行]` 二元组）。
   未覆盖项始终以登记内容为准，上报数据只提供“命中”事实。
2. **收齐才可查**：已收到的分片数达到 `expected_shards` 前，未覆盖查询返回
   `complete=false` 且不给出明细，避免拿不完整数据阻塞/误导 CI。
3. **上报带分片号与尝试号**：
   `POST /builds/{build_id}/shards/{shard}/attempts/{attempt}`，请求体为
   `coverage json` 的原始产物（顶层 `files`，取其中 `executed_lines` 与
   `executed_branches`，其余字段忽略）。
4. **换报规则**：
   - 已生效的尝试只接受**更高尝试号**替代；更旧尝试号返回 `409`，当前结果不动；
   - **同号重发幂等**：返回 `duplicate_unchanged`，不删不写、结果不变。
5. **换报只影响该分片命中过的文件**：事务内仅删除/重建该分片自己的命中明细，
   其他分片数据不触碰。某条行/分支只有在失去**最后一份命中**时，才会在聚合
   结果中变回未覆盖。
6. **事务化与旧版可读**：换报在单个 `BEGIN IMMEDIATE` 事务内完成，配合 SQLite
   WAL，事务进行中读请求始终看到完整旧版；事务失败自动回滚，继续沿用旧版。
7. **间歇漏测诊断**：每个分片额外留存最近 **3 次生效尝试**（含当前）的命中快照，
   供诊断 API 找出“窗口内有时命中、有时漏测，而且目前没有其他分片命中”的行/分支。
   留存与一致性细则见下文[“间歇漏测诊断”](#间歇漏测诊断最近-3-次生效尝试)。

## 间歇漏测诊断（最近 3 次生效尝试）

同一构建反复重跑时，某些行/分支会“一会儿测到、一会儿测不到”。CI 在构建
**已收齐**后，用诊断 API 指定 `build_id`、`shard` 与**登记过的** `path`：

```bash
curl 'http://localhost:8000/builds/flaky-demo-001/diagnose/src/flaky.py?shard=0'
# 等价路径：
#   GET /builds/{id}/diagnosis/{path}?shard=0
#   GET /builds/{id}/diagnostics/{path}?shard=0
#   GET /builds/{id}/flaky/{path}?shard=0
#   GET /builds/{id}/shards/0/diagnose/{path}
#   GET /builds/{id}/diagnose?shard=0&path=src/flaky.py
#   POST /builds/{id}/diagnose   {"shard":0,"path":"src/flaky.py"}
# 查看留存窗口：
#   GET /builds/{id}/shards/0/history
```

判定规则（全部满足才列出）：

1. 是该文件**登记过**的可执行行/分支；
2. 在该分片最近至多 3 次**生效尝试**中**至少命中一次、也至少漏测一次**
   （纯稳定命中与从未命中都不列出）；
3. 在当前已提交状态下，**没有任何其他分片**的生效报告命中它。

每个条目都标明 `hit_attempts` / `missed_attempts`（另有对齐窗口的
`hit_sequence`、`per_attempt` 与 `currently_covered_overall` 等字段；
`flaky_lines`/`flaky_branches` 是首选列表名，`lines`/`branches`、
`hits`/`misses` 等为同义键）。

证据窗口规则：

- **少于 2 次生效尝试**无法证明间歇性：返回 200，但
  `sufficient_evidence=false`、列表为空，并在 `message` 中提示证据不足
  （`reason_code` 为 `no_effective_attempt` 或 `insufficient_evidence`）。
- **只有被接受的上报才推进窗口**：首次上报或更高尝试号会写入该尝试的命中
  快照，并把窗口裁剪到最近 3 次；**同号重发**返回 `duplicate_unchanged`，
  不新增名额、也不覆盖该尝试已留存的内容；更旧尝试号 `409` 拒绝、不留痕。
- **换报失败保留原窗口和现行覆盖**：历史写入、窗口裁剪、`coverage_rows`
  替换与 `reports` 更新在同一个 `BEGIN IMMEDIATE` 事务内，任何一步失败都
  整体回滚。
- **旧库迁移**：新版本首次在旧库上启动时，把 `reports` 中**仍生效的当前
  尝试**连同 `coverage_rows` 现行命中回填为窗口第一条（旧尝试明细已无法
  找回），窗口从 1 次开始计数；回填幂等。
- **一次诊断读同一已提交状态**：诊断内的窗口/历史查询与“其他分片现行命中”
  查询都在同一个 WAL 读事务（`BEGIN` 快照）中完成，不会读到换报中途或
  前后不一致的状态。
- 构建未收齐时仍可做单分片历史分析，但响应给 `complete=false` 与 `warning`：
  此时“无其他分片命中”可能因未上报分片而偏多，CI 应只在 `complete=true`
  后采信最终结论。

## 数据模型（SQLite）

| 表 | 作用 |
| --- | --- |
| `builds` | 构建 ID、预期分片数 |
| `build_files` | 登记的每文件可执行行/分支（未覆盖判定基准） |
| `reports` | 每个分片当前生效的尝试号（每分片至多一行） |
| `coverage_rows` | 各分片**当前生效**报告的命中明细（行/分支），换报时整体替换该分片部分 |
| `shard_attempts` | 诊断窗口：每分片最近 3 次生效尝试的尝试号/时间 |
| `attempt_coverage_rows` | 这些尝试各自的命中快照（换报不删，窗口裁剪时删最旧） |

## API 一览

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `POST /builds` | 登记构建（预期分片 + 文件清单） |
| `GET /builds/{build_id}` | 构建收齐状态、各分片生效尝试号、覆盖版本号 |
| `GET /builds/{build_id}/files` | 登记过的文件列表 |
| `POST /builds/{build_id}/shards/{shard}/attempts/{attempt}` | 上报/换报 |
| `GET /builds/{build_id}/uncovered/{path}` | 按文件查未覆盖行与分支 |
| `GET /builds/{build_id}/diagnose/{path}?shard=N` | **间歇漏测诊断**：最近 3 次生效尝试的命中/漏测标记 + 其他分片命中排除（另有 `/diagnosis`、`/diagnostics`、`/flaky`、`/intermittent` 及 shard 入径/查询体等别名） |
| `POST /builds/{build_id}/diagnose` | 同上，请求体 `{"shard":N,"path":"..."}` |
| `GET /builds/{build_id}/shards/{shard}/history` | 查看该分片留存的生效尝试窗口 |

交互式文档：服务启动后访问 `http://localhost:8000/docs`。

## 快速开始（Docker Compose）

```bash
docker compose up --build
# 服务监听 http://localhost:8000，SQLite 数据持久化在 coverage-data 卷的 /data/coverage.db
```

## 本地运行（无 Docker）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
COVERAGE_DB_PATH=./data/coverage.db uvicorn app.main:app --host 0.0.0.0 --port 8000
```

环境变量：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `COVERAGE_DB_PATH` | `/data/coverage.db` | SQLite 数据库路径 |
| `COVERAGE_BUSY_TIMEOUT_MS` | `5000` | 写锁等待毫秒数，超时返回 503 提示重试 |

## 演示换报全流程

`demo/requests.sh` 是一组可直接执行的 curl 请求，覆盖：登记 → 未收齐拦截 →
两份分片收齐 → 旧版基线 → 同号重发幂等 → 旧尝试号被拒 → 高尝试号换报 →
未覆盖项翻转。

```bash
./demo/requests.sh
# 换报前后对比（src/calc.py）：
#   旧版：uncovered_lines=[4]，uncovered_branches=[[3,4]]
#   换报：uncovered_lines=[7]，uncovered_branches=[[3,5]]
#   （行4获得命中消失；行7与分支3->5失去最后一份命中，变回未覆盖）
```

`demo/coverage_reports/` 下是三份 coverage.py 风格的示例报告。

## 演示间歇漏测诊断

`demo/diagnose.sh` 用一个每次唯一的 build ID 走完整诊断流程，可对同一服务
反复执行：

```bash
docker compose up --build        # 或 BASE_URL=http://localhost:8000 ./demo/diagnose.sh
./demo/diagnose.sh
```

脚本依次演示：

1. 仅 attempt1：`sufficient_evidence=false`，提示证据不足；
2. attempt2 后：行 4/5/7 与分支 `[3,4]`/`[3,5]`/`[7,8]` 出现命中/漏测翻转；
3. 同号重发不占窗口名额，旧尝试号 `409`；
4. attempt3 + shard1 收齐后：行 5、分支 `[7,8]` 因**其他分片现行也命中**被排除，
   最终只剩
   - 行 4：`hit=[2,3] miss=[1]`（当前整体仍覆盖）
   - 行 7：`hit=[1] miss=[2,3]`（当前无任何分片命中，整体未覆盖）
   - 分支 `[3,4]`：`hit=[1] miss=[2,3]`
   - 分支 `[3,5]`：`hit=[2,3] miss=[1]`
5. attempt4 后窗口滑为 `[2,3,4]`：唯一漏测在 attempt1 的行 4 因滑出窗口而
   不再“间歇”，行 7 与两个分支的标记随之更新；
6. 对照 `/uncovered/src/flaky.py` 与 POST 版诊断入口。

对应样例数据：`demo/flaky_manifest.json` 与
`demo/coverage_reports/flaky_shard{0_attempt1..4,1_attempt1}.json`。

## 测试

```bash
pip install -r requirements.txt
pytest -q
```

共 46 个用例，全部通过。原有 15 个覆盖：登记幂等与冲突、收齐门禁、同号重发、旧号拒绝、
换报命中翻转、分片越界、畸形报告、事务失败回滚沿用旧版、WAL 下换报期间读到
完整旧版、并发换报串行化。

新增 `tests/test_diagnosis.py`（31 个，含路由别名参数化）覆盖：0/1 次尝试证据不足、
2/3 次窗口的
命中/漏测标记、稳定项与从不命中项排除、其他分片现行命中排除及其换报后解除、
同号重发不占名额且不改留存内容、旧号拒绝、窗口裁剪到最近 3 次、换报中途失败
回滚后窗口与现行覆盖都不变、旧库结构从当前生效尝试回填、诊断在跨连接中途
提交时仍保持单一快照、以及全部路由/请求体别名。

## 目录结构

```
app/
  config.py           # 环境变量配置
  db.py               # SQLite 连接、WAL、建表/回填、写事务与快照读事务
  schemas.py          # Pydantic 请求/响应模型
  coverage_parser.py  # coverage.py JSON 解析与校验
  repository.py       # 登记/换报/留存窗口/诊断查询核心逻辑
  main.py             # FastAPI 路由
demo/                 # 演示请求脚本与示例报告（requests.sh、diagnose.sh）
tests/                # pytest 套件
```

## 已知限制 / 待补

- 单实例 + 单 SQLite 文件，未做多副本水平扩展（WAL 已支持单实例内读写并发）。
- 构建登记不可变更、不设过期清理；长期运行需要补 TTL/归档策略。
- 上报文件路径若不在登记清单中，其命中会被保存但不参与未覆盖判定
  （未覆盖以登记基准为准），目前仅静默接受，可考虑加告警。
- 未接入鉴权，默认假定运行在可信 CI 内网。
- `Dockerfile`/`docker-compose.yml` 已提供；本次改动未新增第三方依赖，
  新代码全部位于 `app/`（Dockerfile 已 `COPY app ./app`），Compose YAML
  已通过解析核对。当前开发沙箱没有任何容器运行时/守护进程（无 docker/podman、
  无 `CAP_*`、无法跑 rootless dockerd），因此**未实际执行 `docker compose
  up --build`**；已用同一 `requirements.txt` 在 Python 3.11 本地以真实
  uvicorn + 文件 SQLite 启动，完整跑通 `demo/requests.sh` 与
  `demo/diagnose.sh`，并另造旧版库文件验证了启动回填。有 Docker 的环境中
  直接 `docker compose up --build` 即可复现。
- 诊断响应为兼容不同 CI 封装保留了多组同义字段/路径别名；权威字段以
  `flaky_lines`/`flaky_branches`、`attempts`、`hit_attempts`/
  `missed_attempts`、`sufficient_evidence` 为准。后续若与消费方约定了
  唯一契约，可删掉别名精简响应。
- 进程内仍是单 SQLite 连接（`check_same_thread=False`）配合 WAL；写路径用
  `BEGIN IMMEDIATE` 串行化。极高并发下多个同步请求共用一个连接可能出现
  嵌套事务（会被记为 503 可重试），后续可改为每请求连接/连接池彻底消除。
