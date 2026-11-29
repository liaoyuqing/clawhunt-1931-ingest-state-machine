# 入库任务状态机 / worker / 进度查询（工单 1931）

知识库入库流水线的服务端实现：`kb_ingest_job` 状态机、`SELECT … FOR UPDATE SKIP LOCKED`
领取任务的 worker、失败自动重试，以及两个只读的进度查询接口。

所有测试都在**真实 PostgreSQL 16.4** 上跑（`SKIP LOCKED`、部分唯一索引、`pgvector`
列类型只在 PostgreSQL 上存在），不使用 SQLite。

## 1. 目录结构

```
app/config.py          全部环境变量（含 RETRY_DELAYS_SECONDS）与 DSN 脱敏
app/models.py          kb_document / kb_document_version / kb_chunk / kb_ingest_job / kb_ingest_job_event
app/state.py           状态转移表 ALLOWED + transition() 单一写入入口
app/chunking.py        确定性切片（同一输入得到同一 ordinal）
app/worker.py          claim_one() / process_one() / run_once() / switch_version()
app/stubs.py           Parser / Embedder / Notifier 协议与 Fake 实现
app/schemas.py         接口响应模型
app/api.py             GET /api/kb/jobs/{id} 与 GET /api/kb/documents/{id}/jobs
migrations/            Alembic（0001_ingest 建全部表与索引）
tests/                 78 个用例，真库运行
scripts/evidence.py    重新生成 docs/checks/*.log（数字全部实测）
docs/state-diagram.md  状态图（mermaid）
docs/checks/           pytest.log 与四条 AC 的机器可读日志
```

## 2. 依赖与运行环境

| 项 | 要求 |
| --- | --- |
| Python | 3.11 及以上（实测 3.11.9） |
| PostgreSQL | 16.x（实测 16.4），需要能 `CREATE EXTENSION vector` |
| pgvector | 0.8.7（实测），扩展名 `vector` |
| Redis | 本单不使用，重试调度走 `next_retry_at` 列，无需外部队列 |
| 外部服务 | 无。解析、向量化、通知全部为桩，见 `app/stubs.py` |

安装：

```
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

预期输出：最后一行形如 `Successfully installed SQLAlchemy-2.0.36 alembic-1.13.3 …`，退出码 0。

## 3. 配置

配置与密钥只从环境变量读取，仓库里只有 `.env.example`，`.env` 在 `.gitignore` 中。

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `KB_DSN` | 无（必填） | 形如 `postgresql+psycopg://用户@主机:5432/库名`，必须带 `+psycopg` 驱动名 |
| `RETRY_DELAYS_SECONDS` | `60,300,900` | 三次自动重试的间隔秒数，逗号分隔；**测试注入 `0,0,0`** |
| `KB_CHUNK_SIZE_CHARS` | `600` | 切片窗口字符数 |
| `KB_POLL_INTERVAL_SECONDS` | `5` | worker 轮询间隔 |
| `KB_WORKER_ID` | `worker-local-1` | 写入 `locked_by` 的身份，便于排查 |

`max_attempts` 由 `RETRY_DELAYS_SECONDS` 推导：首次尝试 + 每个间隔一次重试，默认 4。

## 4. 建库与迁移

```
createdb kb_ingest            # 或在已连上的会话里执行 CREATE DATABASE kb_ingest;
psql -d kb_ingest -c "CREATE EXTENSION IF NOT EXISTS vector;"
set KB_DSN=postgresql+psycopg://kb_app@db-host:5432/kb_ingest
alembic upgrade head
```

预期输出：`INFO  [alembic.runtime.migration] Running upgrade  -> 0001_ingest`，退出码 0。
迁移里同时建了部分唯一索引 `uq_kb_ingest_job_active_version`：`(document_id, version_id)`
在 `status <> 'done'` 上唯一，因此同一版本不会同时有两个在跑的入库任务。

## 5. 跑测试

测试写自己的测试库，不需要清空业务库：

```
set KB_TEST_DSN=postgresql+psycopg://postgres@db-host:55462/kb_ingest_test
python -m pytest -v
```

预期输出末行：`78 passed`，退出码 0。`tests/conftest.py` 用真实的 Alembic 迁移建表，
所以每次跑测试都顺带验证了迁移本身。

重新生成验收日志（数字由脚本现场算出，不手写）：

```
python scripts/evidence.py
```

预期输出：五份 `docs/checks/*.log`，每份末行 `RESULT=PASS`。

## 6. 状态机

`app/state.py` 是唯一允许写 `job.status` 的地方：转移表 `ALLOWED` 决定合法性，
`transition()` 是唯一入口，非法转移抛 `IllegalTransition`，每次合法转移追加一行
`kb_ingest_job_event`。业务代码里没有 `job.status = …` 这样的赋值。

```
queued -> parsing -> chunking -> indexing -> embedding -> done
   任一阶段 -> failed（记录 failed_stage 与 error_message，排 next_retry_at）
   failed -> queued（下一次尝试开始前重置错误信息）
   queued -> done（仅当同 (document_id, version_id) 已 done 的幂等短路）
```

状态图见 `docs/state-diagram.md`。

## 7. worker 领取与幂等

`app/worker.py::claim_one()` 的原始 SQL：

```sql
SELECT id FROM kb_ingest_job
WHERE deleted_at IS NULL
  AND (status = 'queued'
       OR (status = 'failed' AND attempt < max_attempts
           AND (next_retry_at IS NULL OR next_retry_at <= now())))
ORDER BY seq
LIMIT 1
FOR UPDATE SKIP LOCKED
```

领取顺序按 `seq`（插入时取一次数据库序列，单调递增），不按 `created_at`：
同一事务里插入的多条任务时间戳完全相同，用它排序会让队列顺序随机漂移，
集成测试就会出现「时好时坏」的假失败。

幂等判定：任务按 `(document_id, version_id)` 去重。若同一对已有 `done` 的任务，新任务
直接置 `done`，不再解析、切片、向量化，也不改写任何已存的向量；部分唯一索引再挡住
并发的重复入队。事务边界见第 8 节。

## 8. 版本切换与事务

`switch_version()` 在 worker 的**同一个事务**里做两件事：把 `document.current_version_id`
指向新版本，并把同文档旧版本的切片 `is_active` 置 `false`。旧切片保留不删，历史回答按
切片 id 仍能查到原文。中途异常则整体回滚，不会出现「指针已动、旧切片仍活跃」的半切状态。

## 9. 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/kb/jobs/{id}` | 单个任务：状态、阶段、尝试次数、失败阶段与错误、时间戳、事件历史 |
| GET | `/api/kb/documents/{id}/jobs` | 某文档的任务列表，`limit`（1–100，默认 20）与 `offset` 分页，按创建时间倒序 |
| GET | `/healthz` | 存活探针 |

启动服务（端口按部署环境自定，本机示例用 8000）：

```
uvicorn app.api:app --port 8000
```

未知 id 返回 404，非法 UUID 返回 422，软删除的文档按不存在处理。

## 10. 与 S2-INFRA 的对接点

本单所有外部依赖都是协议桩，替换实现即可接入真实基础设施，业务代码不用改：

| 协议（`app/stubs.py`） | 现在的桩 | 接入点 |
| --- | --- | --- |
| `Parser.parse(source_uri) -> str` | `FakeParser` | 解析服务：PDF/DOCX 转纯文本 |
| `Embedder.embed(texts) -> list[list[float]]` | `FakeEmbedder` | 向量化服务；维度需与 `EMBEDDING_DIM` 一致 |
| `Notifier.notify_uploader(...)` | `FakeNotifier` | 失败通知上传人（站内信/邮件/IM 均可） |

worker 循环用 `run_once()` 逐个 tick 调用，`due_jobs()` 便于排障；没有引入额外队列。

## 11. 已知范围与不含项

- 本单不实现检索与带出处问答本身（同模块的后续工单），只保证切片与向量可用、旧切片可回看。
- 未接入真实解析/向量化/通知服务，也未接入 Redis：重试调度靠数据库列，不依赖外部队列。
- `EMBEDDING_DIM` 固定为 8 是为桩向量准备的；换真实模型时改这个常量并重新迁移。
- 采集卡点：worker 若在 `claim_one()` 之后、`process_one()` 之前崩溃，行锁随连接释放，
  任务仍是 `queued`，会被下一个 worker 重新领取——这是刻意的至少一次语义，重复处理由幂等键吸收。

