# 入库任务状态图

`kb_ingest_job` 的状态由 `app/state.py::ALLOWED` 唯一决定，`transition()` 是唯一写入入口。

```mermaid
stateDiagram-v2
    [*] --> queued: 入队（新版本上传）
    queued --> parsing: worker 领取
    parsing --> chunking
    chunking --> indexing
    indexing --> embedding
    embedding --> done: switch_version() 同事务发布
    parsing --> failed: 解析异常
    chunking --> failed: 无可用文本
    indexing --> failed: 切片写入异常
    embedding --> failed: 向量化异常
    failed --> queued: 重试（attempt < max_attempts，next_retry_at 已到）
    failed --> [*]: 重试次数用尽（终端）
    done --> [*]
    queued --> done: 同 (document_id, version_id) 已 done 的幂等短路
```

## 每条转移的副作用

| 转移 | 副作用 |
| --- | --- |
| `* -> failed` | 写 `failed_stage`、`error_message`、`finished_at`；给出间隔时写 `next_retry_at = now() + 间隔` |
| `failed -> queued` | 清 `error_message`、`locked_by`、`locked_at`；`failed_stage` 保留用于诊断 |
| `* -> done` | 写 `finished_at`、清 `error_message`、清 `next_retry_at` |
| 任意合法转移 | 追加一行 `kb_ingest_job_event`（from_status / to_status / attempt / stage / actor / created_at） |

## 重试间隔

默认 `RETRY_DELAYS_SECONDS=60,300,900`，即 1、5、15 分钟；`max_attempts = 3 + 1 = 4`。
测试注入 `0,0,0`，于是三次重试在同一进程内瞬间完成——这也是集成测试能真跑的原因。
调度侧只领取 `status='failed' AND attempt < max_attempts AND next_retry_at <= now()` 的任务。

## 事务边界

```mermaid
sequenceDiagram
    participant W as worker
    participant DB as PostgreSQL
    W->>DB: BEGIN
    W->>DB: SELECT … FOR UPDATE SKIP LOCKED（领取并锁行）
    W->>DB: transition(parsing/chunking/indexing/embedding)（写事件行）
    W->>DB: switch_version()：指针切到新版本 + 旧切片 is_active=false（保留不删）
    W->>DB: transition(done)
    W->>DB: COMMIT（两件事要么都可见，要么都不可见）
```

失败时 `ROLLBACK`，行回到上一次尝试提交时的状态，随后在同一连接上重新加锁并写 `failed`。

