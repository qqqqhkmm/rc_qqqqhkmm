# 通知投递系统

一个面向高 QPS 业务场景的通知投递系统，用于在业务事件发生时，可靠地调用外部 HTTP(S) API（广告系统、CRM、库存系统等），提供「至少一次投递」语义与可观测性。

---

## 1. 问题拆解（待补充）

> TODO：由你补充本系统要解决的问题背景与拆解，包括：
> - 业务场景与痛点（广告归因、合同同步、库存扣减等）
> - 对通知投递的功能、性能、可靠性要求
> - 与现有系统的边界和依赖关系

---

## 2. 整体架构与核心设计

### 2.1 总体架构

整体链路：

1. 上游业务系统通过 HTTP API 提交“通知意图”（包含目标 URL 与业务 payload）。
2. API 服务将通知写入 RocketMQ Topic，实现解耦与削峰。
3. RocketMQ Consumer 服务从 Topic 消费消息，落库为 `notification_tasks`。
4. TaskProcessor 服务从数据库拉取到期任务，调用下游 HTTP 接口。
5. 失败任务按指数退避重试，超过上限进入死信队列（DLQ）。

架构示意：

```
┌─────────────┐
│  上游系统   │
└──────┬──────┘
       │ HTTP 请求
       ↓
┌───────────────────────────────┐
│   API Server (FastAPI)       │
│ - 接收业务通知请求            │
│ - 写入 RocketMQ Topic        │
└──────┬────────────────────────┘
       │ 生产消息
       ↓
┌───────────────────────────────┐
│   RocketMQ (Topic)           │
│ - 缓冲与削峰                  │
│ - 持久化消息                  │
└──────┬────────────────────────┘
       │ 消费消息
       ↓
┌───────────────────────────────┐
│ Consumer Service              │
│ - 从 RocketMQ 消费            │
│ - 写入 notification_tasks 表  │
└──────┬────────────────────────┘
       │ DB 持久化
       ↓
┌───────────────────────────────┐
│ TaskProcessor Service         │
│ - 拉取 pending/retrying 任务  │
│ - 退避重试 + 熔断 + DLQ       │
│ - 调用外部 HTTP API          │
└──────┬────────────────────────┘
       │ HTTP 调用
       ↓
┌─────────────┐
│  外部API    │
│ (广告/CRM/  │
│  库存系统)  │
└─────────────┘
```

### 2.2 进程与部署单元

系统拆分为 3 类独立服务（均可多实例部署）：

- `api_server.py`
  - FastAPI HTTP 服务，对上游暴露 REST API。
  - 职责：参数校验 + 写入 RocketMQ。

- `rocketmq_consumer_service.py`
  - 进程内创建 `MessageQueueService`，调用 `start_consumer()`。
  - 职责：消费 RocketMQ 消息，转换为 `NotificationTask` 写入数据库。
  - 可通过 RocketMQ 的 group 概念天然做多实例消费负载均衡。

- `task_processor_service.py`
  - 进程内启动 `TaskProcessor` 循环。
  - 职责：从 `notification_tasks` 表拉取到期任务，调用下游 HTTP，处理重试和 DLQ。
  - 多实例共享同一任务表，通过查询条件避免冲突（后续可引入分片与行级锁）。

### 2.3 数据模型与任务生命周期

核心表：

- `notification_tasks`
  - `id`：任务 ID
  - `notification_type`：通知类型（广告注册、订阅付款、商品购买）
  - `target_url`：下游回调地址
  - `payload` / `headers`：JSON 字符串
  - `status`：`pending / processing / retrying / success / failed`
  - `retry_count / max_retries`
  - `last_error`
  - `next_retry_at`：下次重试时间（用于退避调度）
  - `created_at / updated_at / processed_at`

- `notification_dead_letters`
  - 记录超过最大重试次数仍失败或被直接判定失败的任务快照，供后续审计与重放。

任务状态流转：

1. 新建任务：`pending`。
2. TaskProcessor 开始处理：`processing`。
3. 调用成功：`success`，写入 `processed_at`。
4. 调用失败：
   - 若 `retry_count < max_retries`：更新为 `retrying`，计算 `next_retry_at`。
   - 若达到上限：更新为 `failed`，写入 DLQ。

### 2.4 外部接口（API）概览

Base URL：`http://localhost:8000`，默认 v1。

关键接口：

- 通知创建：
  - `POST /api/v1/notifications/ad-registration`
  - `POST /api/v1/notifications/subscription-payment`
  - `POST /api/v1/notifications/product-purchase`
  - `POST /api/v1/notifications/generic`
- 任务查询：
  - `GET /api/v1/tasks/{task_id}`
- 运行状态：
  - `GET /health`：健康检查
  - `GET /api/v1/queue/status`：队列状态（逻辑占位，RocketMQ 长度目前固定为 0）
  - `GET /metrics`：简单监控指标（任务数、状态分布、MQ 可用性）

请求/响应示例、字段说明等细节可参考 `API_DOCS.md`。

---

## 3. 关键工程决策与取舍

本节从系统边界、可靠性与失败处理、系统取舍与演进三个维度，总结本工程当前形态下的重要决定。

### 3.1 系统边界与投递语义

**系统边界**

- 输入边界：
  - 只接受「通知意图」：上游通过 HTTP API 提交需要通知的业务事件（类型、目标 URL、payload）。
- 内部责任：
  - 负责将「通知意图」转化为对下游 HTTP API 的可靠调用过程（MQ 缓冲 + DB 任务 + 重试与观测）。
- 输出边界：
  - 只负责发出 HTTP 请求，不负责下游业务的结果落地与对账。

**投递语义：整体为「至少一次投递」（at-least-once）**

- 对上游：
  - 当 HTTP API 返回成功（2xx）时，本系统至少会创建一条对应通知任务（可能因重试产生多条，需上游幂等）。
- 对下游：
  - 只要任务未进入 DLQ，本系统会按退避策略持续重试，因此下游需保证接口幂等。
  - 在当前实现中，HTTP 2xx/3xx 视为成功；网络错误/超时视为失败并触发重试；4xx/5xx 视为“已送达但业务失败”，仅记录日志（这块可根据后续配置中心策略再细化）。

### 3.2 可靠性与失败处理策略

**1. 持久化保障**

- RocketMQ 负责消息持久化与削峰。
- 数据库负责任务持久化与状态记录，系统以 DB 为最终真相源（Source of Truth）。

**2. 重试与调度**

- 指数退避：`1, 2, 4, 8, 16...` 秒，上限 60 秒。
- `next_retry_at` 字段显式控制下次重试时间，TaskProcessor 按「到期任务」拉取，行为可预期且易于观测。

**3. 死信队列（DLQ）**

- 达到 `max_retries` 或被 `_mark_task_failed` 时：
  - 任务状态标记为 `failed`。
  - 同时写入 `notification_dead_letters`，保留完整上下文（原任务 ID、URL、payload、错误信息）。
- 后续可在此基础上新增：
  - 管理 API 或 Web UI，用于查询 DLQ 与手动重放。

**4. 熔断与降级（当前为轻量级实现）**

- 在 `NotificationDeliveryService` 中实现了按 host 维度的简易熔断器：
  - 连续超时/连接错误达到阈值（默认 5 次）后，标记该 host 进入熔断状态，在冷却时间（默认 60s）内直接跳过调用。
  - 冷却后自动尝试恢复（半开），成功则清零计数。
- 对于熔断导致的“跳过调用”，仍按失败处理逻辑进入重试/失败/DLQ，有日志可追踪。
- 后续可接入集中配置中心（如 Nacos / Consul / etcd），将超时、重试、熔断阈值与降级策略统一配置化。

**5. 多实例部署下的数据安全**

- API Server：
  - 完全无状态，可水平扩容。
- RocketMQ Consumer：
  - 使用 RocketMQ 的消费者组语义，多实例共享同一 group 即可安全分摊消息，无需额外协调。
- TaskProcessor：
  - 目前依赖 DB 状态字段 + `next_retry_at` 来避免频繁争抢（未引入行级锁）。
  - 后续可针对生产库（如 PostgreSQL）引入：
    - `SELECT ... FOR UPDATE SKIP LOCKED` 防重入。
    - `id % shard_count = shard_index` 简单分片，按实例分配任务空间。

### 3.3 系统取舍与演进方向

**1. 只保留 RocketMQ 作为 MQ 实现**

- 起初尝试过支持 Redis / Kafka / RocketMQ 多适配器，最终精简为只保留 RocketMQ：
  - 降低系统复杂度与运维成本。
  - 与生产环境中已有的 MQ 基础设施对齐。

**2. 统一入口为 HTTP API，而非上游直连 MQ**

- 选择「HTTP API → MQ」而不是「上游直写 MQ」：
  - 统一上下游集成方式（Web、移动、第三方；语言无关）。
  - 集中鉴权、限流、监控与日志。
  - 隐藏 MQ 实现细节，未来如有变更，不影响上游调用方式。

**3. 进程职责单一，利于扩缩容与运维**

- 拆出 3 类服务，而不是在一个进程内同时跑 API + Consumer + TaskProcessor：
  - 可以根据压力点单独扩容（高 QPS 时扩 API 副本，积压多时扩 Consumer/TaskProcessor 副本）。
  - 故障域更小（TaskProcessor 崩不会影响 API 接入层）。

**4. 以 DB 为真相源，而非仅依赖 MQ 状态**

- 任务状态、重试次数、失败原因等全部落在数据库：
  - 便于审计与对账。
  - 可支持后续管理后台、报表与批量补偿。

**5. 监控体系目前为「就绪状态」，可平滑接入完整工具链**

- 已提供 `/metrics` JSON 结构，包含任务总数与状态分布：
  - 方便后续平滑迁移到 Prometheus/OpenTelemetry，而不破坏现有接口。
- 推荐演进：
  - 将 `/metrics` 升级为 Prometheus 格式端点。
  - 接入 Jaeger / Tempo 做链路追踪。

---

如需进一步扩展（例如：接入集中配置中心、对 TaskProcessor 加分片/锁、增加 DLQ 重放接口等），可以在此 README 的第 3 节补充新的决策与取舍说明。***
# 通知投递系统

一个可靠的通知投递系统，用于在业务场景触发时调用外部HTTP(S) API进行通知。

## 功能特性

- ✅ **可靠投递**: 使用数据库持久化存储，确保通知任务不丢失
- ✅ **自动重试**: 失败任务自动重试，支持指数退避策略
- ✅ **异步处理**: 后台任务处理器异步处理通知，不阻塞主业务流程
- ✅ **多种场景**: 支持三种业务场景的通知投递
- ✅ **状态追踪**: 可查询通知任务的处理状态
- ✅ **高QPS支持**: 使用消息队列缓冲，支持10,000+ QPS
- ✅ **多MQ支持**: 支持RocketMQ、Kafka、Redis Queue三种消息队列

## 业务场景

1. **广告系统注册通知**: 用户通过第三方广告系统引流并成功注册后，通知对应的广告系统
2. **CRM订阅付款通知**: 用户订阅付款成功后，通知CRM系统更改Contract状态
3. **库存系统购买通知**: 用户购买商品成功后，通知库存系统进行库存变更

## 系统架构

### 推荐架构（HTTP API + RocketMQ）

```
上游系统
    ↓
HTTP API (FastAPI) - 快速响应，<10ms
    ↓
RocketMQ (消息队列) - 缓冲和可靠投递
    ↓
MQ消费者 - 从MQ消费消息
    ↓
数据库 (持久化存储) - SQLite/PostgreSQL
    ↓
任务处理器 - 异步处理
    ↓
HTTP请求投递 - 调用外部API
    ↓
外部API (广告系统/CRM/库存系统)
```

### 接口形式说明

**采用HTTP API转发到MQ的方式**，原因：
- ✅ 统一接口，易于管理和监控
- ✅ 可以添加认证、限流、监控
- ✅ 可以统一处理错误和重试
- ✅ 上游系统无需了解MQ细节
- ✅ 可以灵活切换MQ实现

**不采用上游系统直接发送消息到MQ的原因：**
- ❌ 上游系统需要集成MQ客户端，耦合度高
- ❌ 难以统一管理和监控
- ❌ 难以添加认证和限流
- ❌ 切换MQ需要修改所有上游系统

## 消息队列选型

本项目**仅保留 RocketMQ 版实现**。

### RocketMQ（推荐）⭐

**优点：**
- ✅ 高吞吐量（百万级QPS）
- ✅ 支持事务消息，可靠性高
- ✅ 支持延迟消息（重试场景）
- ✅ 支持消息过滤（Tag/SQL）
- ✅ 持久化存储（磁盘），消息不丢失
- ✅ 运维相对简单

**适用场景：**
- 生产环境推荐
- 对可靠性要求高的场景
- 需要延迟消息和事务消息的场景

**配置：**
```bash
export ROCKETMQ_NAME_SERVER=localhost:9876
export ROCKETMQ_TOPIC=notification_topic
export ROCKETMQ_GROUP_NAME=notification_group
```

## 安装依赖

```bash
# 基础依赖
pip install -r requirements.txt
```

## 快速开始

### 1. 配置消息队列

编辑 `config.py` 或设置环境变量：

```bash
# RocketMQ配置
export ROCKETMQ_NAME_SERVER=localhost:9876
export ROCKETMQ_TOPIC=notification_topic
export ROCKETMQ_GROUP_NAME=notification_group
```

### 2. 启动消息队列服务

**RocketMQ:**
```bash
# 下载并启动RocketMQ
# 详见: https://rocketmq.apache.org/docs/quick-start/
```

### 3. 启动三个独立服务（可多实例部署）

本系统拆分为 3 类进程，均可水平扩展为多个实例：

- `api_server.py`：HTTP API 服务，负责接收业务请求并写入 RocketMQ
- `rocketmq_consumer_service.py`：RocketMQ Consumer 服务，消费 Topic 并写入数据库任务表
- `task_processor_service.py`：任务处理器服务，轮询数据库并投递外部 HTTP 通知

本地启动示例：

```bash
# API 服务
python api_server.py

# Consumer 服务
python rocketmq_consumer_service.py

# TaskProcessor 服务
python task_processor_service.py
```

也可以使用启动脚本交互选择：

```bash
./start_servers.sh
```

在生产环境中，这三个组件分别作为独立服务部署（例如 2~N 个副本），由进程管理器或 K8s 维护。

### 4. 测试接口

```bash
# 使用curl
curl -X POST http://localhost:8000/api/v1/notifications/ad-registration \
  -H "Content-Type: application/json" \
  -d '{
    "ad_system_url": "https://ad-system.example.com/api/callback",
    "user_id": "user_12345",
    "registration_data": {"source": "ad_campaign_001"}
  }'

# 或使用Python客户端
python api_client_example.py
```

## API接口

详细API文档请参考：[API_DOCS.md](API_DOCS.md)

### 主要接口

- `POST /api/v1/notifications/ad-registration` - 广告系统注册通知
- `POST /api/v1/notifications/subscription-payment` - CRM订阅付款通知
- `POST /api/v1/notifications/product-purchase` - 库存系统购买通知
- `GET /api/v1/tasks/{task_id}` - 查询任务状态
- `GET /api/v1/queue/status` - 查询队列状态
- `GET /health` - 健康检查

## 配置说明

### 环境变量配置

所有配置都支持环境变量，详见 `config.py`：

```bash
# API服务器
export API_HOST=0.0.0.0
export API_PORT=8000
export API_WORKERS=4

# 任务处理器
export TASK_BATCH_SIZE=20
export TASK_POLL_INTERVAL=2
export TASK_MAX_RETRIES=5
export TASK_TIMEOUT=10
```

## 工作流程

1. **上游系统调用HTTP API** → 快速响应（<10ms）
2. **API将任务写入MQ** → 异步缓冲
3. **MQ消费者消费消息** → 写入数据库
4. **任务处理器轮询数据库** → 处理待投递任务
5. **HTTP请求投递** → 调用外部API
6. **失败重试** → 指数退避策略

## 监控和运维

### 健康检查

```bash
curl http://localhost:8000/health
```

### 队列状态

```bash
curl http://localhost:8000/api/v1/queue/status
```

### 日志

系统使用Python标准logging模块，日志级别可通过环境变量配置：

```bash
export LOG_LEVEL=INFO  # DEBUG, INFO, WARNING, ERROR
```

## 注意事项

1. **不关心返回值**: 系统不关心外部API的返回值，只要HTTP请求成功发送（2xx/3xx状态码）即视为成功
2. **可靠投递**: 所有通知任务都会持久化到数据库，即使系统重启也不会丢失
3. **异步处理**: 创建通知任务后立即返回，实际投递由后台任务处理器异步完成
4. **MQ选择**: 生产环境推荐使用RocketMQ，开发测试可使用Redis Queue
5. **生产环境建议**:
   - 使用PostgreSQL或MySQL替代SQLite
   - 添加监控和告警机制
   - 实现更精确的重试时间控制
   - 添加限流中间件

## 扩展建议

- ✅ HTTP API接口（已实现）
- ✅ 消息队列支持（已实现）
- ✅ 多MQ适配器（已实现）
- 🔲 添加Web管理界面查看任务状态
- 🔲 集成监控系统（如Prometheus）
- 🔲 添加限流中间件（Rate Limiting）
- 🔲 支持更多HTTP方法（PUT, PATCH等）
- 🔲 添加任务优先级支持
- 🔲 实现任务取消功能
- 🔲 添加通知模板支持

## 相关文档

- [API接口文档](API_DOCS.md)
- [消息队列选型对比](MQ_COMPARISON.md)
