# AI 使用说明（供后续协作参考）

本文件用于记录本工程在本次 AI 协作过程中的关键演进、未采纳建议及最终关键决策，方便后续你或其他 AI 在继续演进时快速对齐上下文。

---

## 一、系统版本简要历史

- **v0.1：基础通知系统（单进程 + DB）**
  - 特性：`NotificationManager` + `NotificationTask` 表 + `TaskProcessor` + `NotificationDeliveryService`。
  - 行为：业务代码直接创建 DB 任务，`TaskProcessor` 轮询 DB 同步调用外部 HTTP，支持基础重试。

- **v0.2：加入 HTTP API 与 MQ（Redis 版雏形）**
  - 新增：基于 FastAPI 的 `api_server`，对外提供 HTTP API 接口。
  - 新增：基于 Redis Queue 的高 QPS 缓冲层（`mq_service` + `MQTaskProcessor`）。
  - 行为：HTTP 请求 → Redis 队列 → MQTaskProcessor 写 DB → TaskProcessor 投递 HTTP。

- **v0.3：扩展多 MQ 选型（Redis / Kafka / RocketMQ 抽象）**
  - 新增：`mq_interface` 抽象、`mq_redis` / `mq_kafka` / `mq_rocketmq` 适配器、`mq_factory`。
  - 行为：通过配置 `MQ_TYPE` 选择具体 MQ 实现，API 层写入统一 MQ 接口。

- **v0.4：只保留 RocketMQ 方案**
  - 精简：删除 Kafka / Redis 适配器与工厂，仅保留 `mq_rocketmq` + `mq_service`（RocketMQ 专用）。
  - 行为：统一基于 RocketMQ Topic 做消息缓冲，上下游解耦。

- **v0.5：可靠性增强（重试调度 / 死信队列 / 熔断）**
  - 模型变更：`NotificationTask` 新增 `next_retry_at` 字段；新增 `NotificationDeadLetter` 死信表。
  - 投递服务：`NotificationDeliveryService` 增加：
    - 指数退避 + `next_retry_at` 调度。
    - 死信队列（超过最大重试或异常时写入 `notification_dead_letters`）。
    - 简单按 host 维度的熔断器（Circuit Breaker）。
  - TaskProcessor：改为统一按 `status in (pending, retrying)` + `next_retry_at<=now` 拉取任务。

- **v1.0：三服务拆分可多实例部署**
  - 进程拆分：
    - `api_server.py`：只负责 HTTP API + 生产 RocketMQ 消息。
    - `rocketmq_consumer_service.py`：只负责消费 RocketMQ 消息并落库 `NotificationTask`。
    - `task_processor_service.py`：只负责从 DB 拉任务并投递 HTTP，含重试与熔断。
  - 部署形态：上述三个服务均可水平扩展为多个实例，MQ 与 DB 协调并发。

---

## 二、未采纳/已废弃的设计方案整理

本节归纳项目迭代中讨论但当前已废弃或未采纳的主要方案，便于后续查阅，避免重复建议。

### 1. 多消息队列类型灵活切换（Redis/Kafka/RocketMQ）

- **方案概述**  
  初版通过 `mq_interface` + `mq_factory`，允许按配置切换 Redis、Kafka、RocketMQ 实现，以 `MQ_TYPE` 标识。
- **当前状态**  
  已确认为高QPS削峰填谷仅需单一 MQ，项目现已精简至只保留 RocketMQ 相关实现，删除了 Redis/Kafka 相关适配层。
- **废弃原因总结**  
  - 业务对可靠性的要求较高，Redis 队列虽易于接入但可靠性机制有限。
  - Kafka 和 RocketMQ 都具备高性能，但综合功能丰富度（如事务消息、顺序消息、消息过滤等）RocketMQ 更适合当前需求。
  - 详见[消息队列选型对比](MQ_COMPARISON.md)。

### 2. API Server 内嵌多角色模式（单进程多模块）

- **方案概述**  
  FastAPI 的 `api_server` 进程在 lifespan 生命周期内同时启动 MQ 消费者逻辑和 TaskProcessor，各模块共处单进程。
- **当前状态**  
  现已拆分为三个独立 Python 服务入口，分别为 API Server、RocketMQ Consumer、TaskProcessor，各自单一职责，独立部署。
- **废弃原因总结**  
  - 拆分后组件之间解耦，便于独立扩容、故障隔离，减少单点瓶颈。
  - 各角色职责清晰，维护性和鲁棒性提升。

---

## 三、当前核心架构决策整理

以下为项目当前版本的主要架构决策归纳（可补充“原因”以反映真实背景）：

### 决策 1：**消息队列统一使用 RocketMQ**

- **内容**：
  - 放弃多 MQ 抽象，专用 RocketMQ，相关实现集中于 `mq_rocketmq.py` 与 `mq_service.py`。
  - 全部消息队列配置通过 `ROCKETMQ_NAME_SERVER`、`ROCKETMQ_TOPIC`、`ROCKETMQ_GROUP_NAME` 管理。
- **原因**：
  - RocketMQ 在可用性、功能性及维护上更能满足本系统场景诉求。

### 决策 2：**系统可靠性增强**

- **内容**：
  - 增加数据库 `next_retry_at` 字段，实现任务到期调度。
  - 死信队列设计引入，所有投递失败或超出重试上限的任务完整入库。
  - HTTP 通知新增按 host 维度自适应熔断机制，规避故障风暴。
- **原因**：
  - 提升系统异常情况下的数据安全与业务可观测性，满足“至少一次投递”与高可用要求。


### 决策 3：**服务职能彻底拆分，三进程独立部署**

- **内容**：
  - Python 入口脚本分别为：
    - `api_server.py`（仅负责 HTTP API 及生产 MQ 消息）
    - `rocketmq_consumer_service.py`（MQ 消费并落库）
    - `task_processor_service.py`（任务调度、重试、投递及熔断）
  - 各服务可水平扩容，彼此解耦。
- **原因**：
  - 单一职责原则，易于扩展和运维、提升整体系统容错能力。

---

## 四、未来 AI 协作时的注意事项（给 AI 看的）

1. **不要再引入其他 MQ 类型**  
   - 若需要扩展，请先确认产品/架构层是否真的要支持多 MQ，再考虑抽象恢复。

2. **任何模型变更需同步更新迁移脚本**  
   - 目前通过 SQLAlchemy 自动建表；若后续需要迁移，请 AI 自动生成迁移 SQL 或 Alembic 脚本，但不要直接破坏现有表结构。

3. **监控体系建议基于现有 `/metrics` 扩展**  
   - 若接入 Prometheus，请在不破坏现有 JSON `/metrics` 的前提下新增 `/metrics/prometheus` 或直接替换为标准格式，并在本文件中记录变更。

4. **对于重试策略与熔断阈值的修改，请在本文件新增「版本历史」条目**  
   - 例如将退避上限从 60s 提高到 5min 时，应说明原因和预期影响。

