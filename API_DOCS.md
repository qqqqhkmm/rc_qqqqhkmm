# API接口文档

## 基础信息

- **Base URL**: `http://localhost:8000`
- **API版本**: v1
- **Content-Type**: `application/json`

## 接口列表

### 1. 健康检查

#### GET `/health`

检查服务健康状态

**响应示例：**
```json
{
  "status": "ok",
  "message": "服务正常"
}
```

---

### 2. 广告系统注册通知

#### POST `/api/v1/notifications/ad-registration`

通知广告系统用户注册成功

**请求体：**
```json
{
  "ad_system_url": "https://ad-system.example.com/api/callback",
  "user_id": "user_12345",
  "registration_data": {
    "source": "ad_campaign_001",
    "registration_time": "2026-02-17T10:30:00Z"
  },
  "headers": {
    "Authorization": "Bearer ad_system_token_123"
  }
}
```

**响应示例：**
```json
{
  "success": true,
  "task_id": 123,
  "message": "通知任务已创建",
  "use_mq": false
}
```

**字段说明：**
- `ad_system_url` (required): 广告系统的回调URL
- `user_id` (required): 用户ID
- `registration_data` (optional): 注册相关数据
- `headers` (optional): 请求头，如认证信息

---

### 3. CRM订阅付款通知

#### POST `/api/v1/notifications/subscription-payment`

通知CRM系统订阅付款成功

**请求体：**
```json
{
  "crm_system_url": "https://crm.example.com/api/contracts/update",
  "user_id": "user_12345",
  "subscription_id": "sub_67890",
  "contract_data": {
    "contract_id": "contract_001",
    "status": "active",
    "amount": 99.99,
    "currency": "USD",
    "payment_date": "2026-02-17T10:35:00Z"
  },
  "headers": {
    "X-API-Key": "crm_api_key_456"
  }
}
```

**响应示例：**
```json
{
  "success": true,
  "task_id": 124,
  "message": "通知任务已创建",
  "use_mq": false
}
```

**字段说明：**
- `crm_system_url` (required): CRM系统的回调URL
- `user_id` (required): 用户ID
- `subscription_id` (required): 订阅ID
- `contract_data` (required): 合同相关数据
- `headers` (optional): 请求头

---

### 4. 库存系统购买通知

#### POST `/api/v1/notifications/product-purchase`

通知库存系统商品购买成功

**请求体：**
```json
{
  "inventory_system_url": "https://inventory.example.com/api/stock/update",
  "order_id": "order_11111",
  "product_items": [
    {
      "product_id": "prod_001",
      "quantity": 2
    },
    {
      "product_id": "prod_002",
      "quantity": 1
    }
  ],
  "headers": {
    "Authorization": "Basic inventory_auth_token"
  }
}
```

**响应示例：**
```json
{
  "success": true,
  "task_id": 125,
  "message": "通知任务已创建",
  "use_mq": false
}
```

**字段说明：**
- `inventory_system_url` (required): 库存系统的回调URL
- `order_id` (required): 订单ID
- `product_items` (required): 商品列表，每个商品包含`product_id`和`quantity`
- `headers` (optional): 请求头

---

### 5. 通用通知接口

#### POST `/api/v1/notifications/generic`

通用通知接口，支持自定义通知类型

**请求体：**
```json
{
  "target_url": "https://example.com/api/notify",
  "notification_type": "ad_registration",
  "payload": {
    "event": "custom_event",
    "data": {}
  },
  "headers": {
    "Authorization": "Bearer token"
  },
  "max_retries": 5
}
```

**响应示例：**
```json
{
  "success": true,
  "task_id": 126,
  "message": "通知任务已创建"
}
```

**字段说明：**
- `target_url` (required): 目标URL
- `notification_type` (required): 通知类型，可选值：`ad_registration`, `subscription_payment`, `product_purchase`
- `payload` (required): 请求体
- `headers` (optional): 请求头
- `max_retries` (optional): 最大重试次数，默认5，范围1-10

---

### 6. 查询任务状态

#### GET `/api/v1/tasks/{task_id}`

查询通知任务的处理状态

**路径参数：**
- `task_id` (required): 任务ID

**响应示例：**
```json
{
  "id": 123,
  "notification_type": "ad_registration",
  "status": "success",
  "retry_count": 0,
  "max_retries": 5,
  "last_error": null,
  "created_at": "2026-02-17T10:30:00",
  "processed_at": "2026-02-17T10:30:05"
}
```

**状态说明：**
- `pending`: 待处理
- `processing`: 处理中
- `success`: 成功
- `failed`: 失败
- `retrying`: 重试中

---

### 7. 队列状态

#### GET `/api/v1/queue/status`

查询消息队列状态

**响应示例：**
```json
{
  "queue_length": 0,
  "mq_available": true
}
```

**字段说明：**
- `queue_length`: 当前队列中的任务数量（RocketMQ 下通常为 0）
- `mq_available`: MQ 是否可用

---

## 错误响应

### 400 Bad Request
```json
{
  "detail": "无效的通知类型: invalid_type"
}
```

### 404 Not Found
```json
{
  "detail": "任务 123 不存在"
}
```

### 500 Internal Server Error
```json
{
  "detail": "创建通知任务失败: 错误信息"
}
```

---

## 使用示例

### cURL示例

```bash
# 广告系统注册通知
curl -X POST http://localhost:8000/api/v1/notifications/ad-registration \
  -H "Content-Type: application/json" \
  -d '{
    "ad_system_url": "https://ad-system.example.com/api/callback",
    "user_id": "user_12345",
    "registration_data": {"source": "ad_campaign_001"}
  }'

# 查询任务状态
curl http://localhost:8000/api/v1/tasks/123
```

### Python示例

```python
import requests

# 发送通知
response = requests.post(
    "http://localhost:8000/api/v1/notifications/ad-registration",
    json={
        "ad_system_url": "https://ad-system.example.com/api/callback",
        "user_id": "user_12345",
        "registration_data": {"source": "ad_campaign_001"}
    }
)
task_id = response.json()["task_id"]

# 查询状态
status = requests.get(f"http://localhost:8000/api/v1/tasks/{task_id}")
print(status.json())
```

### JavaScript示例

```javascript
// 发送通知
const response = await fetch('http://localhost:8000/api/v1/notifications/ad-registration', {
  method: 'POST',
  headers: {
    'Content-Type': 'application/json',
  },
  body: JSON.stringify({
    ad_system_url: 'https://ad-system.example.com/api/callback',
    user_id: 'user_12345',
    registration_data: { source: 'ad_campaign_001' }
  })
});

const result = await response.json();
console.log('Task ID:', result.task_id);

// 查询状态
const statusResponse = await fetch(`http://localhost:8000/api/v1/tasks/${result.task_id}`);
const status = await statusResponse.json();
console.log('Status:', status);
```

---

## 性能建议

1. **高QPS场景**：API 服务与 Consumer/TaskProcessor 可分别多实例部署
2. **批量请求**：使用连接池复用 HTTP 连接
3. **异步调用**：使用异步 HTTP 客户端（如 `aiohttp`）
4. **监控**：定期检查 `/metrics`、`/api/v1/queue/status`，确保队列与任务状态正常

---

## 限流说明

当前版本未实现限流，建议在生产环境中添加：
- 基于 IP 的限流
- 基于 API Key 的限流
- 基于用户 ID 的限流

可以使用中间件如 `slowapi` 或 `ratelimit` 实现。
