"""
系统配置文件
"""
import os
from typing import Optional

# ==================== 数据库配置 ====================
DB_PATH = os.getenv("NOTIFICATION_DB_PATH", "notifications.db")
DATABASE_URL = f"sqlite:///{DB_PATH}"

# ==================== RocketMQ 配置（唯一保留） ====================
ROCKETMQ_NAME_SERVER = os.getenv("ROCKETMQ_NAME_SERVER", "localhost:9876")
ROCKETMQ_GROUP_NAME = os.getenv("ROCKETMQ_GROUP_NAME", "notification_group")
ROCKETMQ_TOPIC = os.getenv("ROCKETMQ_TOPIC", "notification_topic")
ROCKETMQ_ACCESS_KEY: Optional[str] = os.getenv("ROCKETMQ_ACCESS_KEY", None)
ROCKETMQ_SECRET_KEY: Optional[str] = os.getenv("ROCKETMQ_SECRET_KEY", None)

# ==================== HTTP API配置 ====================
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8000"))
API_WORKERS = int(os.getenv("API_WORKERS", "4"))

# ==================== 任务处理器配置 ====================
TASK_BATCH_SIZE = int(os.getenv("TASK_BATCH_SIZE", "20"))
TASK_POLL_INTERVAL = int(os.getenv("TASK_POLL_INTERVAL", "2"))
TASK_MAX_RETRIES = int(os.getenv("TASK_MAX_RETRIES", "5"))
TASK_TIMEOUT = int(os.getenv("TASK_TIMEOUT", "10"))

# ==================== 日志配置 ====================
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
